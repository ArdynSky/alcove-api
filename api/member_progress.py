from __future__ import annotations

import datetime
import json
import os
import re
import sqlite3
import threading
from contextlib import closing
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Header, HTTPException
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/members", tags=["members"])
_LOCK = threading.RLock()

PROFILE_VERSION = 1
MAX_CLAIM_EVENT_IDS = 300
MAX_EXP_HISTORY = 40
MAX_OWNED_META = 400
OWNED_LIST_KEYS = (
    "feedColors",
    "feedSkins",
    "feedStickers",
    "feedBackdrops",
    "titles",
    "foxItems",
)
SPOTLIGHT_COLOURS = ("purple", "blue", "green", "gold")
_DAY_KEY = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_RESET_TOKEN_MS = re.compile(r"(\d{13,})")
LEGACY_MEMBER_SINCE = {
    "june 30 2026",
    "30 june 2026",
    "2026-06-30",
    "2026-06-30t00:00:00+00:00",
    "2026-06-30t00:00:00.000z",
    "2026-06-30t00:00:00z",
}


def _db_path() -> Path:
    raw = os.getenv("ALCOVE_STATE_DB_PATH", "").strip()
    if raw:
        return Path(raw).expanduser()
    return Path.cwd() / "alcove_state.db"


def _now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat()


def _conn() -> sqlite3.Connection:
    path = _db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(str(path))
    con.row_factory = sqlite3.Row
    con.execute(
        """
        CREATE TABLE IF NOT EXISTS member_progress (
            user_id TEXT PRIMARY KEY,
            payload_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    con.commit()
    return con


def resolve_telegram_user(init_data: str | None) -> dict:
    from .main import verify_telegram_init_data

    return verify_telegram_init_data(init_data or "")


def _admin(secret: str | None) -> None:
    from .main import verify_admin_secret

    verify_admin_secret(secret)


def _parse_ts(value: Any) -> float:
    raw = str(value or "").strip()
    if not raw:
        return 0.0
    try:
        return datetime.datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return 0.0


def canonical_member_since(value: Any) -> str:
    raw = str(value or "").strip()
    if not raw or raw.lower() in LEGACY_MEMBER_SINCE:
        return ""
    try:
        parsed = datetime.datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return ""
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.isoformat()


def resolve_member_since(user_id: str) -> str:
    from . import main

    user = main.find_verified_alcove_user(user_id=int(user_id))
    for key in ("joined_at", "first_seen", "verified_at"):
        value = canonical_member_since((user or {}).get(key))
        if value:
            return value
    return ""


def _reset_token_ms(token: Any) -> int:
    match = _RESET_TOKEN_MS.search(str(token or ""))
    return int(match.group(1)) if match else 0


def _day_key(value: Any) -> str:
    raw = str(value or "").strip()
    return raw if _DAY_KEY.fullmatch(raw) else ""


def _previous_local_day(day_key: str) -> str:
    raw = _day_key(day_key)
    if not raw:
        return ""
    year, month, day = (int(part) for part in raw.split("-"))
    try:
        previous = datetime.date(year, month, day) - datetime.timedelta(days=1)
    except ValueError:
        return ""
    return previous.isoformat()


def _merge_login_progress(left: dict, right: dict, stats: dict) -> str:
    """Keep unique login days monotonic, but never restore a broken streak."""
    left_day = _day_key(left.get("loginDayLast"))
    right_day = _day_key(right.get("loginDayLast"))
    left_stats = _as_dict(left.get("stats"))
    right_stats = _as_dict(right.get("stats"))
    left_streak = int(left_stats.get("loginStreak") or 0)
    right_streak = int(right_stats.get("loginStreak") or 0)
    left_days = int(left_stats.get("loginDays") or 0)
    right_days = int(right_stats.get("loginDays") or 0)

    if not left_day and not right_day:
        left_ts = _parse_ts(left.get("updated_at"))
        right_ts = _parse_ts(right.get("updated_at"))
        stats["loginStreak"] = right_streak if right_ts >= left_ts else left_streak
        stats["loginDays"] = max(left_days, right_days)
        stats["memberDays"] = max(int(stats.get("memberDays") or 0), stats["loginDays"])
        return ""

    if not right_day or (left_day and left_day >= right_day):
        later_day, later_streak, later_days = left_day, left_streak, left_days
        earlier_day, earlier_streak, earlier_days = right_day, right_streak, right_days
    else:
        later_day, later_streak, later_days = right_day, right_streak, right_days
        earlier_day, earlier_streak, earlier_days = left_day, left_streak, left_days

    login_days = max(later_days, earlier_days)
    if not earlier_day:
        login_streak = later_streak
    elif later_day == earlier_day:
        login_streak = max(later_streak, earlier_streak)
    elif earlier_day == _previous_local_day(later_day):
        login_streak = max(later_streak, earlier_streak + 1)
        login_days = max(login_days, earlier_days + 1)
    else:
        login_streak = later_streak
        login_days = max(login_days, earlier_days + 1)

    stats["loginStreak"] = login_streak
    stats["loginDays"] = login_days
    stats["memberDays"] = max(int(stats.get("memberDays") or 0), login_days)
    return later_day


def _merge_checkin_days(left: dict, right: dict, stats: dict) -> str:
    """Unique Daily Check-In days. A gap keeps the running total."""
    left_day = _day_key(left.get("checkinDayLast"))
    right_day = _day_key(right.get("checkinDayLast"))
    left_days = int(_as_dict(left.get("stats")).get("checkinDays") or 0)
    right_days = int(_as_dict(right.get("stats")).get("checkinDays") or 0)
    if not left_day and not right_day:
        stats["checkinDays"] = max(left_days, right_days)
        return ""
    if not right_day or (left_day and left_day >= right_day):
        later_day, later_days = left_day, left_days
        earlier_day, earlier_days = right_day, right_days
    else:
        later_day, later_days = right_day, right_days
        earlier_day, earlier_days = left_day, left_days
    count = max(later_days, earlier_days)
    if earlier_day and later_day != earlier_day:
        count = max(count, earlier_days + 1)
    stats["checkinDays"] = count
    return later_day


def _spotlight_colours(value: Any) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for item in _as_list(value):
        key = str(item or "").strip().lower()
        if key not in SPOTLIGHT_COLOURS or key in seen:
            continue
        seen.add(key)
        out.append(key)
    return out


def _as_dict(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list:
    return list(value) if isinstance(value, list) else []


def _dedupe_exp_history(*groups: Any) -> list:
    """Keep one row per grant. Profile sync used to append both copies."""
    seen: set[str] = set()
    merged: list = []
    for group in groups:
        for item in _as_list(group):
            if not isinstance(item, dict):
                continue
            entry_id = str(item.get("id") or "").strip()
            if entry_id:
                key = f"id:{entry_id}"
            else:
                key = "raw:" + "|".join(
                    [
                        str(item.get("at") or ""),
                        str(item.get("actionKey") or item.get("action_key") or ""),
                        str(item.get("amount") or ""),
                        str(item.get("label") or ""),
                    ]
                )
            if key in seen:
                continue
            seen.add(key)
            merged.append(item)
    merged.sort(key=lambda item: str(item.get("at") or ""))
    return merged[-MAX_EXP_HISTORY:]


def _union_str_list(*groups: Any) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for group in groups:
        for item in _as_list(group):
            key = str(item or "").strip()
            if not key or key in seen:
                continue
            seen.add(key)
            out.append(key)
    return out


def _trim_dict(value: Any, limit: int) -> dict:
    data = _as_dict(value)
    if len(data) <= limit:
        return dict(data)
    keys = list(data.keys())[-limit:]
    return {key: data[key] for key in keys}


def _pending_rewards_without_receipts(rows: Any, receipts: dict) -> list:
    """Keep open pending rewards, dropping any that already have a claim receipt."""
    out: list = []
    seen: set[str] = set()
    for item in _as_list(rows):
        if not isinstance(item, dict):
            continue
        if item.get("opened"):
            continue
        key = str(item.get("sourceKey") or item.get("id") or "").strip()
        if key and key in receipts:
            continue
        dedupe = key or str(item.get("id") or id(item))
        if dedupe in seen:
            continue
        seen.add(dedupe)
        out.append(item)
    return out[-40:]


def _approval_claim_amount(value: Any, fallback: int = 0) -> int:
    if isinstance(value, dict):
        try:
            amount = max(0, int(value.get("amount") or value.get("exp") or 0))
        except (TypeError, ValueError):
            amount = 0
        return amount or max(0, int(fallback or 0))
    if value is True:
        return max(0, int(fallback or 0))
    try:
        amount = max(0, int(value or 0))
    except (TypeError, ValueError):
        amount = 0
    return amount or max(0, int(fallback or 0))


def _normalize_approval_claims(raw: Any) -> dict:
    out: dict = {}
    for key, value in _as_dict(raw).items():
        claim_id = str(key)[:240]
        if not claim_id or not value:
            continue
        amount = _approval_claim_amount(value)
        out[claim_id] = {"amount": amount} if amount > 0 else True
    return out


def _merge_approval_claims(left: Any, right: Any) -> dict:
    merged = _normalize_approval_claims(left)
    for key, value in _normalize_approval_claims(right).items():
        existing = merged.get(key)
        if existing is None:
            merged[key] = value
            continue
        amount = max(_approval_claim_amount(existing), _approval_claim_amount(value))
        merged[key] = {"amount": amount} if amount > 0 else True
    return merged


def normalize_profile(raw: Any) -> dict:
    data = _as_dict(raw)
    owned_in = _as_dict(data.get("owned"))
    owned = {key: _union_str_list(owned_in.get(key)) for key in OWNED_LIST_KEYS}
    level = max(1, int(data.get("level") or 1))
    exp = max(0, int(data.get("exp") or 0))
    exp_view = _as_dict(data.get("expView"))
    stats = _as_dict(data.get("stats"))
    clean_stats = {}
    for key, value in stats.items():
        try:
            clean_stats[str(key)[:80]] = max(0, int(value or 0))
        except (TypeError, ValueError):
            continue
    colour_set = _spotlight_colours(data.get("spotlightColourSet"))
    clean_stats["spotlightColours"] = len(colour_set)
    claim_receipts = _trim_dict(data.get("claimReceipts"), MAX_CLAIM_EVENT_IDS)
    return {
        "version": PROFILE_VERSION,
        "updated_at": str(data.get("updated_at") or data.get("updatedAt") or "").strip(),
        "level": level,
        "exp": exp,
        "expMax": max(1, int(data.get("expMax") or 200)),
        "expView": {
            "level": max(1, int(exp_view.get("level") or level)),
            "exp": max(0, int(exp_view.get("exp") or exp)),
        },
        "feed": _as_dict(data.get("feed")),
        "title": str(data.get("title") or "none")[:80],
        "fox": _as_dict(data.get("fox")),
        "owned": owned,
        "ownedMeta": _trim_dict(data.get("ownedMeta"), MAX_OWNED_META),
        "newUnlocks": _union_str_list(data.get("newUnlocks"))[:200],
        "pendingRewards": _pending_rewards_without_receipts(data.get("pendingRewards"), claim_receipts),
        "levelRewardsClaimed": _union_str_list(data.get("levelRewardsClaimed"))[:80],
        "claimReceipts": claim_receipts,
        "claimEventIds": _trim_dict(data.get("claimEventIds"), MAX_CLAIM_EVENT_IDS),
        # Approval receipts outlive the rolling general event/history windows.
        # Values may be True (legacy) or {"amount": N} so clawbacks stay accurate after history prune.
        "approvalClaims": _normalize_approval_claims(data.get("approvalClaims")),
        # Authoritative clawbacks (e.g. Pulse unapprove) that survive stale client uploads.
        "revokedClaimEventIds": {
            str(k)[:240]: True
            for k, v in _as_dict(data.get("revokedClaimEventIds")).items()
            if v and str(k).strip()
        },
        "expHistory": _dedupe_exp_history(data.get("expHistory")),
        "achievementsClaimed": _union_str_list(data.get("achievementsClaimed"))[:200],
        "achievementsNotified": _union_str_list(data.get("achievementsNotified"))[:200],
        "progressionResetToken": str(data.get("progressionResetToken") or "")[:120],
        "progressionAdminResetToken": str(data.get("progressionAdminResetToken") or "")[:120],
        "progressionResetAt": str(data.get("progressionResetAt") or "")[:80],
        "spotlightColourSet": colour_set,
        "stats": clean_stats,
        "loginDayLast": _day_key(data.get("loginDayLast")),
        "checkinDayLast": _day_key(data.get("checkinDayLast")),
        "redPulseActivationLast": _day_key(data.get("redPulseActivationLast")),
        "memberSince": canonical_member_since(data.get("memberSince")),
        "equippedAchievements": _public_equipped(data.get("equippedAchievements") or data.get("equipped_achievements")),
    }


def _event_matches_revoked(event_id: str, revoked_keys) -> bool:
    value = str(event_id or "")
    if not value:
        return False
    for key in revoked_keys:
        prefix = str(key or "").strip()
        if not prefix:
            continue
        if value == prefix or value.startswith(f"{prefix}:") or prefix.startswith(f"{value}:"):
            return True
    return False


def _profile_still_claims_revoked(profile: dict, revoked_keys) -> bool:
    if not revoked_keys:
        return False
    for event_id in list(_as_dict(profile.get("claimEventIds")).keys()) + list(
        _as_dict(profile.get("approvalClaims")).keys()
    ):
        if _event_matches_revoked(event_id, revoked_keys):
            return True
    for row in profile.get("expHistory") or []:
        if isinstance(row, dict) and _event_matches_revoked(str(row.get("id") or ""), revoked_keys):
            return True
    return False


def _strip_revoked_claims(profile: dict) -> dict:
    revoked = _as_dict(profile.get("revokedClaimEventIds"))
    if not revoked:
        return profile
    claim_ids = _as_dict(profile.get("claimEventIds"))
    approval_claims = _as_dict(profile.get("approvalClaims"))
    for event_id in list(claim_ids.keys()):
        if _event_matches_revoked(event_id, revoked):
            claim_ids.pop(event_id, None)
    for event_id in list(approval_claims.keys()):
        if _event_matches_revoked(event_id, revoked):
            approval_claims.pop(event_id, None)
    history = []
    for row in profile.get("expHistory") or []:
        if isinstance(row, dict) and _event_matches_revoked(str(row.get("id") or ""), revoked):
            continue
        history.append(row)
    profile["claimEventIds"] = claim_ids
    profile["approvalClaims"] = approval_claims
    profile["expHistory"] = history
    return profile


def merge_profiles(base: dict | None, incoming: dict | None) -> dict:
    left = normalize_profile(base)
    right = normalize_profile(incoming)
    if not base:
        return _strip_revoked_claims(right)
    if not incoming:
        return _strip_revoked_claims(left)

    left_ts = _parse_ts(left.get("updated_at"))
    right_ts = _parse_ts(right.get("updated_at"))
    newer, older = (right, left) if right_ts >= left_ts else (left, right)

    left_token = str(left.get("progressionResetToken") or "")
    right_token = str(right.get("progressionResetToken") or "")
    if left_token != right_token:
        left_reset = _reset_token_ms(left_token)
        right_reset = _reset_token_ms(right_token)
        winner = None
        if left_reset != right_reset:
            winner = right if right_reset > left_reset else left
        elif right_ts != left_ts:
            # Tokens like "old" / "new-reset" have no epoch ms; keep the later write.
            winner = newer
        if winner is not None:
            merged = dict(winner)
            merged["updated_at"] = winner.get("updated_at") or _now()
            return normalize_profile(_strip_revoked_claims(merged))

    owned = {key: _union_str_list(left["owned"].get(key), right["owned"].get(key)) for key in OWNED_LIST_KEYS}
    stats = {}
    for key in set(left["stats"]) | set(right["stats"]):
        stats[key] = max(int(left["stats"].get(key) or 0), int(right["stats"].get(key) or 0))
    colour_set = _spotlight_colours(
        _union_str_list(left.get("spotlightColourSet"), right.get("spotlightColourSet"))
    )
    stats["spotlightColours"] = len(colour_set)
    login_day_last = _merge_login_progress(left, right, stats)
    checkin_day_last = _merge_checkin_days(left, right, stats)
    left_red = _day_key(left.get("redPulseActivationLast"))
    right_red = _day_key(right.get("redPulseActivationLast"))
    red_pulse_activation_last = left_red if left_red >= right_red else right_red
    left_reset_at = str(left.get("progressionResetAt") or "")
    right_reset_at = str(right.get("progressionResetAt") or "")
    reset_at = right_reset_at if _parse_ts(right_reset_at) >= _parse_ts(left_reset_at) else left_reset_at
    revoked_claims = {
        **_as_dict(left.get("revokedClaimEventIds")),
        **_as_dict(right.get("revokedClaimEventIds")),
    }

    if left["level"] > right["level"]:
        level, exp, exp_max, exp_view = left["level"], left["exp"], left["expMax"], left["expView"]
    elif right["level"] > left["level"]:
        level, exp, exp_max, exp_view = right["level"], right["exp"], right["expMax"], right["expView"]
    else:
        level = left["level"]
        exp = max(left["exp"], right["exp"])
        exp_max = max(left["expMax"], right["expMax"])
        exp_view = newer["expView"]

    # Stale Mini App uploads must not restore clawed-back Pulse approval EXP.
    left_dirty = _profile_still_claims_revoked(left, revoked_claims)
    right_dirty = _profile_still_claims_revoked(right, revoked_claims)
    if revoked_claims and left_dirty != right_dirty:
        clean = right if left_dirty else left
        level = clean["level"]
        exp = clean["exp"]
        exp_max = clean["expMax"]
        exp_view = clean["expView"]
        try:
            stats["pulseSubmitted"] = max(0, int(clean.get("stats", {}).get("pulseSubmitted") or 0))
        except (TypeError, ValueError):
            stats["pulseSubmitted"] = 0

    merged = {
        **older,
        **newer,
        "level": level,
        "exp": exp,
        "expMax": exp_max,
        "expView": exp_view,
        "owned": owned,
        "ownedMeta": {**left["ownedMeta"], **right["ownedMeta"]},
        # Remaining-set: a dismissed New! token must not come back from the older copy.
        "newUnlocks": list(newer.get("newUnlocks") or []),
        "pendingRewards": _pending_rewards_without_receipts(
            newer.get("pendingRewards"),
            {**left["claimReceipts"], **right["claimReceipts"]},
        ),
        "levelRewardsClaimed": _union_str_list(left["levelRewardsClaimed"], right["levelRewardsClaimed"]),
        "claimReceipts": {**left["claimReceipts"], **right["claimReceipts"]},
        "claimEventIds": {**left["claimEventIds"], **right["claimEventIds"]},
        "approvalClaims": _merge_approval_claims(left.get("approvalClaims"), right.get("approvalClaims")),
        "revokedClaimEventIds": revoked_claims,
        "expHistory": _dedupe_exp_history(older.get("expHistory"), newer.get("expHistory")),
        "achievementsClaimed": _union_str_list(left["achievementsClaimed"], right["achievementsClaimed"]),
        "achievementsNotified": _union_str_list(left["achievementsNotified"], right["achievementsNotified"]),
        "progressionResetAt": reset_at,
        "spotlightColourSet": colour_set,
        "stats": stats,
        "loginDayLast": login_day_last,
        "checkinDayLast": checkin_day_last,
        "redPulseActivationLast": red_pulse_activation_last,
        "equippedAchievements": newer.get("equippedAchievements") or older.get("equippedAchievements") or [],
        "updated_at": newer.get("updated_at") or _now(),
    }
    return normalize_profile(_strip_revoked_claims(merged))


def _load_stored_profile(key: str) -> dict | None:
    """Read a profile while the caller holds ``_LOCK``."""
    with _conn() as con:
        row = con.execute(
            "SELECT payload_json FROM member_progress WHERE user_id = ?",
            (key,),
        ).fetchone()
    if not row or not row[0]:
        return None
    try:
        payload = json.loads(row[0])
    except (TypeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    return normalize_profile(payload)


def _restore_claimed_verification_gift(key: str, profile: dict) -> bool:
    """Repair a retained gift entitlement without replaying any progression award."""
    from . import main, member_access

    retained = member_access.find_retained_member(user_id=key)
    if not retained or retained.get("verification_pack_claimed") is not True:
        return False
    if not member_access.retained_gift_is_authoritative(retained):
        return False
    pack_key = main.normalize_verification_pack_key(retained.get("fox_form"))
    if not pack_key:
        return False
    # Restoring an existing entitlement does not depend on new claims being active.
    catalog = main.load_reward_catalog()
    pack = (catalog.get("verification_packs") or {}).get(pack_key)
    if not isinstance(pack, dict) or main.normalize_verification_pack_key(pack.get("id")) != pack_key:
        return False
    owned_keys = {"color": "feedColors", "skin": "feedSkins", "sticker": "feedStickers",
                  "backdrop": "feedBackdrops", "title": "titles"}
    changed = False
    for raw_item in pack.get("items") or []:
        item = main._normalize_reward_pack_item(raw_item)
        if not item:
            continue
        owned = profile["owned"][owned_keys[item["type"]]]
        if item["id"] not in owned:
            owned.append(item["id"])
            changed = True
        meta_key = f'{item["type"]}:{item["id"]}'
        old = _as_dict(profile["ownedMeta"].get(meta_key))
        meta = dict(old)
        image = old.get("image") or old.get("src") or item.get("image") or ""
        defaults = {
            "name": item.get("name") or "", "image": image, "src": image,
            "obtainedBy": "Verification gift",
            "obtainedAt": retained.get("verified_at") or retained.get("verification_confirmed_at") or "",
        }
        if item.get("swatch"):
            defaults["swatch"] = item["swatch"]
        if item["type"] == "skin":
            default_layout = "banner" if item["id"] in {"foxlove", "pulse", "spotlight", "basechat"} else "stamp"
            defaults.update(layout=item.get("layout") or default_layout, opacity=0.2)
        for field, value in defaults.items():
            if not meta.get(field) and value != "":
                meta[field] = value
        if meta != old:
            profile["ownedMeta"][meta_key] = meta
            changed = True
    pending = [row for row in profile["pendingRewards"]
               if (row.get("sourceKey") or row.get("id")) != "verification_pack"]
    if pending != profile["pendingRewards"]:
        profile["pendingRewards"] = pending
        changed = True
    return changed


def _store_profile(key: str, profile: dict) -> None:
    """Persist a normalized profile while the caller holds ``_LOCK``."""
    with closing(_conn()) as con, con:
        con.execute(
            """INSERT INTO member_progress (user_id, payload_json, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                payload_json = excluded.payload_json,
                updated_at = excluded.updated_at""",
            (key, json.dumps(profile, separators=(",", ":"), ensure_ascii=False), profile["updated_at"]),
        )


def load_profile(user_id: str) -> dict | None:
    key = str(user_id or "").strip()
    if not key:
        return None
    with _LOCK:
        profile = _load_stored_profile(key)
        candidate = profile if profile is not None else normalize_profile({})
        if _restore_claimed_verification_gift(key, candidate):
            _store_profile(key, candidate)
            profile = candidate
    if profile is None:
        return None
    profile["memberSince"] = (
        resolve_member_since(key) or canonical_member_since(profile.get("memberSince"))
    )
    return profile


def save_profile(user_id: str, incoming: dict, *, replace: bool = False) -> dict:
    key = str(user_id or "").strip()
    if not key:
        raise HTTPException(status_code=400, detail="Missing Telegram user id")
    authoritative_member_since = resolve_member_since(key)
    payload = normalize_profile(incoming)
    if not payload.get("updated_at"):
        payload["updated_at"] = _now()
    with _LOCK:
        current = _load_stored_profile(key)
        # A delayed upload (even replace=True) must not undo an admin bulk reset.
        from .progress_reset import reset_checkpoint
        checkpoint = reset_checkpoint(key)
        if checkpoint and payload.get("progressionAdminResetToken") != checkpoint["reset_token"]:
            current = current or normalize_profile({})
            if _restore_claimed_verification_gift(key, current):
                _store_profile(key, current)
            return current
        preserved_member_since = canonical_member_since(
            (current or {}).get("memberSince")
        )
        payload["memberSince"] = authoritative_member_since or preserved_member_since
        if replace or current is None:
            if current is not None:
                # Keep server clawbacks even on replace=True so stale clients cannot undo them.
                payload["revokedClaimEventIds"] = {
                    **_as_dict(current.get("revokedClaimEventIds")),
                    **_as_dict(payload.get("revokedClaimEventIds")),
                }
                revoked = _as_dict(payload.get("revokedClaimEventIds"))
                if revoked and _profile_still_claims_revoked(payload, revoked) and not _profile_still_claims_revoked(current, revoked):
                    payload["level"] = current.get("level")
                    payload["exp"] = current.get("exp")
                    payload["expMax"] = current.get("expMax")
                    payload["expView"] = current.get("expView")
                    stats = _as_dict(payload.get("stats"))
                    current_stats = _as_dict(current.get("stats"))
                    if "pulseSubmitted" in current_stats:
                        stats["pulseSubmitted"] = current_stats.get("pulseSubmitted")
                        payload["stats"] = stats
            merged = normalize_profile(_strip_revoked_claims(payload))
        else:
            merged = merge_profiles(current, payload)
        merged["memberSince"] = authoritative_member_since or preserved_member_since
        if not merged.get("updated_at"):
            merged["updated_at"] = _now()
        _restore_claimed_verification_gift(key, merged)
        _store_profile(key, merged)
    if _as_dict(merged.get("claimReceipts")).get("verification_pack"):
        from .member_access import remember_pack_claim
        remember_pack_claim(key)
    return merged


def _init_data(
    init_data: str | None,
    x_telegram_init_data: str | None,
) -> str:
    return (x_telegram_init_data or init_data or "").strip()


def _public_equipped(raw: Any) -> list[dict]:
    out: list[dict] = []
    for item in _as_list(raw)[:3]:
        if isinstance(item, dict):
            out.append({
                "key": str(item.get("key") or "")[:80],
                "name": str(item.get("name") or item.get("title") or "Achievement")[:120],
                "title": str(item.get("title") or item.get("name") or "")[:120],
                "description": str(item.get("description") or item.get("desc") or "")[:400],
                "image": str(item.get("image") or item.get("src") or item.get("image_url") or "")[:500],
                "art": str(item.get("art") or "")[:8000],
            })
        elif str(item or "").strip():
            key = str(item).strip()[:80]
            out.append({"key": key, "name": key, "title": key, "description": "", "image": "", "art": ""})
    return out


def public_card(user_id: str) -> dict:
    key = str(user_id or "").strip()
    profile = load_profile(key) if key else None
    if not profile:
        return {
            "found": False,
            "user_id": key,
            "profile": None,
            "feed_style": {},
            "equipped_achievements": [],
        }
    return {
        "found": True,
        "user_id": key,
        "profile": {
            "level": profile.get("level") or 1,
            "memberSince": profile.get("memberSince") or "",
            "title": profile.get("title") or "none",
            "feed": profile.get("feed") or {},
        },
        "feed_style": profile.get("feed") or {},
        "equipped_achievements": _public_equipped(profile.get("equippedAchievements")),
    }


def _member_id(init_data: str) -> str:
    user = resolve_telegram_user(init_data)
    user_id = user.get("id")
    if user_id is None:
        raise HTTPException(status_code=400, detail="Telegram Mini App user was not provided")
    return str(user_id)


class MemberProfilePayload(BaseModel):
    init_data: str | None = None
    profile: dict[str, Any] = Field(default_factory=dict)
    replace: bool = False


class AdminMemberProfilePayload(BaseModel):
    admin_secret: str
    profile: dict[str, Any] = Field(default_factory=dict)
    replace: bool = False


def _exp_required_for_level(level: int) -> int:
    lv = max(1, int(level or 1))
    return 150 + lv * 50


def _subtract_exp(profile: dict, amount: int) -> None:
    remaining = max(0, int(amount or 0))
    level = max(1, int(profile.get("level") or 1))
    exp = max(0, int(profile.get("exp") or 0))
    while remaining > 0:
        if exp >= remaining:
            exp -= remaining
            remaining = 0
            break
        remaining -= exp
        if level <= 1:
            exp = 0
            remaining = 0
            break
        level -= 1
        exp = _exp_required_for_level(level)
    profile["level"] = level
    profile["exp"] = exp
    profile["expMax"] = _exp_required_for_level(level)
    exp_view = _as_dict(profile.get("expView"))
    exp_view["level"] = level
    exp_view["exp"] = exp
    profile["expView"] = exp_view


def revoke_claim_events(user_id: str, event_prefixes: list[str] | tuple[str, ...] | str) -> dict:
    """Remove matching claim receipts / history rows and subtract their EXP.

    ``event_prefixes`` matches exact ids and scoped variants like
    ``pulse-approved:12:reset:TOKEN``.
    """
    key = str(user_id or "").strip()
    prefixes = [str(item).strip() for item in (
        [event_prefixes] if isinstance(event_prefixes, str) else list(event_prefixes or [])
    ) if str(item or "").strip()]
    if not key or not prefixes:
        return {"revoked": False, "amount": 0, "event_ids": []}

    def matches(event_id: str) -> bool:
        value = str(event_id or "")
        for prefix in prefixes:
            if value == prefix or value.startswith(f"{prefix}:"):
                return True
        return False

    with _LOCK:
        profile = _load_stored_profile(key)
        if profile is None:
            return {"revoked": False, "amount": 0, "event_ids": []}
        history = list(profile.get("expHistory") or [])
        matched_ids: list[str] = []
        amount_by_id: dict[str, int] = {}
        kept = []
        for row in history:
            if not isinstance(row, dict):
                continue
            event_id = str(row.get("id") or "")
            if matches(event_id):
                matched_ids.append(event_id)
                try:
                    amount_by_id[event_id] = amount_by_id.get(event_id, 0) + max(
                        0, int(row.get("amount") or row.get("exp") or 0)
                    )
                except (TypeError, ValueError):
                    pass
                continue
            kept.append(row)
        claim_ids = _as_dict(profile.get("claimEventIds"))
        approval_claims = _as_dict(profile.get("approvalClaims"))
        for event_id in list(claim_ids.keys()):
            if matches(event_id):
                matched_ids.append(str(event_id))
                claim_ids.pop(event_id, None)
        for event_id in list(approval_claims.keys()):
            if not matches(event_id):
                continue
            matched_ids.append(str(event_id))
            if amount_by_id.get(event_id, 0) <= 0:
                amount_by_id[event_id] = _approval_claim_amount(approval_claims.get(event_id), 50)
            approval_claims.pop(event_id, None)
        matched_ids = sorted(set(matched_ids))
        revoked_pulse_ids = {
            str(item).split(":")[1]
            for item in matched_ids
            if str(item).startswith("pulse-approved:") and len(str(item).split(":")) >= 2
        }
        for pulse_id in revoked_pulse_ids:
            exact = f"pulse-approved:{pulse_id}"
            if not any(
                key == exact or key.startswith(f"{exact}:")
                for key, value in amount_by_id.items()
                if value > 0
            ):
                amount_by_id[exact] = 50
        amount = sum(max(0, int(value or 0)) for value in amount_by_id.values())
        if not matched_ids and amount <= 0:
            return {"revoked": False, "amount": 0, "event_ids": []}
        revoked = _as_dict(profile.get("revokedClaimEventIds"))
        for prefix in prefixes:
            revoked[prefix] = True
        for event_id in matched_ids:
            revoked[str(event_id)] = True
        profile["expHistory"] = kept
        profile["claimEventIds"] = claim_ids
        profile["approvalClaims"] = approval_claims
        profile["revokedClaimEventIds"] = revoked
        if amount > 0:
            _subtract_exp(profile, amount)
        stats = _as_dict(profile.get("stats"))
        if revoked_pulse_ids:
            try:
                stats["pulseSubmitted"] = max(0, int(stats.get("pulseSubmitted") or 0) - len(revoked_pulse_ids))
            except (TypeError, ValueError):
                stats["pulseSubmitted"] = 0
            profile["stats"] = stats
        profile["updated_at"] = _now()
        _store_profile(key, normalize_profile(_strip_revoked_claims(profile)))
    return {"revoked": True, "amount": amount, "event_ids": matched_ids}


@router.get("/profile")
def get_my_profile(
    init_data: str | None = None,
    x_telegram_init_data: str | None = Header(default=None, alias="X-Telegram-Init-Data"),
):
    user_id = _member_id(_init_data(init_data, x_telegram_init_data))
    profile = load_profile(user_id)
    return {"status": "ok", "user_id": user_id, "found": bool(profile), "profile": profile}


@router.put("/profile")
def put_my_profile(
    payload: MemberProfilePayload,
    x_telegram_init_data: str | None = Header(default=None, alias="X-Telegram-Init-Data"),
):
    user_id = _member_id(_init_data(payload.init_data, x_telegram_init_data))
    stored = save_profile(user_id, payload.profile, replace=bool(payload.replace))
    return {"status": "ok", "user_id": user_id, "profile": stored}


@router.get("/public-profile")
def get_public_profile(user_id: str):
    return {"status": "ok", **public_card(user_id)}


@router.get("/{user_id}/profile")
def admin_get_profile(user_id: str, admin_secret: str):
    _admin(admin_secret)
    profile = load_profile(user_id)
    return {"status": "ok", "user_id": str(user_id), "found": bool(profile), "profile": profile}


@router.put("/{user_id}/profile")
def admin_put_profile(user_id: str, payload: AdminMemberProfilePayload):
    _admin(payload.admin_secret)
    stored = save_profile(str(user_id), payload.profile, replace=bool(payload.replace))
    return {"status": "ok", "user_id": str(user_id), "profile": stored}

