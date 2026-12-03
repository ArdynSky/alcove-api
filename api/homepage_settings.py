from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import tempfile
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from fastapi import APIRouter, File, Form, HTTPException, UploadFile
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field

router = APIRouter(tags=["homepage"])
_LOCK = threading.RLock()
_LOG = logging.getLogger("alcove.homepage")
_OPTIMIZE_STARTED = False

TILE_KEYS = ("live_room", "profile", "connect", "archive")

DEFAULT_TILE_COPY = {
    "live_room": {
        "info_title": "LIVE ROOM",
        "info_description": (
            "View VC schedule, take part in interactive games, debates, discussions and live feed."
        ),
    },
    "profile": {
        "info_title": "PROFILE",
        "info_description": (
            "Access your profile, customise your experience, and exchange EXP for rewards."
        ),
    },
    "connect": {
        "info_title": "CONNECT",
        "info_description": (
            "Ask and answer questions anonymously, celebrate and award fellow Alcove members."
        ),
    },
    "archive": {
        "info_title": "ARCHIVE",
        "info_description": (
            "Access the full Alcove interaction history including Pulse, Spotlight and VC sessions."
        ),
    },
}

IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp", ".gif"}
VIDEO_EXTENSIONS = {".mp4", ".webm", ".m4v"}
IMAGE_MAX_BYTES = 5 * 1024 * 1024
VIDEO_MAX_BYTES = 40 * 1024 * 1024


def _persistent_data_dir() -> Path:
    for key in (
        "HOMEPAGE_SETTINGS_PATH",
        "HOMEPAGE_MEDIA_DIR",
        "ALCOVE_RUNTIME_STATE_PATH",
        "ALCOVE_STATE_DB_PATH",
        "FEATURE_FLAGS_PATH",
        "FOX_MESSAGES_PATH",
        "SAFETY_SETTINGS_PATH",
    ):
        raw = os.getenv(key, "").strip()
        if not raw:
            continue
        path = Path(raw).expanduser()
        if key.endswith("_DIR"):
            return path.resolve()
        parent = path.parent
        if str(parent):
            return parent.resolve()
    return Path.cwd()


def _settings_path() -> Path:
    configured = os.getenv("HOMEPAGE_SETTINGS_PATH", "").strip()
    if configured:
        return Path(configured).expanduser().resolve()
    return _persistent_data_dir() / "homepage_settings.json"


def _media_dir() -> Path:
    configured = os.getenv("HOMEPAGE_MEDIA_DIR", "").strip()
    if configured:
        path = Path(configured).expanduser().resolve()
    else:
        path = _persistent_data_dir() / "homepage-media"
    path.mkdir(parents=True, exist_ok=True)
    return path


def _admin(secret: str | None) -> None:
    expected = os.getenv("BOT_SYNC_SECRET", "")
    if not expected:
        raise HTTPException(status_code=503, detail="Admin secret is not configured")
    if not secret or secret != expected:
        raise HTTPException(status_code=403, detail="Invalid admin secret")


def _clean_url(value: Any) -> str:
    text = str(value or "").strip().strip("'\"")[:2000]
    if not text:
        return ""
    if text.startswith("//"):
        text = f"https:{text}"
    elif text and not text.startswith(("/", "http://", "https://", "data:", "blob:", "assets")):
        host = text.split("/", 1)[0]
        if "." in host and " " not in host:
            text = f"https://{text}"
    if "drive.google.com/file/d/" in text:
        start = text.find("drive.google.com/file/d/") + len("drive.google.com/file/d/")
        file_id = text[start:].split("/", 1)[0].split("?", 1)[0]
        if file_id:
            return f"https://drive.google.com/uc?export=view&id={file_id}"
    if "dropbox.com/" in text:
        text = (
            text.replace("www.dropbox.com", "dl.dropboxusercontent.com")
            .replace("?dl=0", "")
            .replace("&dl=0", "")
        )
    if "imgur.com/" in text and "i.imgur.com/" not in text:
        slug = text.rstrip("/").rsplit("/", 1)[-1].split("?", 1)[0]
        slug = slug.replace("gallery/", "").replace("a/", "")
        if slug:
            return f"https://i.imgur.com/{slug}.jpg"
    return text


PREVIEW_OPACITY_OPTIONS = {25, 50, 75}
DEFAULT_PREVIEW_OPACITY = 50


def _normalize_preview_opacity(raw: Any) -> int:
    try:
        value = int(raw)
    except (TypeError, ValueError):
        return DEFAULT_PREVIEW_OPACITY
    if value in PREVIEW_OPACITY_OPTIONS:
        return value
    return DEFAULT_PREVIEW_OPACITY


def _default_tile(key: str) -> dict:
    copy = DEFAULT_TILE_COPY[key]
    return {
        "preview_video_url": "",
        "preview_opacity": DEFAULT_PREVIEW_OPACITY,
        "cta": "LET'S GO!",
        "info_title": copy["info_title"],
        "info_description": copy["info_description"],
    }


def default_homepage_settings() -> dict:
    return {
        "background_video_url": "",
        "fallback_image_url": "",
        "logo_url": "",
        "bottom_banner_url": "",
        # Up to three bottom overlays. Image 1 is also mirrored in bottom_banner_url
        # so older clients keep working.
        "bottom_banner_urls": [],
        # App launch splash clips (index.html). One is chosen at random on open.
        "splash_video_urls": [],
        # Default lobby loop on live-holding when no VC / no per-agenda holding video.
        "idle_holding_video_url": "",
        "tiles": {key: _default_tile(key) for key in TILE_KEYS},
    }


def _normalize_bottom_banner_urls(raw: Any) -> list[str]:
    urls: list[str] = []
    if isinstance(raw, dict):
        candidates = (
            raw.get("bottom_banner_urls")
            or raw.get("bottomBannerUrls")
            or raw.get("bottom_banners")
            or []
        )
        if isinstance(candidates, list):
            for item in candidates:
                cleaned = _clean_url(item)
                if cleaned and cleaned not in urls:
                    urls.append(cleaned)
        for key in (
            "bottom_banner_url",
            "bottomBannerUrl",
            "bottom_banner",
            "bottom_banner_url_2",
            "bottomBannerUrl2",
            "bottom_banner_url_3",
            "bottomBannerUrl3",
        ):
            cleaned = _clean_url(raw.get(key))
            if cleaned and cleaned not in urls:
                urls.append(cleaned)
    elif isinstance(raw, list):
        for item in raw:
            cleaned = _clean_url(item)
            if cleaned and cleaned not in urls:
                urls.append(cleaned)
    return urls[:3]


def _normalize_splash_video_urls(raw: Any) -> list[str]:
    """Up to four launch clips. Dedupes while preserving slot order."""
    urls: list[str] = []
    if isinstance(raw, dict):
        candidates = (
            raw.get("splash_video_urls")
            or raw.get("splashVideoUrls")
            or raw.get("launch_video_urls")
            or raw.get("launchVideoUrls")
            or []
        )
        if isinstance(candidates, list):
            for item in candidates:
                cleaned = _clean_url(item)
                if cleaned and cleaned not in urls:
                    urls.append(cleaned)
        for key in (
            "splash_video_url",
            "splashVideoUrl",
            "splash_video_url_2",
            "splashVideoUrl2",
            "splash_video_url_3",
            "splashVideoUrl3",
            "splash_video_url_4",
            "splashVideoUrl4",
            "launch_video_url",
            "launchVideoUrl",
        ):
            cleaned = _clean_url(raw.get(key))
            if cleaned and cleaned not in urls:
                urls.append(cleaned)
    elif isinstance(raw, list):
        for item in raw:
            cleaned = _clean_url(item)
            if cleaned and cleaned not in urls:
                urls.append(cleaned)
    return urls[:4]


def _normalize_tile(key: str, raw: Any) -> dict:
    base = _default_tile(key)
    if not isinstance(raw, dict):
        return base
    title = str(raw.get("info_title") or base["info_title"]).strip()[:80] or base["info_title"]
    description = (
        str(raw.get("info_description") or base["info_description"]).strip()[:400]
        or base["info_description"]
    )
    cta = str(raw.get("cta") or base["cta"]).strip()[:40] or base["cta"]
    return {
        "preview_video_url": _clean_url(
            raw.get("preview_video_url")
            or raw.get("previewVideoUrl")
            or raw.get("video_url")
            or raw.get("videoUrl")
            or ""
        ),
        "preview_opacity": _normalize_preview_opacity(
            raw.get("preview_opacity", raw.get("previewOpacity", base["preview_opacity"]))
        ),
        "cta": cta,
        "info_title": title.upper() if title.isascii() else title,
        "info_description": description,
    }


def normalize_homepage_settings(raw: Any) -> dict:
    base = default_homepage_settings()
    if not isinstance(raw, dict):
        return base
    tiles_raw = raw.get("tiles") if isinstance(raw.get("tiles"), dict) else {}
    bottom_banner_urls = _normalize_bottom_banner_urls(raw)
    splash_video_urls = _normalize_splash_video_urls(raw)
    return {
        "background_video_url": _clean_url(
            raw.get("background_video_url")
            or raw.get("backgroundVideoUrl")
            or raw.get("background_video")
            or ""
        ),
        "fallback_image_url": _clean_url(
            raw.get("fallback_image_url")
            or raw.get("fallbackImageUrl")
            or raw.get("fallback_image")
            or ""
        ),
        "logo_url": _clean_url(raw.get("logo_url") or raw.get("logoUrl") or ""),
        "bottom_banner_url": bottom_banner_urls[0] if bottom_banner_urls else "",
        "bottom_banner_urls": bottom_banner_urls,
        "splash_video_urls": splash_video_urls,
        "idle_holding_video_url": _clean_url(
            raw.get("idle_holding_video_url")
            or raw.get("idleHoldingVideoUrl")
            or raw.get("idle_lobby_video_url")
            or raw.get("idleLobbyVideoUrl")
            or ""
        ),
        "tiles": {key: _normalize_tile(key, tiles_raw.get(key)) for key in TILE_KEYS},
    }


def load_homepage_settings() -> dict:
    path = _settings_path()
    if not path.exists():
        return default_homepage_settings()
    try:
        with path.open("r", encoding="utf-8") as handle:
            saved = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return default_homepage_settings()
    return normalize_homepage_settings(saved)


def save_homepage_settings(settings: dict) -> dict:
    normalized = normalize_homepage_settings(settings)
    path = _settings_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    with _LOCK:
        with path.open("w", encoding="utf-8") as handle:
            json.dump(normalized, handle, indent=2, sort_keys=True)
    return normalized


def _sanitize_stem(original_name: str) -> str:
    stem = Path(original_name or "homepage-media").stem
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", stem).strip("-_").lower()
    return (cleaned or "homepage-media")[:48]


def _public_media_url(filename: str) -> str:
    return f"/api/homepage-media/{filename}"


def _resolve_media_file(filename: str) -> Path:
    safe = Path(filename or "").name
    if not safe or safe != filename or ".." in safe:
        raise HTTPException(status_code=404, detail="Media not found")
    path = _media_dir() / safe
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Media not found")
    return path


def _media_type_for(path: Path) -> str:
    ext = path.suffix.lower()
    return {
        ".png": "image/png",
        ".jpg": "image/jpeg",
        ".jpeg": "image/jpeg",
        ".webp": "image/webp",
        ".gif": "image/gif",
        ".mp4": "video/mp4",
        ".m4v": "video/mp4",
        ".webm": "video/webm",
    }.get(ext, "application/octet-stream")


def _ffmpeg_exe() -> str | None:
    found = shutil.which("ffmpeg")
    if found:
        return found
    try:
        import imageio_ffmpeg

        return imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None


def _mp4_is_faststart(path: Path) -> bool:
    try:
        with path.open("rb") as handle:
            head = handle.read(262144)
    except OSError:
        return False
    moov = head.find(b"moov")
    mdat = head.find(b"mdat")
    return moov >= 0 and (mdat < 0 or moov < mdat)


def _remux_video_faststart(source: Path) -> Path:
    """Rewrite MP4/M4V/WebM so metadata comes first (mobile WebView friendly).

    Returns the path to use. On success this replaces ``source`` in place.
    If ffmpeg is unavailable or remux fails, returns ``source`` unchanged.
    """
    ffmpeg = _ffmpeg_exe()
    if not ffmpeg:
        _LOG.warning("homepage media: ffmpeg unavailable; skipping faststart remux")
        return source
    if source.suffix.lower() == ".mp4" and _mp4_is_faststart(source):
        return source

    tmp_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            prefix=f"{source.stem}-faststart-",
            suffix=source.suffix.lower() or ".mp4",
            dir=str(source.parent),
            delete=False,
        ) as tmp:
            tmp_path = Path(tmp.name)
        cmd = [
            ffmpeg,
            "-y",
            "-i",
            str(source),
            "-c",
            "copy",
            "-movflags",
            "+faststart",
            str(tmp_path),
        ]
        result = subprocess.run(
            cmd,
            check=False,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode != 0 or not tmp_path.is_file() or tmp_path.stat().st_size < 32:
            detail = (result.stderr or result.stdout or "").strip().splitlines()
            _LOG.warning(
                "homepage media: faststart remux failed for %s (%s)",
                source.name,
                detail[-1] if detail else f"exit {result.returncode}",
            )
            if tmp_path and tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            return source
        tmp_path.replace(source)
        return source
    except Exception as exc:
        _LOG.warning("homepage media: faststart remux error for %s: %s", source.name, exc)
        if tmp_path and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        return source


def optimize_homepage_media_videos() -> dict:
    """Remux existing homepage videos that are missing faststart metadata."""
    media_dir = _media_dir()
    optimized: list[str] = []
    skipped: list[str] = []
    failed: list[str] = []
    for path in sorted(media_dir.iterdir()):
        if not path.is_file() or path.suffix.lower() not in VIDEO_EXTENSIONS:
            continue
        if path.suffix.lower() == ".mp4" and _mp4_is_faststart(path):
            skipped.append(path.name)
            continue
        before = path.stat().st_size
        result = _remux_video_faststart(path)
        if result.is_file() and (
            path.suffix.lower() != ".mp4" or _mp4_is_faststart(result) or result.stat().st_size != before
        ):
            # Treat successful rewrite or already-good output as optimized/skipped.
            if path.suffix.lower() == ".mp4" and _mp4_is_faststart(result):
                if path.name not in skipped:
                    optimized.append(path.name)
            else:
                optimized.append(path.name)
        else:
            failed.append(path.name)
    return {
        "optimized": optimized,
        "skipped": skipped,
        "failed": failed,
    }


def ensure_homepage_media_optimized() -> None:
    global _OPTIMIZE_STARTED
    if _OPTIMIZE_STARTED:
        return
    _OPTIMIZE_STARTED = True

    def _run() -> None:
        try:
            summary = optimize_homepage_media_videos()
            _LOG.info("homepage media optimize: %s", summary)
        except Exception as exc:
            _LOG.warning("homepage media optimize failed: %s", exc)

    threading.Thread(target=_run, name="homepage-media-optimize", daemon=True).start()


class HomepageTileUpdate(BaseModel):
    preview_video_url: Optional[str] = ""
    preview_opacity: Optional[int] = DEFAULT_PREVIEW_OPACITY
    cta: Optional[str] = "LET'S GO!"
    info_title: Optional[str] = ""
    info_description: Optional[str] = ""


class HomepageSettingsUpdate(BaseModel):
    admin_secret: str
    background_video_url: Optional[str] = ""
    fallback_image_url: Optional[str] = ""
    logo_url: Optional[str] = ""
    bottom_banner_url: Optional[str] = ""
    bottom_banner_urls: Optional[list[str]] = None
    splash_video_urls: Optional[list[str]] = None
    splash_video_url: Optional[str] = None
    splash_video_url_2: Optional[str] = None
    splash_video_url_3: Optional[str] = None
    splash_video_url_4: Optional[str] = None
    idle_holding_video_url: Optional[str] = ""
    tiles: dict[str, HomepageTileUpdate] = Field(default_factory=dict)


@router.get("/api/homepage-settings")
def get_homepage_settings():
    return {"status": "ok", "settings": load_homepage_settings()}


@router.post("/api/homepage-settings")
def update_homepage_settings(payload: HomepageSettingsUpdate):
    _admin(payload.admin_secret)
    current = load_homepage_settings()
    tiles: dict[str, dict] = {}
    for key in TILE_KEYS:
        tile_payload = payload.tiles.get(key)
        current_tile = current["tiles"][key]
        if tile_payload is None:
            tiles[key] = current_tile
            continue
        data = tile_payload.model_dump()
        tiles[key] = {
            "preview_video_url": data.get("preview_video_url", ""),
            "preview_opacity": _normalize_preview_opacity(
                data.get("preview_opacity", current_tile.get("preview_opacity"))
            ),
            "cta": data.get("cta") or current_tile["cta"],
            "info_title": data.get("info_title") or current_tile["info_title"],
            "info_description": data.get("info_description") or current_tile["info_description"],
        }
    if payload.bottom_banner_urls is not None:
        bottom_payload = {
            "bottom_banner_urls": payload.bottom_banner_urls,
            "bottom_banner_url": payload.bottom_banner_url or "",
        }
    else:
        # Older clients (Host Control idle-lobby save) only send image 1.
        # Keep images 2–3 from the stored settings.
        preserved = list(current.get("bottom_banner_urls") or [])
        first = _clean_url(payload.bottom_banner_url)
        if first:
            preserved = [first, *[url for url in preserved[1:] if url != first]]
        elif preserved:
            preserved = preserved[1:]
        bottom_payload = {"bottom_banner_urls": preserved}

    splash_fields = {
        "splash_video_urls",
        "splash_video_url",
        "splash_video_url_2",
        "splash_video_url_3",
        "splash_video_url_4",
    }
    if splash_fields & set(payload.model_fields_set):
        splash_payload = {
            "splash_video_urls": payload.splash_video_urls,
            "splash_video_url": payload.splash_video_url,
            "splash_video_url_2": payload.splash_video_url_2,
            "splash_video_url_3": payload.splash_video_url_3,
            "splash_video_url_4": payload.splash_video_url_4,
        }
    else:
        # Host Control idle-lobby save omits splash clips — keep the configured set.
        splash_payload = {"splash_video_urls": list(current.get("splash_video_urls") or [])}

    settings = save_homepage_settings(
        {
            "background_video_url": payload.background_video_url or "",
            "fallback_image_url": payload.fallback_image_url or "",
            "logo_url": payload.logo_url or "",
            **bottom_payload,
            **splash_payload,
            "idle_holding_video_url": payload.idle_holding_video_url or "",
            "tiles": tiles,
        }
    )
    return {"status": "ok", "settings": settings}


@router.post("/api/admin/homepage-media/upload")
async def upload_homepage_media(
    admin_secret: str = Form(...),
    file: UploadFile = File(...),
    label: str = Form(""),
    slot: str = Form(""),
):
    _admin(admin_secret)
    ext = Path(file.filename or "upload.bin").suffix.lower()
    limit = VIDEO_MAX_BYTES if ext in VIDEO_EXTENSIONS else IMAGE_MAX_BYTES
    content = await file.read(limit + 1)
    if not content:
        raise HTTPException(status_code=400, detail="Empty file")
    if ext in IMAGE_EXTENSIONS:
        if len(content) > IMAGE_MAX_BYTES:
            raise HTTPException(status_code=400, detail="Image too large (max 5 MB)")
        kind = "image"
    elif ext in VIDEO_EXTENSIONS:
        if len(content) > VIDEO_MAX_BYTES:
            raise HTTPException(status_code=400, detail="Video too large (max 40 MB)")
        kind = "video"
    else:
        raise HTTPException(status_code=400, detail="Use PNG, JPEG, WebP, GIF, MP4, or WebM")

    stem = _sanitize_stem(label or file.filename or slot or "homepage")
    filename = f"{stem}-{uuid.uuid4().hex[:8]}{ext}"
    path = _media_dir() / filename
    with path.open("wb") as handle:
        handle.write(content)
    if kind == "video":
        path = _remux_video_faststart(path)
        filename = path.name
    entry = {
        "id": uuid.uuid4().hex[:12],
        "filename": filename,
        "label": str(label or stem).strip()[:80] or filename,
        "slot": str(slot or "").strip()[:40],
        "kind": kind,
        "url": _public_media_url(filename),
        "uploaded_at": datetime.now(timezone.utc).isoformat(),
        "size_bytes": path.stat().st_size if path.is_file() else len(content),
        "faststart": bool(
            kind == "video"
            and path.suffix.lower() == ".mp4"
            and _mp4_is_faststart(path)
        ),
    }
    return {"status": "ok", "asset": entry}


@router.post("/api/admin/homepage-media/optimize")
def optimize_homepage_media(admin_secret: str = Form(...)):
    _admin(admin_secret)
    summary = optimize_homepage_media_videos()
    return {"status": "ok", **summary}


@router.get("/api/homepage-media/{filename}")
def get_homepage_media(filename: str):
    ensure_homepage_media_optimized()
    path = _resolve_media_file(filename)
    return FileResponse(path, media_type=_media_type_for(path), headers={"Cache-Control": "public, max-age=2592000"})


@router.delete("/api/admin/homepage-media/{filename}")
def delete_homepage_media(filename: str, admin_secret: str):
    _admin(admin_secret)
    path = _resolve_media_file(filename)
    try:
        path.unlink()
    except OSError as exc:
        raise HTTPException(status_code=500, detail="Could not delete media") from exc
    return {"status": "ok", "filename": filename}
