import os
import tempfile
import unittest
from unittest import mock

_temp_dir = tempfile.TemporaryDirectory()
os.environ.setdefault("ALCOVE_STATE_DB_PATH", os.path.join(_temp_dir.name, "state.db"))
os.environ.setdefault("ALCOVE_RUNTIME_STATE_PATH", os.path.join(_temp_dir.name, "runtime.json"))
os.environ.setdefault("FEATURE_FLAGS_PATH", os.path.join(_temp_dir.name, "feature_flags.json"))
os.environ.setdefault("PULSE_SETTINGS_PATH", os.path.join(_temp_dir.name, "pulse_settings.json"))
os.environ.setdefault("SAFETY_SETTINGS_PATH", os.path.join(_temp_dir.name, "safety_settings.json"))
os.environ.setdefault("VERIFY_FLOW_LOG_PATH", os.path.join(_temp_dir.name, "verification_flow_events.jsonl"))
os.environ["BOT_SYNC_SECRET"] = "test-admin-secret"
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test-bot-token")

from api import main, member_progress


class PulseAutoApproveTests(unittest.TestCase):
    def setUp(self):
        self._orig_secret = main.BOT_SYNC_SECRET
        main.BOT_SYNC_SECRET = "test-admin-secret"
        main.pulse_question_suggestions[:] = []
        if os.path.exists(member_progress._db_path()):
            os.remove(member_progress._db_path())
        self._patches = [
            mock.patch.object(main, "pulse_admin_notify"),
            mock.patch.object(main, "queue_pulse_question_review_notification"),
            mock.patch.object(main, "archive_pulse_question_from_suggestion"),
            mock.patch.object(main, "save_runtime_state"),
            mock.patch.object(main, "remove_archived_pulse_question"),
            mock.patch.object(main, "cancel_pending_pulse_question_review_notifications"),
            mock.patch.object(main, "ensure_single_red_slot"),
        ]
        for patcher in self._patches:
            patcher.start()

    def tearDown(self):
        for patcher in self._patches:
            patcher.stop()
        main.BOT_SYNC_SECRET = self._orig_secret
        main.pulse_question_suggestions[:] = []

    def _seed_member_progress(self, user_id: str, suggestion_id: int, amount: int = 50):
        event_id = f"pulse-approved:{suggestion_id}"
        member_progress.save_profile(
            user_id,
            {
                "level": 2,
                "exp": 80,
                "expMax": 250,
                "stats": {"pulseSubmitted": 1},
                "claimEventIds": {event_id: True},
                "approvalClaims": {event_id: True},
                "expHistory": [
                    {
                        "id": event_id,
                        "amount": amount,
                        "actionKey": "pulse_question_1",
                        "at": "2026-12-06T12:00:00Z",
                        "day": "2026-12-06",
                    }
                ],
            },
            replace=True,
        )

    def test_auto_approve_helper_schedules_tomorrow(self):
        entry = {
            "id": 11,
            "pool": "green",
            "question": "What helps you feel grounded today?",
            "status": "pending_review",
            "schedule_mode": "tomorrow",
            "user_id": 4242,
            "username": "member",
        }
        main.auto_approve_pulse_question_for_tomorrow(entry, reviewed_by="auto")
        self.assertEqual(entry["status"], "approved")
        self.assertEqual(entry["schedule_mode"], "tomorrow")
        self.assertEqual(entry["reviewed_by"], "auto")
        self.assertTrue(entry.get("active_from_day_key"))
        self.assertNotEqual(entry.get("active_from_day_key"), main.pulse_day_key())

    def test_submit_endpoint_auto_approves(self):
        identity = {
            "user_id": 4242,
            "username": "member",
            "display_name": "Member",
            "label": "Member",
        }
        payload = main.PulseQuestionSuggestion(
            question="What helps you feel grounded today?",
            pool="green",
            category="General",
            user_id=4242,
            username="member",
        )
        with mock.patch.object(main, "pulse_user_identity", return_value=identity), \
             mock.patch.object(main, "pulse_unlimited_question_submit", return_value=True):
            result = main.submit_pulse_question_suggestion(payload)
        self.assertEqual(result["status"], "ok")
        entry = result["entry"]
        self.assertEqual(entry["status"], "approved")
        self.assertEqual(entry["schedule_mode"], "tomorrow")
        self.assertIn("lined up for tomorrow", result["message"].lower())

    def test_unapprove_removes_from_schedule_and_revokes_exp(self):
        entry = {
            "id": 77,
            "pool": "green",
            "category": "General",
            "question": "Share one calm habit?",
            "status": "approved",
            "schedule_mode": "tomorrow",
            "active_from_day_key": "2099-01-02",
            "user_id": 4242,
            "username": "member",
            "display_name": "Member",
        }
        main.pulse_question_suggestions.append(entry)
        self._seed_member_progress("4242", 77, amount=50)

        main.apply_admin_pulse_question_action(entry, "unapprove")

        self.assertEqual(entry["status"], "unapproved")
        self.assertIsNone(entry.get("active_from_day_key"))
        self.assertTrue(entry.get("progression_revoked_at"))
        profile = member_progress.load_profile("4242")
        self.assertEqual(profile["exp"], 30)
        self.assertNotIn("pulse-approved:77", profile.get("claimEventIds") or {})
        self.assertEqual(profile["stats"]["pulseSubmitted"], 0)

    def test_my_pulses_includes_unapproved_as_ineligible(self):
        entry = {
            "id": 88,
            "pool": "green",
            "question": "Unapproved question",
            "status": "unapproved",
            "day_key": main.pulse_day_key(),
            "submitted_at": "2026-12-06T10:00:00+00:00",
            "reviewed_at": "2026-12-06T11:00:00+00:00",
            "progression_revoked_at": "2026-12-06T11:00:00+00:00",
            "user_id": 4242,
            "username": "member",
        }
        main.pulse_question_suggestions.append(entry)
        identity = {"user_id": 4242, "username": "member"}
        payload = main.pulse_my_pulses_payload(identity)
        today_ids = [row["suggestion_id"] for row in payload["today"]]
        self.assertIn(88, today_ids)
        row = next(item for item in payload["today"] if item["suggestion_id"] == 88)
        self.assertFalse(row["progression_eligible"])
        self.assertEqual(row["status"], "unapproved")
        self.assertTrue(row.get("progression_revoked_at"))

    def test_stale_profile_sync_cannot_restore_revoked_pulse_exp(self):
        self._seed_member_progress("4242", 77, amount=50)
        revoked = member_progress.revoke_claim_events("4242", "pulse-approved:77")
        self.assertTrue(revoked["revoked"])
        after = member_progress.load_profile("4242")
        self.assertEqual(after["exp"], 30)
        self.assertIn("pulse-approved:77", after.get("revokedClaimEventIds") or {})

        stale = {
            "level": 2,
            "exp": 80,
            "expMax": 250,
            "updated_at": "2099-01-01T00:00:00+00:00",
            "stats": {"pulseSubmitted": 1},
            "claimEventIds": {"pulse-approved:77": True},
            "approvalClaims": {"pulse-approved:77": True},
            "expHistory": [
                {
                    "id": "pulse-approved:77",
                    "amount": 50,
                    "actionKey": "pulse_question_1",
                    "at": "2026-12-06T12:00:00Z",
                    "day": "2026-12-06",
                }
            ],
        }
        saved = member_progress.save_profile("4242", stale, replace=False)
        self.assertEqual(saved["exp"], 30)
        self.assertNotIn("pulse-approved:77", saved.get("claimEventIds") or {})
        self.assertNotIn("pulse-approved:77", saved.get("approvalClaims") or {})
        self.assertEqual(saved["stats"]["pulseSubmitted"], 0)
        self.assertIn("pulse-approved:77", saved.get("revokedClaimEventIds") or {})

    def test_resubmit_applies_pool_before_auto_approve(self):
        entry = {
            "id": 91,
            "pool": "green",
            "category": "General",
            "question": "Old rejected",
            "status": "rejected",
            "resubmit_allowed": True,
            "user_id": 4242,
            "username": "member",
            "display_name": "Member",
            "rejection_reason": "off topic",
            "reviewed_at": "2026-12-06T10:00:00+00:00",
        }
        main.pulse_question_suggestions.append(entry)
        with mock.patch.object(main, "pulse_rejection_replacement_used_today", return_value=False), \
             mock.patch.object(main, "find_resubmittable_rejected_pulse_question", return_value=entry), \
             mock.patch.object(main, "pulse_consume_rejection_replacement"), \
             mock.patch.object(main, "ensure_single_red_slot") as ensure_red, \
             mock.patch.object(main, "archive_pulse_question_from_suggestion") as archive:
            result = main.resubmit_rejected_pulse_question(
                4242,
                "member",
                "Replacement red pulse question?",
                pool="red",
                category="General",
            )
        self.assertEqual(result["status"], "ok")
        self.assertEqual(entry["pool"], "red")
        self.assertEqual(entry["status"], "approved")
        ensure_red.assert_called()
        archive.assert_called()
        archived_entry = archive.call_args[0][0]
        self.assertEqual(archived_entry.get("pool"), "red")


if __name__ == "__main__":
    unittest.main()
