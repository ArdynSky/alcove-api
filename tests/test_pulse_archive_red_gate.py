import os
import tempfile
import unittest

_temp_dir = tempfile.TemporaryDirectory()
os.environ.setdefault("ALCOVE_STATE_DB_PATH", os.path.join(_temp_dir.name, "state.db"))
os.environ.setdefault("ALCOVE_RUNTIME_STATE_PATH", os.path.join(_temp_dir.name, "runtime.json"))
os.environ.setdefault("FEATURE_FLAGS_PATH", os.path.join(_temp_dir.name, "feature_flags.json"))
os.environ.setdefault("PULSE_SETTINGS_PATH", os.path.join(_temp_dir.name, "pulse_settings.json"))
os.environ.setdefault("SAFETY_SETTINGS_PATH", os.path.join(_temp_dir.name, "safety_settings.json"))
os.environ.setdefault("VERIFY_FLOW_LOG_PATH", os.path.join(_temp_dir.name, "verification_flow_events.jsonl"))
os.environ["BOT_SYNC_SECRET"] = "test-admin-secret"
os.environ.setdefault("TELEGRAM_BOT_TOKEN", "test-bot-token")

from api import main


class PulseArchiveRedGateTests(unittest.TestCase):
    def setUp(self):
        self._entries = list(main.pulse_entries)
        self._heat = main.pulse_heat_threshold
        self._save = main.save_runtime_state
        main.pulse_entries[:] = []
        main.pulse_heat_threshold = lambda: 2
        main.save_runtime_state = lambda *args, **kwargs: True
        main.ensure_pulse_archive_store()
        # Clear archive tables for a clean slate.
        import sqlite3
        from contextlib import closing
        with closing(sqlite3.connect(main.STATE_DB_PATH)) as conn, conn:
            conn.execute("DELETE FROM pulse_archive_answers")
            conn.execute("DELETE FROM pulse_archive_questions")

    def tearDown(self):
        main.pulse_entries[:] = self._entries
        main.pulse_heat_threshold = self._heat
        main.save_runtime_state = self._save

    def _archive_red(self, day_key=None, suggestion_id=901):
        day = day_key or main.pulse_day_key()
        main.archive_pulse_question_from_suggestion({
            "id": suggestion_id,
            "pool": "red",
            "status": "approved",
            "question": "What secret heat question should stay hidden?",
            "category": "General",
            "active_from_day_key": day,
            "submitted_at": "2026-01-01T00:00:00+00:00",
            "reviewed_at": "2026-01-01T00:00:00+00:00",
            "user_id": 7,
            "username": "admin",
            "display_name": "Admin",
            "source": "test",
        })

    def _archive_green(self, suggestion_id=902):
        main.archive_pulse_question_from_suggestion({
            "id": suggestion_id,
            "pool": "green",
            "status": "approved",
            "question": "What kind of day have you really been having?",
            "category": "General",
            "active_from_day_key": main.pulse_day_key(),
            "submitted_at": "2026-01-01T00:00:00+00:00",
            "reviewed_at": "2026-01-01T00:00:00+00:00",
            "user_id": 7,
            "username": "admin",
            "display_name": "Admin",
            "source": "test",
        })

    def _payload(self):
        return main.build_member_pulse_archive_payload(
            viewer={"user_id": 11, "username": "member"},
            view="questions",
            page=1,
            limit=50,
        )

    def test_red_hidden_before_heat_unlock(self):
        self._archive_green()
        self._archive_red()
        questions = self._payload().get("questions") or []
        pools = [q.get("pool") for q in questions]
        self.assertIn("green", pools)
        self.assertNotIn("red", pools)

    def test_red_visible_after_heat_unlock(self):
        self._archive_green()
        self._archive_red()
        main.pulse_entries.extend([
            {
                "id": 1,
                "day_key": main.pulse_day_key(),
                "pulse_type": "green",
                "question": "What kind of day have you really been having?",
                "status": "completed",
                "sender_user_id": 11,
                "sender_username": "member",
                "response_answer": "Busy.",
            },
            {
                "id": 2,
                "day_key": main.pulse_day_key(),
                "pulse_type": "green",
                "question": "What kind of day have you really been having?",
                "status": "completed",
                "sender_user_id": 12,
                "sender_username": "other",
                "response_answer": "Calm.",
            },
        ])
        self.assertTrue(main.pulse_heat_unlocked())
        questions = self._payload().get("questions") or []
        red = [q for q in questions if q.get("pool") == "red"]
        self.assertEqual(len(red), 1)
        self.assertIn("secret heat question", red[0].get("question") or "")

    def test_future_red_stays_hidden(self):
        tomorrow = "2099-01-01"
        self._archive_red(day_key=tomorrow, suggestion_id=903)
        main.pulse_entries.append({
            "id": 3,
            "day_key": main.pulse_day_key(),
            "pulse_type": "green",
            "question": "green",
            "status": "completed",
            "sender_user_id": 11,
            "sender_username": "member",
            "response_answer": "Enough for heat.",
        })
        main.pulse_entries.append({
            "id": 4,
            "day_key": main.pulse_day_key(),
            "pulse_type": "green",
            "question": "green",
            "status": "completed",
            "sender_user_id": 12,
            "sender_username": "other",
            "response_answer": "Also enough.",
        })
        questions = self._payload().get("questions") or []
        self.assertFalse(any(q.get("pool") == "red" for q in questions))

    def test_future_green_stays_hidden_until_live_day(self):
        tomorrow = main.pulse_next_day_key()
        main.archive_pulse_question_from_suggestion({
            "id": 904,
            "pool": "green",
            "status": "approved",
            "question": "What should wait until tomorrow to show in Archive?",
            "category": "General",
            "active_from_day_key": tomorrow,
            "submitted_at": "2026-01-01T00:00:00+00:00",
            "reviewed_at": "2026-01-01T00:00:00+00:00",
            "user_id": 7,
            "username": "admin",
            "display_name": "Admin",
            "source": "test",
        })
        self._archive_green(suggestion_id=905)
        questions = self._payload().get("questions") or []
        texts = [q.get("question") or "" for q in questions]
        self.assertTrue(any("kind of day" in text for text in texts))
        self.assertFalse(any("wait until tomorrow" in text for text in texts))
        self.assertFalse(main.member_pulse_archive_entry_live({
            "active_from_day_key": tomorrow,
            "pool": "green",
        }))
        self.assertTrue(main.member_pulse_archive_entry_live({
            "active_from_day_key": main.pulse_day_key(),
            "pool": "green",
        }))

    def test_scheduling_reserved_question_refreshes_archive_live_day(self):
        entry = main.create_admin_pulse_question(
            "What reserved green question should appear after scheduling?",
            pool="green",
            schedule_mode="reserve",
            source="test",
            display_name="Admin",
        )
        suggestion_id = int(entry["id"])
        self.assertFalse(bool((entry.get("active_from_day_key") or "").strip()))
        # Reserved rows are archived with a null live day and must stay hidden.
        questions = self._payload().get("questions") or []
        self.assertFalse(any(q.get("suggestion_id") == suggestion_id for q in questions))

        result = main.bot_schedule_reserved_pulse_question(
            suggestion_id,
            {"active_from_day_key": main.pulse_day_key()},
            x_bot_sync_secret="test-admin-secret",
        )
        self.assertEqual(result.get("status"), "ok")
        questions = self._payload().get("questions") or []
        match = [q for q in questions if q.get("suggestion_id") == suggestion_id]
        self.assertEqual(len(match), 1)
        self.assertEqual(match[0].get("active_from_day_key"), main.pulse_day_key())


if __name__ == "__main__":
    unittest.main()
