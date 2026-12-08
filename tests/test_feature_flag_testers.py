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

from api import main


class FeatureFlagTesterUsernamesTests(unittest.TestCase):
    def setUp(self):
        if os.path.exists(main.FEATURE_FLAGS_PATH):
            os.remove(main.FEATURE_FLAGS_PATH)

    def test_tester_usernames_round_trip(self):
        main.save_feature_flags(main.load_feature_flags(), ["@Alice", "bob", "ALICE"])
        self.assertEqual(main.load_tester_usernames(), ["alice", "bob"])

    def test_preserves_tester_usernames_when_saving_page_flags(self):
        main.save_feature_flags(main.load_feature_flags(), ["preview_user"])
        flags = main.load_feature_flags()
        flags["pages"]["cards"] = True
        main.save_feature_flags(flags)
        self.assertEqual(main.load_tester_usernames(), ["preview_user"])

    def test_get_feature_flags_includes_tester_usernames(self):
        main.save_feature_flags(main.load_feature_flags(), ["tester_one"])
        payload = main.get_feature_flags()
        self.assertEqual(payload["tester_usernames"], ["tester_one"])
        self.assertIn("pages", payload["features"])

    def test_owner_tools_profile_tester_flag_defaults_on(self):
        payload = main.get_feature_flags()
        self.assertIn("owner_tools", payload["features"])
        self.assertTrue(payload["features"]["owner_tools"]["profile_tester_tools"])
        schema = payload["schema"]["owner_tools"]["items"]["profile_tester_tools"]
        self.assertEqual(schema["label"], "Show +50 EXP / Reset on @ardyn_sky Profile")

    def test_owner_tools_flag_updates_through_feature_flags_endpoint(self):
        from unittest import mock

        with mock.patch.object(main, "BOT_SYNC_SECRET", "test-admin-secret"):
            result = main.update_feature_flags(
                main.FeatureFlagsUpdate(
                    owner_tools={"profile_tester_tools": False},
                    admin_secret="test-admin-secret",
                ),
                x_bot_sync_secret="test-admin-secret",
            )
        self.assertEqual(result["status"], "ok")
        self.assertFalse(result["features"]["owner_tools"]["profile_tester_tools"])
        self.assertFalse(main.get_feature_flags()["features"]["owner_tools"]["profile_tester_tools"])

    def test_reward_catalog_rejects_retired_effect_items(self):
        self.assertIsNone(
            main._normalize_reward_pack_item({"type": "effect", "id": "shimmer"})
        )

    def test_reward_catalog_preserves_skin_layer_layout(self):
        stamp = main._normalize_reward_pack_item(
            {"type": "skin", "id": "crest", "layout": "square"}
        )
        banner = main._normalize_reward_pack_item(
            {"type": "skin", "id": "scene", "skin_layout": "wide"}
        )
        self.assertEqual(stamp["layout"], "stamp")
        self.assertEqual(banner["layout"], "banner")

    def test_level_pack_item_conflicts_detect_reused_ids(self):
        conflicts = main.level_pack_item_conflicts(
            {
                "level_11": {
                    "items": [
                        {
                            "type": "sticker",
                            "id": "alcove_connect_sticker",
                            "name": "Alcove Connect",
                            "image": "https://example/connect.png",
                        }
                    ]
                },
                "level_15": {
                    "items": [
                        {
                            "type": "sticker",
                            "id": "alcove_connect_sticker",
                            "name": "Alcove Wellbeing",
                            "image": "https://example/wellbeing.png",
                        }
                    ]
                },
            }
        )
        self.assertEqual(len(conflicts), 1)
        self.assertEqual(conflicts[0]["id"], "alcove_connect_sticker")
        self.assertEqual(set(conflicts[0]["packs"]), {"level_11", "level_15"})

    def test_level_pack_item_conflicts_allow_identical_reuse(self):
        conflicts = main.level_pack_item_conflicts(
            {
                "level_2": {
                    "items": [
                        {
                            "type": "sticker",
                            "id": "star",
                            "name": "Star",
                            "image": "https://example/star.png",
                        }
                    ]
                },
                "level_4": {
                    "items": [
                        {
                            "type": "sticker",
                            "id": "star",
                            "name": "Star",
                            "image": "https://example/star.png",
                        }
                    ]
                },
            }
        )
        self.assertEqual(conflicts, [])

    def test_achievement_uploads_filter_retired_effect_items(self):
        achievements = main.normalize_reward_achievements(
            [
                {
                    "id": "test-achievement",
                    "name": "Test",
                    "items": [
                        {"type": "effect", "id": "sparkle"},
                        {"type": "skin", "id": "crest", "layout": "stamp"},
                    ],
                }
            ]
        )
        self.assertEqual(
            achievements[0]["items"],
            [{"type": "skin", "id": "crest", "layout": "stamp"}],
        )

    def test_message_colors_keep_twenty_slots_in_order(self):
        slots = main.normalize_message_colors(
            [
                {"slot": 4, "name": "Sky", "swatch": "28a4e7"},
                {"slot": 1, "id": "rose", "name": "Rose", "swatch": "#e94b78"},
                {"slot": 2, "name": "Nope", "swatch": "red"},
                {"slot": 1, "id": "rose", "name": "Duplicate", "swatch": "#111111"},
                {"id": "base", "name": "Cream", "swatch": "#ffffff"},
            ]
        )
        self.assertEqual(len(slots), 20)
        self.assertEqual(slots[0], {"slot": 1, "id": "rose", "name": "Rose", "swatch": "#E94B78"})
        self.assertEqual(slots[1]["id"], "")
        self.assertEqual(slots[3], {"slot": 4, "id": "sky", "name": "Sky", "swatch": "#28A4E7"})
        self.assertTrue(all(slot["id"] != "base" for slot in slots))
        self.assertEqual(len(main.empty_reward_catalog()["message_colors"]), 20)


if __name__ == "__main__":
    unittest.main()
