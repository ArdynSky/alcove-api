"""Dummy audience must re-arm after Host Control resets the same agenda."""

from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace


def _load_rehearsal_audience():
    path = Path(__file__).resolve().parents[1] / "tools" / "rehearsal_audience.py"
    spec = importlib.util.spec_from_file_location("rehearsal_audience_reset", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


class _FakeClient:
    def __init__(self):
        self._seen_qa_ids = {"old"}
        self._answered_rounds = {("g", 1)}
        self._joined_games = {"g"}
        self._debate_session = "old-debate"
        self._thoughts_session = "old-thoughts"
        self._drawing_session = "old-drawing"
        self._drawing_submitted = {"91001"}
        self._poll_voted = {"poll-1"}
        self._agenda_id = "agenda-1"
        self._progress_key = "agenda-1:item-2:item-1"
        self._had_progress = True
        self.admin = {}
        self.bot = {}
        self._calls = []

    def get(self, path, headers=None):
        self._calls.append(("GET", path))
        if path == "/agendas/running":
            return 200, {
                "agenda": {
                    "id": "agenda-1",
                    "status": "rehearsal",
                    "current_item_id": None,
                    "completed_item_ids": [],
                }
            }
        return 200, {}


def test_same_agenda_progress_reset_clears_dummy_caches():
    mod = _load_rehearsal_audience()
    client = _FakeClient()

    # Avoid network side effects from activity helpers during this unit check.
    mod._debate = lambda _c: None
    mod._question_game = lambda _c: None
    mod._drawing = lambda _c: None
    mod._discussion = lambda _c: None
    mod._poll = lambda _c: None

    mod.tick(client)

    assert client._debate_session == ""
    assert client._thoughts_session == ""
    assert client._drawing_session == ""
    assert client._drawing_submitted == set()
    assert client._joined_games == set()
    assert client._answered_rounds == set()
    assert client._seen_qa_ids == set()
    assert client._poll_voted == set()
    assert client._had_progress is False
    assert client._progress_key == "agenda-1::"
