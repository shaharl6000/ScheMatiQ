"""Tests for bounded in-memory caches in SessionManager, ChatSessionStore, and ReferenceFillService."""

from __future__ import annotations

import time
from typing import Any, Dict, List, Optional

import pytest

from app.models.session import SessionMetadata, SessionStatus, SessionType, VisualizationSession
from app.services.chat.session_store import ChatSessionState, ChatSessionStore
from app.services.reference_fill_service import FillOperation, ReferenceFillService
from app.services.session_manager import SessionManager


class _InMemoryStorage:
    """Minimal sync StorageInterface double for SessionManager cache tests."""

    saves_over_network = False

    def __init__(self) -> None:
        self.saved: Dict[str, dict] = {}
        self.reads: List[str] = []

    def save_session_sync(self, session_id: str, data: dict) -> None:
        self.saved[session_id] = data

    def get_session_sync(self, session_id: str) -> Optional[dict]:
        self.reads.append(session_id)
        data = self.saved.get(session_id)
        return dict(data) if data is not None else None


def _make_session(sid: str) -> VisualizationSession:
    return VisualizationSession(
        id=sid,
        type=SessionType.SCHEMATIQ,
        status=SessionStatus.COMPLETED,
        metadata=SessionMetadata(source="test"),
    )


def test_session_manager_lru_evicts_oldest_and_rehydrates_from_storage(monkeypatch):
    storage = _InMemoryStorage()
    mgr = SessionManager(storage=storage, max_cached_sessions=2)

    s1, s2, s3 = _make_session("s1"), _make_session("s2"), _make_session("s3")
    mgr.create_session(s1)
    mgr.create_session(s2)
    # Touch s1 so s2 becomes least recently used.
    assert mgr.get_session("s1") is s1
    mgr.create_session(s3)

    assert set(mgr._sessions.keys()) == {"s1", "s3"}
    assert "s2" not in mgr._sessions

    # Evicted session transparently re-hydrates from storage.
    reloaded = mgr.get_session("s2")
    assert reloaded is not None
    assert reloaded.id == "s2"
    assert storage.reads == ["s2"]
    assert set(mgr._sessions.keys()) == {"s3", "s2"}


def test_session_manager_does_not_evict_active_session(monkeypatch):
    import app.services as services_mod

    storage = _InMemoryStorage()
    mgr = SessionManager(storage=storage, max_cached_sessions=2)
    monkeypatch.setattr(
        services_mod.concurrency_limiter,
        "is_session_active",
        lambda sid: sid == "s1",
    )

    mgr.create_session(_make_session("s1"))
    mgr.create_session(_make_session("s2"))
    mgr.create_session(_make_session("s3"))

    # s1 is oldest, but active — s2 must be evicted instead.
    assert set(mgr._sessions.keys()) == {"s1", "s3"}


def test_chat_session_store_lru_eviction():
    store = ChatSessionStore(max_sessions=2, ttl_seconds=3600)
    id1 = store.create(ChatSessionState(client=None, chat=None, workspace_session_id="w1", session_mode="s"))
    id2 = store.create(ChatSessionState(client=None, chat=None, workspace_session_id="w2", session_mode="s"))
    # Access id1 so id2 becomes LRU.
    assert store.get(id1) is not None
    id3 = store.create(ChatSessionState(client=None, chat=None, workspace_session_id="w3", session_mode="s"))

    assert store.get(id1) is not None
    assert store.get(id2) is None
    assert store.get(id3) is not None


def test_chat_session_store_ttl_prunes_idle_entries():
    store = ChatSessionStore(max_sessions=10, ttl_seconds=10.0)
    state_old = ChatSessionState(client=None, chat=None, workspace_session_id="w-old", session_mode="s")
    state_fresh = ChatSessionState(client=None, chat=None, workspace_session_id="w-fresh", session_mode="s")
    id_old = store.create(state_old)
    id_fresh = store.create(state_fresh)

    # Backdate state_old beyond TTL.
    state_old.last_accessed = time.monotonic() - 20.0

    assert store.get(id_old) is None
    assert store.get_by_workspace_session("w-old") is None
    assert store.get(id_fresh) is state_fresh
    assert store.get_by_workspace_session("w-fresh") is state_fresh


def test_reference_fill_service_prunes_finished_ops_only(monkeypatch):
    import app.services.reference_fill_service as rfs

    monkeypatch.setattr(rfs, "_MAX_STORED_OPS", 2)
    svc = ReferenceFillService(None, None, None, None)

    svc._ops["op-running"] = FillOperation(
        fill_id="op-running", session_id="s1", column="c", reference_filename="r.txt", total=1, status="running"
    )
    svc._ops["op-done-1"] = FillOperation(
        fill_id="op-done-1", session_id="s2", column="c", reference_filename="r.txt", total=1, status="completed"
    )
    svc._ops["op-done-2"] = FillOperation(
        fill_id="op-done-2", session_id="s3", column="c", reference_filename="r.txt", total=1, status="completed"
    )

    with svc._lock:
        svc._prune_finished_ops_locked()

    assert "op-running" in svc._ops
    assert "op-done-1" not in svc._ops
    assert "op-done-2" in svc._ops
