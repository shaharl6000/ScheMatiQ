"""Tests for bounded in-memory caches in ChatSessionStore and ReferenceFillService."""

from __future__ import annotations

import time

from app.services.chat.session_store import ChatSessionState, ChatSessionStore
from app.services.reference_fill_service import FillOperation, ReferenceFillService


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
