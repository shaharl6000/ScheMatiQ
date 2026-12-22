"""Tests for bounded in-memory caches in ChatSessionStore and ReferenceFillService."""

from __future__ import annotations

import time

from app.services.chat.session_store import ChatSessionState, ChatSessionStore, PendingToolCall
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


def test_chat_session_store_preserves_pending_confirmation_longer_and_over_idle_lru():
    store = ChatSessionStore(max_sessions=2, ttl_seconds=10.0)
    pending_state = ChatSessionState(
        client=None,
        chat=None,
        workspace_session_id="w-pending",
        session_mode="s",
        pending=PendingToolCall(tool_name="reextract", args={}, function_call_part=None),
    )
    idle_state = ChatSessionState(
        client=None, chat=None, workspace_session_id="w-idle", session_mode="s"
    )
    id_pending = store.create(pending_state)
    id_idle = store.create(idle_state)

    # Exceeding max_sessions evicts the idle session rather than the older pending one.
    id_new = store.create(
        ChatSessionState(client=None, chat=None, workspace_session_id="w-new", session_mode="s")
    )
    assert store.get(id_pending) is pending_state
    assert store.get(id_idle) is None
    assert store.get(id_new) is not None

    # Past idle TTL (10s) but within extended pending TTL (40s): still retained.
    pending_state.last_accessed = time.monotonic() - 25.0
    assert store.get(id_pending) is pending_state

    # Past extended pending TTL (40s): pruned so abandoned tabs cannot leak.
    pending_state.last_accessed = time.monotonic() - 50.0
    assert store.get(id_pending) is None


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


async def test_confirm_and_cancel_on_expired_chat_return_cleared_pending():
    """An evicted/expired chat must clear the client's confirmation card instead
    of raising, so the card cannot get stuck and block re-extraction."""
    from app.services.chat.agent_service import chat_agent_service

    missing_id = "chat-id-that-is-not-in-the-store"

    confirmed = await chat_agent_service.confirm_pending("w-any", missing_id)
    assert confirmed["pending_action"] is None
    assert confirmed["chat_id"] == missing_id
    assert confirmed["status"] == "complete"
    assert confirmed["messages"] and confirmed["messages"][0]["kind"] == "text"

    cancelled = await chat_agent_service.cancel_pending("w-any", missing_id)
    assert cancelled["pending_action"] is None
    assert cancelled["chat_id"] == missing_id
    assert cancelled["status"] == "complete"
