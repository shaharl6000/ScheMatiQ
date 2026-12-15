"""Unit tests for WebSocketBroadcasterMixin.broadcast_schema_completed."""

from unittest.mock import AsyncMock

import pytest

from app.services.websocket_mixin import WebSocketBroadcasterMixin


class _DummyBroadcaster(WebSocketBroadcasterMixin):
    def __init__(self):
        self.websocket_manager = AsyncMock()


@pytest.mark.asyncio
async def test_broadcast_schema_completed_emits_expected_event():
    broadcaster = _DummyBroadcaster()
    payload = {
        "query": "How do justices use Jewish law?",
        "columns": [{"name": "citation"}],
        "total_columns": 1,
    }

    await broadcaster.broadcast_schema_completed("sess-1", payload)

    broadcaster.websocket_manager.broadcast_to_session.assert_awaited_once()
    session_id, message = broadcaster.websocket_manager.broadcast_to_session.call_args.args
    assert session_id == "sess-1"
    assert message["type"] == "schema_completed"
    assert message["data"] == payload
    assert "timestamp" in message
