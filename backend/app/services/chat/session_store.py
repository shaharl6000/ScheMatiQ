"""In-memory store for Gemini chat sessions and pending confirmations."""

from __future__ import annotations

from collections import OrderedDict
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

from app.core.config import CHAT_SESSION_CACHE_MAX_SIZE, CHAT_SESSION_TTL_SECONDS


@dataclass
class PendingToolCall:
    tool_name: str
    args: dict[str, Any]
    function_call_part: Any


@dataclass
class ChatSessionState:
    client: Any
    chat: Any
    workspace_session_id: str
    session_mode: str
    chat_id: Optional[str] = None
    # The resolved model the SDK chat was built with. A Gemini chat is bound to
    # its model at creation, so this lets a reattach tell a plain refresh (same
    # model -> reuse) from a model switch (different model -> rebuild).
    model: Optional[str] = None
    pending: Optional[PendingToolCall] = None
    # Gemini calls made since the last quota flush (chat bypasses the
    # schematiq LLM backends, so calls are counted here explicitly).
    pending_llm_calls: int = 0
    # Set by a Stop request to cooperatively halt the running turn. The run loop
    # checks it at step boundaries and bails without persisting, so the turn is
    # discarded rather than half-committed. Reset at the start of every turn.
    stop_requested: bool = False
    # Monotonic timestamp updated on every store lookup/create for idle TTL eviction.
    last_accessed: float = field(default_factory=time.monotonic)

    def begin_turn(self) -> None:
        """Reset per-turn cooperative stop flag before starting or resuming a turn."""
        self.stop_requested = False

    def request_stop(self) -> None:
        """Signal the in-flight turn to halt at the next step boundary."""
        self.stop_requested = True

    def set_pending_confirmation(
        self,
        tool_name: str,
        args: dict[str, Any],
        function_call_part: Any,
    ) -> PendingToolCall:
        """Record an expensive tool call awaiting user confirmation."""
        pending = PendingToolCall(
            tool_name=tool_name,
            args=args,
            function_call_part=function_call_part,
        )
        self.pending = pending
        return pending

    def consume_pending_confirmation(self) -> Optional[PendingToolCall]:
        """Pop and return the pending confirmation, if any."""
        pending = self.pending
        self.pending = None
        return pending

    def record_llm_call(self) -> None:
        """Increment un-flushed Gemini LLM call counter for this chat session."""
        self.pending_llm_calls += 1

    def take_pending_llm_calls(self) -> int:
        """Return and reset the un-flushed Gemini LLM call count."""
        calls = self.pending_llm_calls
        self.pending_llm_calls = 0
        return calls


class ChatSessionStore:
    """Bounded LRU + idle-TTL cache of live Gemini chat sessions.

    Chat transcripts are persisted to storage, so evicting an idle session only
    drops its in-memory SDK object; the next turn transparently rebuilds it from
    the persisted transcript in ``ChatAgentService._get_or_create_session``.
    """

    def __init__(
        self,
        *,
        max_sessions: Optional[int] = None,
        ttl_seconds: Optional[float] = None,
        pending_ttl_seconds: Optional[float] = None,
    ) -> None:
        self._max_sessions = max(
            1,
            CHAT_SESSION_CACHE_MAX_SIZE if max_sessions is None else max_sessions,
        )
        self._ttl_seconds = (
            CHAT_SESSION_TTL_SECONDS if ttl_seconds is None else ttl_seconds
        )
        # Sessions awaiting user confirmation of a pending tool call cannot be
        # reconstructed from persisted history alone, so give them a longer
        # grace period (4x the idle TTL by default) before expiring.
        self._pending_ttl_seconds = (
            self._ttl_seconds * 4
            if pending_ttl_seconds is None
            else pending_ttl_seconds
        )
        self._sessions: "OrderedDict[str, ChatSessionState]" = OrderedDict()

    def _prune_expired(self) -> None:
        if self._ttl_seconds <= 0 or not self._sessions:
            return
        now = time.monotonic()
        expired = [
            cid
            for cid, state in self._sessions.items()
            if (now - state.last_accessed)
            > (
                self._pending_ttl_seconds
                if state.pending is not None
                else self._ttl_seconds
            )
        ]
        for cid in expired:
            self._sessions.pop(cid, None)

    def _evict_one_lru(self) -> None:
        """Evict the oldest session without a pending confirmation, falling back
        to the overall oldest entry if every cached session has one."""
        for cid, state in self._sessions.items():
            if state.pending is None:
                self._sessions.pop(cid, None)
                return
        self._sessions.popitem(last=False)

    def create(self, state: ChatSessionState) -> str:
        self._prune_expired()
        chat_id = str(uuid.uuid4())
        state.last_accessed = time.monotonic()
        self._sessions[chat_id] = state
        self._sessions.move_to_end(chat_id)
        while len(self._sessions) > self._max_sessions:
            self._evict_one_lru()
        return chat_id

    def get(self, chat_id: str) -> Optional[ChatSessionState]:
        self._prune_expired()
        state = self._sessions.get(chat_id)
        if state is not None:
            state.last_accessed = time.monotonic()
            self._sessions.move_to_end(chat_id)
        return state

    def get_by_workspace_session(
        self, workspace_session_id: str
    ) -> Optional[ChatSessionState]:
        """Return the live chat for a workspace session, if one is in memory.

        One chat per project: a client that lost its ``chat_id`` (page refresh)
        or holds a stale id (after a redeploy repopulated the store) reattaches
        to the existing conversation instead of starting a new empty one. At
        most one state exists per workspace session under the current flow, so
        the first match is authoritative.
        """
        self._prune_expired()
        for cid, state in self._sessions.items():
            if state.workspace_session_id == workspace_session_id:
                state.last_accessed = time.monotonic()
                self._sessions.move_to_end(cid)
                return state
        return None

    def delete(self, chat_id: str) -> None:
        self._sessions.pop(chat_id, None)


chat_session_store = ChatSessionStore()
