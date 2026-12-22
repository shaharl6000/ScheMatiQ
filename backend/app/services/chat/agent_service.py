"""Gemini chat agent with manual function-calling loop."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
import uuid
from typing import Any, Optional

from app.core.config import (
    CHAT_MAX_MESSAGES_PER_SESSION,
    DEVELOPER_MODE,
    LLM_CALL_GLOBAL_LIMIT,
)
from app.services import websocket_manager
from schematiq.core.llm_call_tracker import LLMCallTracker, QuotaExceededError

from .deps import (
    CHAT_MODEL,
    get_gemini_api_key,
    reextraction_service,
    schematiq_runner,
    session_manager,
)
from .session_store import ChatSessionState, PendingToolCall, chat_session_store
from .tool_executor import tool_executor
from .tool_registry import (
    TOOL_BY_NAME,
    available_tools_prompt_addendum,
    get_tools_for_context,
    to_function_declarations,
    tool_running_label,
)

logger = logging.getLogger(__name__)

MAX_TOOL_ITERATIONS = 10


class _StreamedChatResponse:
    """Aggregate Gemini stream chunks into the shape used by the agent loop."""

    def __init__(
        self,
        *,
        text: str = "",
        function_calls: Optional[list[Any]] = None,
        message_emitted: bool = False,
        stopped: bool = False,
    ) -> None:
        self.text = text
        self.function_calls = function_calls or []
        self.message_emitted = message_emitted
        self.stopped = stopped


CHAT_SYSTEM_PROMPT = """You are the ScheMatiQ workspace assistant.

Terminology (do not confuse these):
- Observation unit: the entity each table row represents (Observation Unit tab). Tools: get_observation_unit, edit_observation_unit.
- Schema columns: fields in the data table (Schema tab). Tools: get_schema, edit_column, add_column, delete_column.
- Table rows: individual instances of the observation unit. Tools: preview_data, update_cell, add_unit, remove_unit.
- Reference documents: optional external lookup material the user attached (e.g. a spreadsheet mapping each judge to the president who appointed them). They are NOT source documents and do NOT define rows; they are supplementary context. Tools: list_reference_sources, read_reference_source.

Rules:
- Call read tools before edits: get_schema for columns, get_observation_unit for the row entity definition.
- Never guess column names. If the user mentions the Observation Unit tab or what a row represents, use edit_observation_unit — not edit_column.
- edit_column can update a column's name, definition, and/or rationale (why the column matters / how to extract it). When the user asks to add or change a rationale, pass the `rationale` argument — do not claim it is unsupported. Confirm WHICH column they mean from get_schema before editing, and never edit several columns unless the user explicitly asked for all of them.
- After edit_observation_unit or schema definition changes (edit_column, add_column, delete_column), existing table values may be stale. Offer reextract to refresh values from documents, or run_schematiq / continue_discovery when the user wants schema rediscovery.
- Manual update_cell edits do not require re-extraction unless the user asks to repopulate from documents.
- When a question may depend on information not in the source documents (e.g. external attributes of an entity), call list_reference_sources to see if the user attached a relevant reference document, then read_reference_source to consult it. You may also combine it with your own knowledge. If a reference document contains an attribute that is not yet a column and looks useful, you may suggest add_column for it. To fill or update an existing column from a reference document, use fill_column_from_reference (it runs the model per row over the full reference and fills each row as it completes) rather than reading the reference and writing cells yourself; do NOT use reextract or reprocess, which only re-run extraction from the source documents.
- When you fill a cell with a value taken from a reference document (via update_cell), pass that reference's reference_id so the cell is marked as sourced from it and attributed correctly. Do not pass reference_id for values you did not take from a reference.
- fill_column_from_reference is asynchronous: it returns immediately with status "started" and a background job then fills every row and streams the cells into the table on its own. After you call it, STOP working on that column in this turn — do NOT call read_reference_source, do NOT call update_cell for that column, and do NOT poll preview_data or get_status waiting for the values. Simply tell the user the fill has started and that cells will appear as each row completes. The background job writes the values, not you; filling them yourself would double-write and race with the job.
- Extraction tools (reextract, extract_cells, reprocess, rediscover, run_schematiq, continue_discovery) start asynchronous work. Claim that a new run started ONLY when that tool's result has status "started" and an operation_id (or explicitly says execution started). get_status reports the overall project state; a "completed" project status is never evidence that a new extraction run started. list_documents, data_summary, and preview_data are also not evidence that a run started. After a successful asynchronous start, stop this turn and report the start; do not poll those read tools.
- If a tool returns an error, the requested action did not complete or start. State that clearly and never turn read-only follow-up results into a success claim. If the user later explicitly asks to retry the failed action, call the same tool again with the same scope (the normal confirmation gate still applies).
- Cheap tools run immediately. Expensive extraction tools require user confirmation.
- Reply concisely in plain English after completing the requested work.
"""


QUOTA_EXCEEDED_CHAT_MESSAGE = (
    "The system has reached its LLM usage quota and cannot run this request "
    "right now. Please contact us to restore access."
)

MESSAGE_CAP_CHAT_MESSAGE = (
    "This project has reached its chat message limit "
    f"({CHAT_MAX_MESSAGES_PER_SESSION} messages). The table and documents are "
    "unaffected and remain editable. Please contact us if you need the limit "
    "raised."
)

# The durable source of truth for a conversation is a persisted turn log; the
# Gemini chat object is a transient cache rebuilt from it after a restart. The
# transcript lives in its own per-session file (not the session blob, which is
# rewritten whole on every unrelated edit), matching the existing data.jsonl
# convention: the `data` bucket keyed by session id.
CHAT_HISTORY_BUCKET = "data"
CHAT_HISTORY_VERSION = 1


def _chat_history_path(session_id: str) -> str:
    return f"{session_id}/chat_history.json"


class ChatAgentService:
    def __init__(self) -> None:
        self._executor = tool_executor
        self._genai_client: Any = None
        self._client_lock = threading.Lock()

    @staticmethod
    async def _ensure_quota_available() -> None:
        """Raise ``QuotaExceededError`` if the global LLM quota is exhausted.

        Chat calls Gemini directly (bypassing the schematiq LLM backends), so
        the quota must be enforced here explicitly. Bypassed in developer
        mode, mirroring the pipeline routes. Runs in a thread because the
        check may hit the Google Sheets API.
        """
        if DEVELOPER_MODE:
            return
        await asyncio.to_thread(
            schematiq_runner.check_global_quota, LLM_CALL_GLOBAL_LIMIT
        )

    @staticmethod
    def _message_cap_reached(session_id: str) -> bool:
        """Return True when this workspace session is out of chat messages.

        Reads the count off the persisted session record, so the cap survives a
        redeploy — an in-memory counter reset on every Railway deploy, which on
        an actively developed backend is often enough to make the cap porous.

        get_session only touches SessionManager's in-memory dict, so this is
        cheap; only the increment pays for a write.

        Read-only: the count is bumped once a turn is actually going to run, so
        a capped request does not keep pushing it up. Bypassed in developer mode
        and when the cap is set to 0.
        """
        if DEVELOPER_MODE or CHAT_MAX_MESSAGES_PER_SESSION <= 0:
            return False
        session = session_manager.get_session(session_id)
        if session is None:
            # The route layer rejects unknown sessions before reaching this, so
            # this is only hit in tests or by a direct service call. Don't cap
            # something we cannot count.
            return False
        return session.chat_messages_used >= CHAT_MAX_MESSAGES_PER_SESSION

    @staticmethod
    async def _record_message_used(session_id: str) -> None:
        """Persist one more consumed chat message for this workspace session.

        update_session writes through to the storage backend synchronously, so it
        goes to a thread — matching how the other services record LLM usage.
        Best effort: failing to bill a message must not fail the user's turn.
        """
        if DEVELOPER_MODE or CHAT_MAX_MESSAGES_PER_SESSION <= 0:
            return
        try:
            session = session_manager.get_session(session_id)
            if session is None:
                return
            session.chat_messages_used += 1
            await asyncio.to_thread(session_manager.update_session, session)
        except Exception as exc:
            logger.warning(
                "could not record chat message use for session %s: %s", session_id, exc
            )

    @staticmethod
    async def _flush_llm_usage(state: ChatSessionState) -> None:
        """Record this turn's Gemini calls toward the global LLM quota."""
        calls = state.take_pending_llm_calls()
        if not calls:
            return
        try:
            record_id = f"chat-{(state.chat_id or 'unknown')[:8]}-{int(time.time())}"
            await asyncio.to_thread(
                schematiq_runner.record_external_usage, record_id, {"chat": calls}
            )
        except Exception as exc:
            logger.debug("Could not record chat LLM usage: %s", exc)

    @staticmethod
    def _extraction_capable(session_id: Optional[str], session_mode: str) -> bool:
        """Whether document-backed extraction tools should be offered.

        Mirrors the frontend rule
        ``canRediscoverSchema = sessionMode == 'schematiq' || hasSourceDocuments``:
        schematiq sessions are always capable; a load (imported) session becomes
        capable once its source documents are reachable. Cheap and synchronous so
        it can run per message: a local-disk check, plus a cloud-dataset check for
        imported projects whose source files live only in Supabase
        (``session.metadata.cloud_dataset``) and are read from there by the gated
        extraction path. If neither is present the extraction tools stay hidden.
        """
        if session_mode != "load":
            return True
        if not session_id:
            return False
        try:
            if reextraction_service.has_local_source_documents(session_id):
                return True
            # Cloud-backed imported session: the source files live only in the
            # session's Supabase dataset, which the local-disk check can't see.
            # precheck_document_availability resolves and reads them from there
            # (via session.metadata.cloud_dataset), so such a session is capable
            # too — otherwise the extraction tools would never be offered for a
            # cloud-only import even though the pipeline can run.
            session = session_manager.get_session(session_id)
            return bool(session and session.metadata and session.metadata.cloud_dataset)
        except Exception:  # pragma: no cover - defensive; the gate must never crash chat
            logger.debug(
                "extraction-capability check failed for %s", session_id, exc_info=True
            )
            return False

    async def list_tools(
        self,
        session_id: Optional[str],
        session_mode: str,
    ) -> list[dict[str, Any]]:
        from .tool_registry import to_public_tool_list

        tools = get_tools_for_context(
            session_id,
            session_mode,
            extraction_capable=self._extraction_capable(session_id, session_mode),
        )
        return to_public_tool_list(tools)

    async def send_message(
        self,
        session_id: str,
        message: str,
        session_mode: str,
        chat_id: Optional[str] = None,
        pinned_tool: Optional[str] = None,
        model: Optional[str] = None,
    ) -> dict[str, Any]:
        state = await self._get_or_create_session(
            session_id, session_mode, chat_id, model
        )
        outbound_messages: list[dict[str, Any]] = []
        # Enforced before the pending-action handling and the quota check, so a
        # capped session does no Gemini work at all. Creating the chat session
        # above is local to the SDK and costs no API call.
        if self._message_cap_reached(session_id):
            # Logged so a project hitting the ceiling is visible in the Railway
            # logs; there is no admin surface for this yet.
            logger.warning(
                "chat message cap reached for session %s (limit %d)",
                session_id,
                CHAT_MAX_MESSAGES_PER_SESSION,
            )
            outbound_messages.append(self._text_message(MESSAGE_CAP_CHAT_MESSAGE))
            return {
                "chat_id": state.chat_id,
                "status": "complete",
                "messages": outbound_messages,
            }
        await self._record_message_used(session_id)
        # A fresh turn clears any stale Stop intent from a prior turn BEFORE
        # aborting a pending confirmation so the cancellation function_response
        # is not short-circuited by a leftover stop_requested flag.
        state.begin_turn()
        if state.pending:
            abort_messages, new_pending = await self._abort_pending(
                state,
                reason="Superseded by a new message.",
            )
            outbound_messages.extend(abort_messages)
            if state.stop_requested:
                await self._flush_llm_usage(state)
                return {
                    "chat_id": state.chat_id,
                    "status": "stopped",
                    "messages": outbound_messages,
                    "pending_action": None,
                }
            if new_pending:
                await self._flush_llm_usage(state)
                return {
                    "chat_id": state.chat_id,
                    "status": "pending_confirmation",
                    "messages": outbound_messages,
                    "pending_action": new_pending,
                }
            if state.chat_id and chat_session_store.get(state.chat_id) is None:
                await self._flush_llm_usage(state)
                state = await self._get_or_create_session(
                    session_id, session_mode, None, model
                )
                state.begin_turn()
        user_text = message
        if pinned_tool:
            user_text = f"[User suggested tool: {pinned_tool}]\n{message}"

        try:
            await self._ensure_quota_available()
            result = await self._run_loop(state, user_text, outbound_messages)
            if result["status"] == "complete":
                await self._persist_history(state)
            elif result["status"] == "stopped":
                self._discard_stopped_turn(state)
            return {
                "chat_id": state.chat_id,
                "status": result["status"],
                "messages": outbound_messages,
                "pending_action": result.get("pending_action"),
            }
        except QuotaExceededError as exc:
            # Chat trips the quota independently of the extraction routes, so the
            # alert must be sent here too (one-time per process, handled inside).
            from app.core.email_alerts import send_quota_exceeded_alert

            send_quota_exceeded_alert(total_used=exc.used)
            outbound_messages.append(self._text_message(QUOTA_EXCEEDED_CHAT_MESSAGE))
            return {
                "chat_id": state.chat_id,
                "status": "complete",
                "messages": outbound_messages,
            }
        except Exception as exc:
            if self._is_stale_chat_error(exc) and chat_id:
                logger.warning("Stale chat session %s, starting fresh: %s", chat_id, exc)
                chat_session_store.delete(chat_id)
                state = await self._get_or_create_session(
                    session_id, session_mode, None, model
                )
                state.begin_turn()
                result = await self._run_loop(state, user_text, outbound_messages)
                if result["status"] == "complete":
                    await self._persist_history(state)
                elif result["status"] == "stopped":
                    self._discard_stopped_turn(state)
                return {
                    "chat_id": state.chat_id,
                    "status": result["status"],
                    "messages": outbound_messages,
                    "pending_action": result.get("pending_action"),
                }
            raise
        finally:
            await self._flush_llm_usage(state)

    async def confirm_pending(
        self,
        session_id: str,
        chat_id: str,
    ) -> dict[str, Any]:
        state = chat_session_store.get(chat_id)
        if not state:
            # Return a normal response (not an error) so the client clears the
            # stale confirmation card instead of leaving it stuck on screen.
            return self._expired_pending_response(
                chat_id,
                "This action expired because the chat was idle too long or the "
                "server restarted, so it was not run. Send your request again to "
                "continue. Earlier messages in this chat are kept.",
            )
        if state.workspace_session_id != session_id:
            raise ValueError("Chat session not found.")
        if not state.pending:
            raise ValueError("No pending action to confirm.")

        # Check quota before consuming the pending action so a blocked
        # confirmation can be retried once the quota is restored.
        try:
            await self._ensure_quota_available()
        except QuotaExceededError as exc:
            from app.core.email_alerts import send_quota_exceeded_alert

            send_quota_exceeded_alert(total_used=exc.used)
            return {
                "chat_id": chat_id,
                "status": "complete",
                "messages": [self._text_message(QUOTA_EXCEEDED_CHAT_MESSAGE)],
            }

        pending = state.consume_pending_confirmation()
        if pending is None:
            raise ValueError("No pending action to confirm.")
        # A confirmation resumes the turn, so clear any stale Stop intent first.
        state.begin_turn()
        outbound_messages: list[dict[str, Any]] = []
        await self._emit(state, outbound_messages,
            self._tool_log(pending.tool_name, "running", f"...{tool_running_label(pending.tool_name).lower()}")
        )
        try:
            try:
                tool_result = await self._executor.execute(
                    pending.tool_name,
                    session_id,
                    state.session_mode,
                    pending.args,
                )
            except QuotaExceededError:
                # Pending was consumed without sending a function_response;
                # discard the live SDK chat so the next turn rebuilds from the
                # last settled persisted history instead of holding a dangling
                # unanswered function_call.
                self._discard_stopped_turn(state)
                outbound_messages.append(self._text_message(QUOTA_EXCEEDED_CHAT_MESSAGE))
                return {
                    "chat_id": chat_id,
                    "status": "complete",
                    "messages": outbound_messages,
                }
            except Exception as exc:
                # A confirmed tool call is still an open Gemini function call. Feed
                # the failure back into that turn before accepting another user
                # message; otherwise the model never learns that the action failed
                # and may later infer success from unrelated read-only tool results.
                tool_result = {
                    "error": str(exc),
                    "hint": (
                        "The requested action did not start. Explain the failure "
                        "without claiming success; retry only if the user asks."
                    ),
                }
                await self._emit(state, outbound_messages,
                    self._tool_log(pending.tool_name, "error", f"Tool failed: {exc}")
                )
            else:
                await self._emit(state, outbound_messages,
                    self._tool_log(
                        pending.tool_name,
                        "done",
                        self._tool_done_message(pending.tool_name, tool_result),
                    )
                )

            response = await self._send_function_response(
                state, pending, tool_result, outbound_messages
            )
            loop_result = await self._continue_after_tool(state, response, outbound_messages)
            if loop_result["status"] == "complete":
                await self._persist_history(state)
            elif loop_result["status"] == "stopped":
                self._discard_stopped_turn(state)
            return {
                "chat_id": chat_id,
                "status": loop_result["status"],
                "messages": outbound_messages,
                "pending_action": loop_result.get("pending_action"),
            }
        finally:
            await self._flush_llm_usage(state)

    async def cancel_pending(
        self,
        session_id: str,
        chat_id: str,
    ) -> dict[str, Any]:
        """Abandon a pending expensive action without running it.

        Clears ``state.pending`` server-side and tells Gemini the tool was
        declined so the chat can accept new messages. Idempotent: cancelling
        when nothing is pending is a no-op.
        """
        state = chat_session_store.get(chat_id)
        if not state:
            # Nothing left to cancel: treat as a successful no-op so the client
            # clears the card and callers waiting on the cancel are not blocked.
            return self._expired_pending_response(
                chat_id,
                "This action had already expired, so there was nothing to cancel.",
            )
        if state.workspace_session_id != session_id:
            raise ValueError("Chat session not found.")

        state.begin_turn()
        outbound_messages, new_pending = await self._abort_pending(
            state,
            reason="User declined confirmation.",
        )
        if not new_pending and not state.stop_requested and (
            not state.chat_id or chat_session_store.get(state.chat_id) is not None
        ):
            await self._persist_history(state)
        await self._flush_llm_usage(state)
        return {
            "chat_id": chat_id,
            "status": "pending_confirmation" if new_pending else "complete",
            "messages": outbound_messages,
            "pending_action": new_pending,
        }

    def request_stop(self, session_id: str) -> bool:
        """Ask the in-flight turn for a workspace session to halt.

        Sets a cooperative flag the run loop checks at its next step boundary.
        Fire-and-forget from the client's side: the HTTP turn is already being
        abandoned, so this only tells the backend to stop working and discard
        the turn. Returns whether a live chat existed to signal.
        """
        state = chat_session_store.get_by_workspace_session(session_id)
        if state is None:
            return False
        state.request_stop()
        return True

    def _discard_stopped_turn(self, state: ChatSessionState) -> None:
        """Drop the in-memory chat so a stopped turn leaves no trace.

        The turn is not persisted, and the live SDK chat may hold a model
        function call whose response was never sent (we bailed before running
        the tool). Deleting the chat forces the next message to rebuild from the
        last *completed* persisted history, so the discarded turn cannot corrupt
        the balanced-history invariant the SDK requires.
        """
        if state.chat_id:
            chat_session_store.delete(state.chat_id)

    async def _abort_pending(
        self,
        state: ChatSessionState,
        *,
        reason: str,
    ) -> tuple[list[dict[str, Any]], Optional[dict[str, Any]]]:
        """Drop a held expensive-tool confirmation and unblock the Gemini chat."""
        pending = state.consume_pending_confirmation()
        if not pending:
            return [], None

        outbound_messages: list[dict[str, Any]] = []
        try:
            response = await self._send_function_response(
                state,
                pending,
                {"cancelled": True, "message": reason},
                outbound_messages,
            )
            loop_result = await self._continue_after_tool(
                state,
                response,
                outbound_messages,
            )
            if loop_result.get("status") == "stopped":
                self._discard_stopped_turn(state)
            return outbound_messages, loop_result.get("pending_action")
        except Exception as exc:
            logger.warning(
                "Failed to abort pending chat tool %s for session %s: %s",
                pending.tool_name,
                state.workspace_session_id,
                exc,
            )
            self._discard_stopped_turn(state)
        return outbound_messages, None

    async def _get_or_create_session(
        self,
        session_id: str,
        session_mode: str,
        chat_id: Optional[str],
        model: Optional[str] = None,
    ) -> ChatSessionState:
        if chat_id:
            existing = chat_session_store.get(chat_id)
            if existing and existing.workspace_session_id == session_id:
                return existing

        resolved_model = model or CHAT_MODEL

        # Cache miss. Before building a brand-new empty chat, reattach to the one
        # live chat for this workspace session if it is still in memory — a client
        # that refreshed (dropping its chat_id) or sent a stale id must not silently
        # start a second conversation for the same project.
        existing = chat_session_store.get_by_workspace_session(session_id)
        if existing:
            if existing.model == resolved_model:
                return existing
            # A Gemini chat is bound to its model at creation, so a live chat on a
            # different model cannot honor a switch. The UI signals a switch by
            # nulling chat_id, which lands here; drop the old chat and rebuild on
            # the requested model below, carrying the conversation forward via
            # restore. Keeps the one-chat-per-project invariant.
            chat_session_store.delete(existing.chat_id)

        # Nothing reusable in memory (first turn, a redeploy emptied the store, or a
        # model switch just dropped the old chat): restore the persisted transcript
        # so the conversation continues with full context instead of starting from
        # zero. Restore is best-effort and only ever adds context — a
        # missing/opted-out/unreadable transcript falls back to empty.
        restored = await self._load_history(session_id)
        if restored:
            client, chat = self._create_gemini_chat(
                session_id, session_mode, model, history=restored
            )
        else:
            client, chat = self._create_gemini_chat(session_id, session_mode, model)
        state = ChatSessionState(
            client=client,
            chat=chat,
            workspace_session_id=session_id,
            session_mode=session_mode,
            model=resolved_model,
        )
        new_id = chat_session_store.create(state)
        state.chat_id = new_id
        return state

    @staticmethod
    def _is_stale_chat_error(exc: Exception) -> bool:
        message = str(exc).lower()
        return "client has been closed" in message or "session not found" in message

    def _get_genai_client(self) -> Any:
        """Return a process-wide Gemini client (must outlive Chat sessions)."""
        if self._genai_client is None:
            with self._client_lock:
                if self._genai_client is None:
                    from google import genai
                    from schematiq.core.llm_backends import gemini_http_options

                    self._genai_client = genai.Client(
                        api_key=get_gemini_api_key(), http_options=gemini_http_options()
                    )
        return self._genai_client

    def _create_gemini_chat(
        self,
        session_id: str,
        session_mode: str,
        model: Optional[str] = None,
        history: Optional[list[Any]] = None,
    ) -> tuple[Any, Any]:
        from google.genai import types

        tools = get_tools_for_context(
            session_id,
            session_mode,
            extraction_capable=self._extraction_capable(session_id, session_mode),
        )
        declarations = to_function_declarations(tools)
        tool = types.Tool(function_declarations=declarations)
        config = types.GenerateContentConfig(
            tools=[tool],
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
            tool_config=types.ToolConfig(
                function_calling_config=types.FunctionCallingConfig(mode="AUTO"),
            ),
            system_instruction=CHAT_SYSTEM_PROMPT + available_tools_prompt_addendum(tools),
        )
        client = self._get_genai_client()
        resolved_model = model or CHAT_MODEL
        logger.info("Chat session using model: %s", resolved_model)
        chat = client.aio.chats.create(
            model=resolved_model, config=config, history=history or None
        )
        return client, chat

    @staticmethod
    def _get_storage() -> Any:
        """Return the process-wide storage backend (local or Supabase)."""
        from app.storage import get_storage

        return get_storage()

    @staticmethod
    def _history_opted_out(session_id: str) -> bool:
        """Whether persisting this session's transcript is disallowed.

        Persisting a transcript is a new form of retention, so it is gated by the
        same ``opt_out_data_collection`` flag that already governs research
        archival. If opt-out cannot be determined, we treat the session as opted
        out — the privacy-conservative choice, and consistent with persistence
        being strictly best-effort.
        """
        try:
            session = session_manager.get_session(session_id)
            return bool(session and session.opt_out_data_collection)
        except Exception:
            logger.debug(
                "could not read opt-out for session %s; skipping chat persistence",
                session_id,
                exc_info=True,
            )
            return True

    @staticmethod
    def _serialize_history(history: list[Any]) -> list[dict[str, Any]]:
        """Serialize the SDK's live history (``list[types.Content]``) to dicts.

        A turn that cannot be serialized is dropped rather than failing the whole
        write; restore can only ever add context, never remove function.
        """
        turns: list[dict[str, Any]] = []
        for content in history or []:
            try:
                turns.append(content.model_dump(mode="json", exclude_none=True))
            except Exception:
                logger.debug(
                    "skipping non-serializable chat history turn", exc_info=True
                )
        return turns

    @staticmethod
    def _deserialize_history(turns: list[dict[str, Any]]) -> list[Any]:
        """Rebuild ``list[types.Content]`` from persisted dicts.

        Each turn is validated independently so one malformed entry (e.g. written
        by a different ``google-genai`` version) is skipped instead of discarding
        the whole restored conversation.
        """
        from google.genai import types

        restored: list[Any] = []
        for turn in turns or []:
            try:
                restored.append(types.Content.model_validate(turn))
            except Exception:
                logger.debug("skipping malformed persisted chat turn", exc_info=True)
        return restored

    async def _load_history(self, session_id: str) -> list[Any]:
        """Restore a session's SDK history, or ``[]`` when absent/opted-out.

        Best-effort: any read or parse failure falls back to an empty history
        (today's behavior), so a restore can only add context, never break chat.
        """
        try:
            if self._history_opted_out(session_id):
                return []
            payload = await self._get_storage().download_json(
                CHAT_HISTORY_BUCKET, _chat_history_path(session_id)
            )
            if not isinstance(payload, dict):
                return []
            turns = payload.get("turns")
            if not turns:
                return []
            return self._deserialize_history(turns)
        except Exception as exc:
            logger.warning(
                "could not restore chat history for session %s: %s", session_id, exc
            )
            return []

    async def _persist_history(self, state: ChatSessionState) -> None:
        """Write the chat's current history to storage (best-effort, gated).

        Mirrors ``_record_message_used``: a failed write logs and continues so a
        storage hiccup never breaks the user's turn. Gated on opt-out. Callers
        invoke this only after a turn has settled (no dangling function call), so
        a restored history never ends on an unanswered tool request.
        """
        session_id = state.workspace_session_id
        try:
            if self._history_opted_out(session_id):
                return
            history = state.chat.get_history()
            payload = {
                "version": CHAT_HISTORY_VERSION,
                "turns": self._serialize_history(history),
            }
            await self._get_storage().upload_json(
                CHAT_HISTORY_BUCKET, _chat_history_path(session_id), payload
            )
        except Exception as exc:
            logger.warning(
                "could not persist chat history for session %s: %s", session_id, exc
            )

    async def get_transcript(self, session_id: str) -> dict[str, Any]:
        """Reconstruct the UI transcript for a session's persisted chat.

        Reads the same persisted model history that restore uses — honoring
        opt-out and returning empty when the transcript is absent or unreadable —
        and maps it to the display messages the client repaints on load. Also
        returns the ``chat_id`` to resume with when the conversation is already
        live in memory; otherwise ``None``, and the next send restores it and
        mints a fresh id.
        """
        restored = await self._load_history(session_id)
        # WS-only summaries (re-extraction / reference-fill recaps) live outside
        # the model history; load them so reconstruction can splice each one back
        # in at the position of the tool call that produced it.
        summaries: dict[str, str] = {}
        try:
            from app.services.chat.chat_summary_store import load_summaries

            summaries = await load_summaries(session_id)
        except Exception:
            summaries = {}
        messages = self._reconstruct_transcript(restored, summaries)
        existing = chat_session_store.get_by_workspace_session(session_id)
        return {
            "chat_id": existing.chat_id if existing else None,
            "messages": messages,
        }

    @staticmethod
    def _summary_id_from_function_response(part: Any) -> Optional[str]:
        """Return the operation id embedded in a ``function_response`` part, if any.

        Tool results are stored as ``response={"result": <tool_result>}`` (see
        ``_function_response_part``). Asynchronous starts carry the id under
        ``operation_id`` (re-extraction) or ``fill_id`` (reference fill); either
        is the key a persisted summary is stored under. Returns ``None`` for any
        other tool result, which simply means "no summary to anchor here".
        """
        function_response = getattr(part, "function_response", None)
        if function_response is None:
            return None
        response = getattr(function_response, "response", None)
        if not isinstance(response, dict):
            return None
        result = response.get("result")
        if not isinstance(result, dict):
            return None
        op_id = result.get("operation_id") or result.get("fill_id")
        return str(op_id) if op_id else None

    @staticmethod
    def _reconstruct_transcript(
        history: list[Any], summaries: Optional[dict[str, str]] = None
    ) -> list[dict[str, Any]]:
        """Map persisted model-history turns to display messages.

        The persisted history is model context, not a display list, so it is
        translated the same way the live UI groups a turn: user and model text
        parts become chat bubbles, and a model ``function_call`` becomes a compact
        ``tool_log`` line. ``function_response`` parts are the raw tool output fed
        back to the model and are never surfaced as bubbles -- but when one starts
        an asynchronous operation whose recap was persisted out of band, that
        recap is spliced in right here, so a re-extraction / reference-fill
        summary lands in the same chronological spot the user saw it live. Fresh
        message ids are minted; they are display-only and need not match the
        ephemeral live-stream ids.
        """
        summaries = summaries or {}
        messages: list[dict[str, Any]] = []
        # Summaries whose tool call we have passed but whose model acknowledgement
        # ("Re-extraction started…") we have not yet emitted. Deferring injection
        # until just after that ack reproduces the live order the user saw:
        # tool_log -> started -> (async, later) summary. Each is a (id, text) pair.
        pending_summaries: list[str] = []

        def _emit_summary(content: str) -> None:
            messages.append(
                {
                    "id": str(uuid.uuid4()),
                    "role": "assistant",
                    "kind": "text",
                    "content": content,
                }
            )

        for content in history or []:
            role = getattr(content, "role", None)
            for part in getattr(content, "parts", None) or []:
                text = getattr(part, "text", None)
                function_call = getattr(part, "function_call", None)
                if text and role in ("model", "user"):
                    messages.append(
                        {
                            "id": str(uuid.uuid4()),
                            "role": "assistant" if role == "model" else "user",
                            "kind": "text",
                            "content": text,
                        }
                    )
                    # The model's post-tool acknowledgement is the anchor point:
                    # flush any summaries whose tool call preceded this reply.
                    if role == "model" and pending_summaries:
                        for summary in pending_summaries:
                            _emit_summary(summary)
                        pending_summaries = []
                elif function_call is not None and role == "model":
                    name = getattr(function_call, "name", None) or "tool"
                    messages.append(
                        {
                            "id": str(uuid.uuid4()),
                            "role": "tool",
                            "kind": "tool_log",
                            "tool_name": name,
                            "tool_status": "done",
                            "content": f"...{tool_running_label(name).lower()}",
                        }
                    )
                else:
                    op_id = ChatAgentService._summary_id_from_function_response(part)
                    summary = summaries.get(op_id) if op_id else None
                    if summary:
                        pending_summaries.append(summary)
        # A summary whose tool call had no following model text still belongs in
        # the transcript; emit any leftovers at the end rather than dropping them.
        for summary in pending_summaries:
            _emit_summary(summary)
        return messages

    async def _emit(
        self,
        state: ChatSessionState,
        outbound_messages: list[dict[str, Any]],
        message: dict[str, Any],
    ) -> dict[str, Any]:
        """Buffer a chat message for the HTTP response and stream it live over WS.

        The HTTP response still returns the full ``outbound_messages`` list, so
        this broadcast is purely additive: it gives the client live feedback as
        the agent works, and if the socket is down nothing is lost because the
        HTTP response remains the source of truth. The frontend dedupes by
        message id, so a message delivered over both channels appears once.
        Broadcast failures are swallowed for the same reason.
        """
        outbound_messages.append(message)
        await self._broadcast_chat_event(state, "chat_message", message)
        return message

    @staticmethod
    async def _broadcast_chat_event(
        state: ChatSessionState,
        event_type: str,
        data: dict[str, Any],
    ) -> None:
        """Best-effort live delivery; the completed HTTP response is authoritative."""
        try:
            await websocket_manager.broadcast_to_session(
                state.workspace_session_id,
                {"type": event_type, "data": data},
            )
        except Exception as exc:
            logger.debug("Could not stream %s over WS: %s", event_type, exc)

    async def _send_chat_message(
        self,
        state: ChatSessionState,
        content: Any,
        outbound_messages: list[dict[str, Any]],
    ) -> Any:
        """Send one Gemini message and live-stream text chunks to the workspace.

        Tool-call chunks are accumulated for the existing manual tool loop. If a
        provider ever emits text before a function call, discard that provisional
        UI message so internal tool-planning text is not left in the transcript.
        The non-streaming fallback keeps tests and older SDK clients compatible.
        """
        LLMCallTracker.get_instance().set_stage("chat")
        state.record_llm_call()

        send_stream = getattr(state.chat, "send_message_stream", None)
        if not callable(send_stream):
            return await state.chat.send_message(content)

        stream = await send_stream(content)

        async def _close_stream() -> None:
            close = getattr(stream, "aclose", None)
            if callable(close):
                await close()

        message_id = str(uuid.uuid4())
        text_chunks: list[str] = []
        function_calls: list[Any] = []
        message_visible = False

        async for chunk in stream:
            if state.stop_requested:
                if message_visible:
                    await self._broadcast_chat_event(
                        state, "chat_message_discard", {"id": message_id}
                    )
                await _close_stream()
                return _StreamedChatResponse(stopped=True)

            chunk_calls = getattr(chunk, "function_calls", None) or []
            if chunk_calls:
                function_calls.extend(chunk_calls)
                if message_visible:
                    await self._broadcast_chat_event(
                        state, "chat_message_discard", {"id": message_id}
                    )
                    message_visible = False

            delta = getattr(chunk, "text", None) or ""
            if delta:
                text_chunks.append(delta)
                if not function_calls:
                    message_visible = True
                    await self._broadcast_chat_event(
                        state,
                        "chat_message_delta",
                        {"id": message_id, "delta": delta},
                    )

        if state.stop_requested:
            if message_visible:
                await self._broadcast_chat_event(
                    state, "chat_message_discard", {"id": message_id}
                )
            await _close_stream()
            return _StreamedChatResponse(stopped=True)

        text = "".join(text_chunks).strip()
        if function_calls:
            return _StreamedChatResponse(text=text, function_calls=function_calls)

        if text:
            await self._emit(
                state,
                outbound_messages,
                self._text_message(text, message_id=message_id),
            )
            return _StreamedChatResponse(text=text, message_emitted=True)

        return _StreamedChatResponse()

    async def _run_loop(
        self,
        state: ChatSessionState,
        user_text: str,
        outbound_messages: list[dict[str, Any]],
    ) -> dict[str, Any]:
        response = await self._send_user_message(state, user_text, outbound_messages)
        return await self._continue_after_tool(state, response, outbound_messages)

    async def _continue_after_tool(
        self,
        state: ChatSessionState,
        response: Any,
        outbound_messages: list[dict[str, Any]],
    ) -> dict[str, Any]:
        for _ in range(MAX_TOOL_ITERATIONS):
            # Bail at the step boundary if the user pressed Stop. This is a safe
            # point: any tool batch from a previous iteration already sent its
            # function responses, so the SDK chat is balanced. The turn is
            # discarded by the caller (no persist), so an unanswered function
            # call sitting in `response` here is dropped with it.
            if state.stop_requested or getattr(response, "stopped", False):
                return {"status": "stopped"}
            function_calls = getattr(response, "function_calls", None) or []
            if function_calls:
                # Execute every tool call the model issued this turn. The model often
                # batches several calls (e.g. one update_cell per row); running only the
                # first would silently drop the rest, and the model — having emitted them
                # all — would report success for cells that were never written.
                #
                # Expensive tools require a per-call confirmation, so if any call in the
                # batch is expensive we handle a single call this turn and let the model
                # re-issue the remainder next turn.
                has_expensive = any(
                    TOOL_BY_NAME.get(fc.name) is not None
                    and TOOL_BY_NAME[fc.name].cost_class == "expensive"
                    for fc in function_calls
                )
                batch = function_calls[:1] if has_expensive else function_calls

                response_parts: list[Any] = []
                for function_call in batch:
                    tool_name = function_call.name
                    args = dict(function_call.args or {})
                    tool = TOOL_BY_NAME.get(tool_name)
                    if not tool:
                        raise ValueError(f"Unknown tool requested by model: {tool_name}")

                    logger.info(
                        "Chat tool selected: %s (cost=%s, session=%s)",
                        tool_name,
                        tool.cost_class,
                        state.workspace_session_id,
                    )

                    if tool.cost_class == "expensive":
                        description = await self._executor.estimate_cost(
                            tool_name, state.workspace_session_id, args
                        )
                        state.set_pending_confirmation(
                            tool_name=tool_name,
                            args=args,
                            function_call_part=function_call,
                        )
                        return {
                            "status": "pending_confirmation",
                            "pending_action": {
                                "tool_name": tool_name,
                                "label": tool_running_label(tool_name),
                                "description": description,
                                "args": args,
                            },
                        }

                    await self._emit(state, outbound_messages,
                        self._tool_log(tool_name, "running", f"...{tool_running_label(tool_name).lower()}")
                    )
                    try:
                        tool_result = await self._executor.execute(
                            tool_name,
                            state.workspace_session_id,
                            state.session_mode,
                            args,
                        )
                    except Exception as exc:
                        tool_result = {
                            "error": str(exc),
                            "hint": self._tool_error_hint(tool_name),
                        }
                        await self._emit(state, outbound_messages,
                            self._tool_log(tool_name, "error", f"...{exc}")
                        )
                    else:
                        await self._emit(state, outbound_messages,
                            self._tool_log(
                                tool_name,
                                "done",
                                self._tool_done_message(tool_name, tool_result),
                                columns=self._affected_columns(tool_name, args),
                            )
                        )
                    response_parts.append(
                        self._function_response_part(tool_name, tool_result)
                    )

                response = await self._send_function_response_parts(
                    state, response_parts, outbound_messages
                )
                continue

            text = (getattr(response, "text", None) or "").strip()
            if text:
                # A Stop that arrived while this reply was being generated drops
                # the answer instead of emitting it.
                if state.stop_requested:
                    return {"status": "stopped"}
                if not getattr(response, "message_emitted", False):
                    await self._emit(
                        state, outbound_messages, self._text_message(text)
                    )
                return {"status": "complete"}

            break

        await self._emit(state, outbound_messages,
            self._text_message("I could not complete that request. Please try rephrasing.")
        )
        return {"status": "complete"}

    async def _send_user_message(
        self,
        state: ChatSessionState,
        user_text: str,
        outbound_messages: list[dict[str, Any]],
    ) -> Any:
        return await self._send_chat_message(state, user_text, outbound_messages)

    async def _send_function_response(
        self,
        state: ChatSessionState,
        pending: PendingToolCall,
        tool_result: dict[str, Any],
        outbound_messages: list[dict[str, Any]],
    ) -> Any:
        return await self._send_chat_message(
            state,
            self._function_response_part(pending.tool_name, tool_result),
            outbound_messages,
        )

    @staticmethod
    def _function_response_part(tool_name: str, tool_result: dict[str, Any]) -> Any:
        from google.genai import types

        return types.Part.from_function_response(
            name=tool_name,
            response={"result": tool_result},
        )

    async def _send_function_response_parts(
        self,
        state: ChatSessionState,
        parts: list[Any],
        outbound_messages: list[dict[str, Any]],
    ) -> Any:
        """Send one function response per tool call the model issued this turn.

        Gemini expects a response for every function call it emitted; sending all of
        them together lets a batch of tool calls (e.g. several update_cell) all run.
        """
        return await self._send_chat_message(state, parts, outbound_messages)

    def _expired_pending_response(self, chat_id: str, content: str) -> dict[str, Any]:
        """Response for confirm/cancel when the chat state is no longer in memory
        (idle TTL, LRU eviction, or a restart). ``pending_action`` is None so the
        client drops its confirmation card."""
        return {
            "chat_id": chat_id,
            "status": "complete",
            "messages": [self._text_message(content)],
            "pending_action": None,
        }

    def _text_message(
        self, content: str, *, message_id: Optional[str] = None
    ) -> dict[str, Any]:
        return {
            "id": message_id or str(uuid.uuid4()),
            "role": "assistant",
            "kind": "text",
            "content": content,
        }

    def _tool_log(
        self,
        tool_name: str,
        status: str,
        content: str,
        columns: Optional[list[str]] = None,
    ) -> dict[str, Any]:
        message: dict[str, Any] = {
            "id": str(uuid.uuid4()),
            "role": "tool",
            "kind": "tool_log",
            "tool_name": tool_name,
            "tool_status": status,
            "content": content,
        }
        if columns:
            message["columns"] = columns
        return message

    @staticmethod
    def _affected_columns(tool_name: str, args: dict[str, Any]) -> list[str]:
        """Schema column(s) a successful edit touches, so the UI can scope the
        follow-up re-extract to exactly those columns (mirrors a manual edit)."""
        if tool_name == "add_column":
            name = args.get("name")
            return [name] if name else []
        if tool_name == "edit_column":
            name = args.get("new_name") or args.get("old_name")
            return [name] if name else []
        if tool_name == "merge_columns":
            name = args.get("target_name") or args.get("column_a")
            return [name] if name else []
        return []

    @staticmethod
    def _tool_error_hint(tool_name: str) -> str:
        if tool_name == "edit_column":
            return (
                "Call get_schema for exact column names. "
                "For Observation Unit tab changes use edit_observation_unit instead."
            )
        if tool_name == "edit_observation_unit":
            return "Call get_observation_unit first, then retry with name and definition (10+ chars)."
        return "Call the appropriate read tool first, then retry."

    def _tool_done_message(self, tool_name: str, result: dict[str, Any]) -> str:
        if "message" in result:
            return f"...{result['message']}"
        if tool_name == "get_schema":
            names = result.get("column_names") or [
                col.get("name") for col in result.get("schema", []) if col.get("name")
            ]
            count = result.get("column_count")
            if count is None:
                count = len(names)
            preview = ", ".join(names[:8])
            suffix = f": {preview}" if preview else ""
            return f"...schema loaded ({count} columns{suffix})"
        if tool_name == "get_observation_unit" and result.get("observation_unit"):
            ou = result["observation_unit"]
            return f"...observation unit: {ou.get('name', 'unnamed')}"
        if tool_name == "edit_observation_unit" and result.get("observation_unit"):
            ou = result["observation_unit"]
            return f"...observation unit set to {ou.get('name', 'unnamed')}"
        if tool_name == "preview_data":
            total = result.get("total_count", 0)
            preview = len(result.get("rows", []))
            return f"...data preview loaded ({preview} of {total} rows)"
        if tool_name == "get_status":
            return f"...status: {result.get('status', 'unknown')}"
        return f"...{tool_name} completed"


chat_agent_service = ChatAgentService()
