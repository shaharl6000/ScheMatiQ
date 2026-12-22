"""Session management service."""

import asyncio
from collections import OrderedDict
import logging
import threading
from typing import Any, Dict, Mapping, Optional, Set
from datetime import datetime

from app.core.config import SESSION_CACHE_MAX_SIZE
from app.models.session import VisualizationSession, SessionStatus, SchemaBaseline
from app.models.modification import CreationMetadata
from app.storage import get_storage, StorageInterface

logger = logging.getLogger(__name__)

ORPHANABLE_RUNNING_STATUSES = (
    SessionStatus.PROCESSING,
    SessionStatus.SCHEMA_READY,
)


class SessionManager:
    """Manages visualization sessions using storage abstraction."""

    def __init__(
        self,
        storage: Optional[StorageInterface] = None,
        *,
        max_cached_sessions: Optional[int] = None,
    ):
        """Initialize session manager.

        Args:
            storage: Storage backend instance. If None, uses default from factory.
            max_cached_sessions: Upper bound on sessions kept in memory (LRU).
                Evicted sessions are transparently re-hydrated from storage on
                next access. Defaults to ``SESSION_CACHE_MAX_SIZE``.
        """
        self._storage = storage or get_storage()
        self._max_cached_sessions = max(
            1,
            SESSION_CACHE_MAX_SIZE if max_cached_sessions is None else max_cached_sessions,
        )
        # Bounded LRU cache of sessions loaded so far, not a complete mirror of
        # storage. Sessions are fetched on first access; see get_session.
        self._sessions: "OrderedDict[str, VisualizationSession]" = OrderedDict()
        self._lock = threading.Lock()
        # Server event loop (set by the app lifespan) and the background session
        # saves still in flight on it; see _save_session.
        self._server_loop: Optional[asyncio.AbstractEventLoop] = None
        self._pending_saves: Set["asyncio.Task[Any]"] = set()

    def _evict_cache_locked(self) -> None:
        """Evict oldest inactive sessions until cache size is within budget."""
        if len(self._sessions) <= self._max_cached_sessions:
            return
        active_check = None
        try:
            from app.services import concurrency_limiter

            active_check = concurrency_limiter.is_session_active
        except Exception:
            pass

        for sid in list(self._sessions.keys()):
            if len(self._sessions) <= self._max_cached_sessions:
                break
            if active_check is not None and active_check(sid):
                continue
            self._sessions.pop(sid, None)

    def bind_server_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        """Let saves made on *loop* run in the background (see _save_session)."""
        self._server_loop = loop

    async def flush_pending_saves(self, timeout: float = 10.0) -> None:
        """Wait for background session saves, e.g. before the server shuts down."""
        pending = list(self._pending_saves)
        if pending:
            await asyncio.wait(pending, timeout=timeout)

    def _on_background_save_done(self, task: "asyncio.Task[Any]") -> None:
        self._pending_saves.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.error("Background session save failed: %s", exc)

    def _build_session(self, session_data: dict) -> Optional[VisualizationSession]:
        """Turn a stored session dict into a migrated model, or None if unusable."""
        # Migrate old "qbsd" type to "schematiq" before validation
        if session_data.get("type") == "qbsd":
            session_data["type"] = "schematiq"
        session = VisualizationSession(**session_data)
        # Migrate session to include new fields if missing
        return self.migrate_session(session)

    def _load_session(
        self, session_id: str, *, reconcile: bool = True
    ) -> Optional[VisualizationSession]:
        """Fetch one session from storage and cache it. None if absent or invalid."""
        try:
            session_data = self._storage.get_session_sync(session_id)
        except Exception as e:
            logger.error(f"Error reading session {session_id} from storage: {e}")
            return None
        if not session_data:
            return None
        try:
            session = self._build_session(session_data)
        except Exception as e:
            logger.error(f"Error loading session {session_id}: {e}")
            return None
        if session is None:
            return None
        with self._lock:
            # Another thread may have cached it first; that copy is equivalent.
            cached = self._sessions.setdefault(session.id, session)
            self._sessions.move_to_end(session.id)
            self._evict_cache_locked()
        if reconcile:
            self.reconcile_orphaned_session(cached)
        return cached

    def reconcile_orphaned_session(
        self,
        session: VisualizationSession,
        running_sessions: Optional[Mapping[str, Any]] = None,
        state_lock: Optional[threading.Lock] = None,
    ) -> bool:
        """Mark a PROCESSING or SCHEMA_READY session as STOPPED if no task or slot owns it."""
        if session.status not in ORPHANABLE_RUNNING_STATUSES:
            return False

        from app.services import concurrency_limiter

        if running_sessions is None:
            try:
                from app.services.orchestration import schematiq_runner

                running_sessions = schematiq_runner.running_sessions
                if state_lock is None:
                    state_lock = schematiq_runner._state_lock
            except Exception:
                running_sessions = {}

        if state_lock is not None:
            with state_lock:
                has_active_task = session.id in running_sessions
        else:
            has_active_task = session.id in running_sessions

        has_active_slot = concurrency_limiter.is_session_active(session.id)
        if not has_active_task and not has_active_slot:
            logger.info(
                "Reconciling orphaned %s session %s to STOPPED",
                session.status.value,
                session.id,
            )
            session.status = SessionStatus.STOPPED
            self.update_session(session)
            return True
        return False

    def _save_session(self, session: VisualizationSession):
        """Save session to storage.

        On the server event loop with a network backend, the save runs in the
        background: waiting on it here would block the loop (every request and
        WebSocket) for a full upload, and update_session runs many times per
        extraction. The data is snapshotted now, and the backend keeps saves of
        one session in call order, so the newest snapshot always wins. Anywhere
        else (worker threads, scripts, tests) the save stays synchronous.
        """
        data = session.model_dump()
        if self._server_loop is not None and getattr(
            self._storage, "saves_over_network", False
        ):
            try:
                running = asyncio.get_running_loop()
            except RuntimeError:
                running = None
            if running is self._server_loop:
                task = running.create_task(self._storage.save_session(session.id, data))
                self._pending_saves.add(task)
                task.add_done_callback(self._on_background_save_done)
                return
        self._storage.save_session_sync(session.id, data)

    def create_session(self, session: VisualizationSession) -> str:
        """Create a new session."""
        with self._lock:
            self._sessions[session.id] = session
            self._sessions.move_to_end(session.id)
            self._evict_cache_locked()
        self._save_session(session)
        return session.id

    def get_session(self, session_id: str) -> Optional[VisualizationSession]:
        """Get session by ID, fetching it from storage on a cache miss."""
        with self._lock:
            cached = self._sessions.get(session_id)
            if cached is not None:
                self._sessions.move_to_end(session_id)
                return cached
        return self._load_session(session_id)

    def update_session(self, session: VisualizationSession):
        """Update existing session."""
        session.metadata.last_modified = datetime.now()
        with self._lock:
            self._sessions[session.id] = session
            self._sessions.move_to_end(session.id)
            self._evict_cache_locked()
        self._save_session(session)

    def delete_session(self, session_id: str) -> bool:
        """Delete session and all associated data."""
        # Resolve through get_session: an untouched session is absent from the
        # cache but present in storage, and must still be deletable.
        if self.get_session(session_id) is None:
            return False
        with self._lock:
            self._sessions.pop(session_id, None)
        from app.services.llm_api_keys import forget_api_keys
        forget_api_keys(session_id)

        # Remove from storage (this also cleans up associated data)
        import asyncio
        from app.core.background_tasks import spawn_background
        try:
            loop = asyncio.get_event_loop()
            if loop.is_running():
                # We're in an async context, schedule the deletion
                spawn_background(self._storage.delete_session(session_id), name=f"delete-session-{session_id}")
                return True
            else:
                return loop.run_until_complete(self._storage.delete_session(session_id))
        except RuntimeError:
            loop = asyncio.new_event_loop()
            try:
                return loop.run_until_complete(self._storage.delete_session(session_id))
            finally:
                loop.close()

    def capture_schema_baseline(self, session_id: str) -> bool:
        """
        Capture the current schema state as a baseline for change detection.
        Call this after schema discovery completes or after loading a dataset.

        Returns:
            True if baseline was captured successfully, False otherwise.
        """
        session = self.get_session(session_id)
        if not session:
            return False

        session.schema_baseline = SchemaBaseline.from_columns(session.columns)

        self.update_session(session)
        logger.debug(
            f"Captured schema baseline for session {session_id} with {len(session.schema_baseline.columns)} columns"
        )
        return True

    def migrate_session(self, session: VisualizationSession) -> VisualizationSession:
        """
        Migrate a loaded session to include new fields if missing.
        Call this when loading sessions from storage to ensure compatibility.

        Args:
            session: The session to migrate

        Returns:
            The migrated session with all new fields initialized.
        """
        modified = False

        # Initialize modification_history if missing
        if not hasattr(session, 'modification_history') or session.modification_history is None:
            session.modification_history = []
            modified = True

        # Create creation_metadata from available data if missing
        if not hasattr(session, 'creation_metadata') or session.creation_metadata is None:
            # Try to infer creation metadata from existing session data
            llm_model = ""
            llm_provider = ""

            # Try to get LLM info from extracted_schema
            if session.metadata and hasattr(session.metadata, 'extracted_schema') and session.metadata.extracted_schema:
                llm_config = session.metadata.extracted_schema.get('llm_configuration', {})
                schema_backend = llm_config.get('schema_creation_backend', {})
                llm_model = schema_backend.get('model', '')
                llm_provider = schema_backend.get('provider', '')

            # Calculate iterations count from schema_evolution if available
            iterations_count = 0
            if session.statistics and session.statistics.schema_evolution:
                iterations_count = len(session.statistics.schema_evolution.snapshots)

            session.creation_metadata = CreationMetadata(
                created_at=session.metadata.created if session.metadata else datetime.now(),
                creation_query=session.schema_query or "",
                llm_model=llm_model,
                llm_provider=llm_provider,
                iterations_count=iterations_count,
                final_schema_size=len([c for c in session.columns if not c.name.lower().endswith('_excerpt')]),
                convergence_achieved=(session.status == SessionStatus.COMPLETED)
            )
            modified = True

        # Initialize write_artifacts if missing
        if not hasattr(session, 'write_artifacts') or session.write_artifacts is None:
            from app.core.config import DEVELOPER_MODE
            session.write_artifacts = DEVELOPER_MODE
            modified = True

        if modified:
            logger.debug(f"Migrated session {session.id} with new fields")

        return session
