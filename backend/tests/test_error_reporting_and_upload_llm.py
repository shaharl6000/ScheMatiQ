"""Tests for LLM error sanitization/key redaction and upload document LLM resolution."""

import asyncio
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from app.models.session import SessionMetadata, SessionStatus, SessionType, VisualizationSession
from app.services.pipeline.error_reporting import describe_llm_error, redact_secrets
from app.services.upload_document_processor import UploadDocumentProcessor


class _FakeOpenAIAuthError(Exception):
    """Mimics openai.AuthenticationError (module='openai', status_code=401, code='invalid_api_key')."""

    __module__ = "openai"

    def __init__(self, message: str):
        super().__init__(message)
        self.status_code = 401
        self.code = "invalid_api_key"


def test_redact_secrets_scrubs_raw_and_masked_keys():
    raw = (
        "Incorrect API key provided: AIzaSyAH***************************lvjo. "
        "Fallback sk-proj-abc1234567890xyz and https://example.com?key=AIzaSyRealKey123456 "
        "Authorization: Bearer tok_secret_1234567890"
    )
    scrubbed = redact_secrets(raw)
    assert "AIzaSyAH" not in scrubbed
    assert "lvjo" not in scrubbed
    assert "sk-proj-abc1234567890xyz" not in scrubbed
    assert "AIzaSyRealKey123456" not in scrubbed
    assert "tok_secret_1234567890" not in scrubbed
    assert "[REDACTED_API_KEY]" in scrubbed


def test_describe_llm_error_handles_openai_401_without_leaking_key():
    exc = _FakeOpenAIAuthError(
        "Error code: 401 - {'error': {'message': 'Incorrect API key provided: "
        "AIzaSyAH***************************lvjo. You can find your API key at "
        "https://platform.openai.com/account/api-keys.', 'code': 'invalid_api_key'}}"
    )
    user_msg, log_detail = describe_llm_error(exc)

    assert "authentication error" in user_msg.lower()
    assert "AIzaSyAH" not in user_msg
    assert "lvjo" not in user_msg
    assert "platform.openai.com" not in user_msg
    assert "AIzaSyAH" not in log_detail
    assert "lvjo" not in log_detail
    assert "[REDACTED_API_KEY]" in log_detail


def test_describe_llm_error_redacts_keys_in_non_provider_exceptions():
    exc = RuntimeError("Upstream failed with key=AIzaSySecretKey987654321")
    user_msg, log_detail = describe_llm_error(exc)

    assert "AIzaSySecretKey987654321" not in user_msg
    assert "AIzaSySecretKey987654321" not in log_detail
    assert "key=[REDACTED]" in user_msg


def test_upload_processor_sanitizes_provider_error_before_persisting_and_broadcasting(
    tmp_path: Path, monkeypatch, caplog
):
    session_id = "sess-err-1"
    pending_dir = tmp_path / session_id / "pending_documents"
    pending_dir.mkdir(parents=True)
    (pending_dir / "doc1.txt").write_text("hello world", encoding="utf-8")

    session = VisualizationSession(
        id=session_id,
        type=SessionType.UPLOAD,
        status=SessionStatus.PROCESSING_DOCUMENTS,
        metadata=SessionMetadata(source="upload", uploaded_documents=["doc1.txt"]),
    )

    session_manager = MagicMock()
    session_manager.get_session.return_value = session
    ws_manager = MagicMock()
    ws_manager.broadcast_progress = AsyncMock()
    ws_manager.broadcast_to_session = AsyncMock()
    ws_manager.broadcast_error = AsyncMock()

    processor = UploadDocumentProcessor(ws_manager, session_manager)

    monkeypatch.setattr("app.services.upload_document_processor.DEFAULT_DATA_DIR", str(tmp_path))
    monkeypatch.setattr("app.services.upload_document_processor.DISABLE_RETRIEVER", True)

    auth_err = _FakeOpenAIAuthError(
        "Error code: 401 - {'error': {'message': 'Incorrect API key provided: "
        "AIzaSyAH***************************lvjo.', 'code': 'invalid_api_key'}}"
    )

    with (
        patch.object(processor, "_build_schema_from_session", return_value={"query": "q", "schema": []}),
        patch.object(processor, "_enhance_schema_for_extraction", return_value={"query": "q", "schema": []}),
        patch.object(processor, "_get_llm_for_session", return_value=MagicMock()),
        patch("app.services.upload_document_processor.build_table_jsonl", side_effect=auth_err),
        patch("app.services.upload_document_processor.concurrency_limiter.release", new=AsyncMock()),
    ):
        with pytest.raises(_FakeOpenAIAuthError):
            asyncio.run(processor.process_documents(session_id, honor_user_llm_config=False))

    assert session.status == SessionStatus.ERROR
    assert session.error_message is not None
    assert "authentication error" in session.error_message.lower()
    assert "AIzaSyAH" not in session.error_message
    assert "lvjo" not in session.error_message

    ws_manager.broadcast_error.assert_awaited_once()
    broadcast_msg = ws_manager.broadcast_error.await_args.args[1]
    assert "AIzaSyAH" not in broadcast_msg
    assert "lvjo" not in broadcast_msg

    # Server logs (including the extraction traceback) must also scrub the key
    assert "AIzaSyAH" not in caplog.text
    assert "lvjo" not in caplog.text
    assert "[REDACTED_API_KEY]" in caplog.text


def test_upload_processor_forwards_honor_user_llm_config_flag():
    processor = UploadDocumentProcessor(MagicMock(), MagicMock())
    with patch("app.services.upload_document_processor.resolve_llm_for_session") as mock_resolve:
        processor._get_llm_for_session("sess-1", {"schema": []}, honor_user_llm_config=False)

    mock_resolve.assert_called_once_with(
        "sess-1",
        session_manager=processor.session_manager,
        honor_user_llm_config=False,
        extracted_schema={"schema": []},
    )
