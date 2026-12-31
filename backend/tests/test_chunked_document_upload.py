"""Tests for multi-chunk uploads via POST /load/add-documents/{session_id}."""

import io
from pathlib import Path

import pytest
from fastapi import HTTPException
from starlette.datastructures import UploadFile

from app.api.routes import load as load_routes
from app.models.session import SessionMetadata, SessionStatus, SessionType, VisualizationSession
from app.services.file_parser import FileParser


def _make_upload(name: str, body: bytes = b"sample document content") -> UploadFile:
    return UploadFile(filename=name, file=io.BytesIO(body), size=len(body))


@pytest.fixture
def patched_upload_env(tmp_path, monkeypatch):
    class _TmpParser(FileParser):
        def __init__(self):
            super().__init__(str(tmp_path))

    sessions: dict[str, VisualizationSession] = {}

    monkeypatch.setattr(load_routes, "FileParser", _TmpParser)
    monkeypatch.setattr(load_routes.session_manager, "get_session", lambda sid: sessions.get(sid))
    monkeypatch.setattr(
        load_routes.session_manager,
        "update_session",
        lambda sess: sessions.__setitem__(sess.id, sess),
    )
    return sessions, tmp_path


@pytest.mark.asyncio
async def test_chunked_upload_on_schematiq_session_and_limit_enforcement(patched_upload_env, monkeypatch):
    import app.core.config as cfg

    sessions, _ = patched_upload_env
    monkeypatch.setattr(cfg, "MAX_DOCUMENTS", 3)
    monkeypatch.setattr(cfg, "DEVELOPER_MODE", False)

    sess = VisualizationSession(
        id="sched-chunk-1",
        type=SessionType.SCHEMATIQ,
        status=SessionStatus.CREATED,
        metadata=SessionMetadata(source="test"),
    )
    sessions[sess.id] = sess

    # Chunk 1: 2 files accepted -> 1 slot remaining, status transitions to DOCUMENTS_UPLOADED.
    res1 = await load_routes.add_documents(
        sess.id, files=[_make_upload("a.txt"), _make_upload("b.txt")]
    )
    assert res1["uploaded_files"] == ["a.txt", "b.txt"]
    assert res1["remaining_slots"] == 1
    assert sess.status == SessionStatus.DOCUMENTS_UPLOADED

    # Chunk 2: 2 more files sent -> trimmed to remaining 1 slot, limit_applied=True, remaining_slots=0.
    res2 = await load_routes.add_documents(
        sess.id, files=[_make_upload("c.txt"), _make_upload("d.txt")]
    )
    assert len(res2["uploaded_files"]) == 1
    assert res2["limit_applied"] is True
    assert res2["remaining_slots"] == 0
    assert len(sess.metadata.uploaded_documents) == 3

    # Chunk 3: session already at MAX_DOCUMENTS -> rejected with 400 (cannot bypass cap).
    with pytest.raises(HTTPException) as exc_info:
        await load_routes.add_documents(sess.id, files=[_make_upload("e.txt")])
    assert exc_info.value.status_code == 400


@pytest.mark.asyncio
async def test_chunked_upload_refuses_duplicate_stem_across_chunks(patched_upload_env):
    sessions, _ = patched_upload_env
    sess = VisualizationSession(
        id="sched-dup-1",
        type=SessionType.SCHEMATIQ,
        status=SessionStatus.CREATED,
        metadata=SessionMetadata(source="test"),
    )
    sessions[sess.id] = sess

    res1 = await load_routes.add_documents(sess.id, files=[_make_upload("paper.txt")])
    assert res1["uploaded_files"] == ["paper.txt"]

    # Second chunk uploads another file with the same stem ("paper.md").
    with pytest.raises(HTTPException) as exc_info:
        await load_routes.add_documents(sess.id, files=[_make_upload("paper.md")])
    assert exc_info.value.status_code == 400
    assert exc_info.value.detail["failed_files"][0]["filename"] == "paper.md"


@pytest.mark.asyncio
async def test_complementary_chunked_upload_on_completed_session_stays_unlimited(
    patched_upload_env, monkeypatch
):
    import app.core.config as cfg

    sessions, _ = patched_upload_env
    monkeypatch.setattr(cfg, "MAX_DOCUMENTS", 2)
    monkeypatch.setattr(cfg, "DEVELOPER_MODE", False)

    sess = VisualizationSession(
        id="sched-completed-1",
        type=SessionType.SCHEMATIQ,
        status=SessionStatus.COMPLETED,
        metadata=SessionMetadata(
            source="test",
            schema_discovery_completed=True,
            uploaded_documents=["orig1.txt", "orig2.txt"],
        ),
    )
    sessions[sess.id] = sess

    # Chunk 1 on COMPLETED session -> unlimited, sets status to DOCUMENTS_UPLOADED.
    res1 = await load_routes.add_documents(sess.id, files=[_make_upload("extra1.txt")])
    assert res1["uploaded_files"] == ["extra1.txt"]
    assert res1["remaining_slots"] is None
    assert sess.status == SessionStatus.DOCUMENTS_UPLOADED

    # Chunk 2 after status transitioned to DOCUMENTS_UPLOADED -> still unlimited because
    # schema_discovery_completed=True marks this as a complementary upload.
    res2 = await load_routes.add_documents(sess.id, files=[_make_upload("extra2.txt")])
    assert res2["uploaded_files"] == ["extra2.txt"]
    assert res2["remaining_slots"] is None
