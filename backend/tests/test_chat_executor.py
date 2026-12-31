"""Tests for chat tool executor read handlers."""

import pytest

from app.models.session import ColumnInfo, SessionMetadata, SessionStatus, SessionType, VisualizationSession
from app.services.chat.tool_executor import ToolExecutor


@pytest.fixture
def executor() -> ToolExecutor:
    return ToolExecutor()


@pytest.fixture
def sample_session(session_manager_fixture):
    session_manager = session_manager_fixture
    session = VisualizationSession(
        id="chat-test-session",
        type=SessionType.SCHEMATIQ,
        status=SessionStatus.COMPLETED,
        metadata=SessionMetadata(source="test"),
        columns=[
            ColumnInfo(name="Title", definition="Paper title"),
            ColumnInfo(name="Year", definition="Publication year"),
        ],
        schema_query="test query",
    )
    session_manager.create_session(session)
    return session


@pytest.mark.asyncio
async def test_get_schema(executor, sample_session):
    result = await executor.execute(
        "get_schema",
        sample_session.id,
        "schematiq",
        {},
    )
    assert result["query"] == "test query"
    assert len(result["schema"]) == 2


@pytest.mark.asyncio
async def test_get_validation_flags_missing_definitions(executor, sample_session):
    sample_session.columns.append(ColumnInfo(name="X", definition=""))
    from app.services import session_manager
    session_manager.update_session(sample_session)

    result = await executor.execute(
        "get_validation",
        sample_session.id,
        "schematiq",
        {},
    )
    assert result["is_valid"] is True
    assert "X" in result["missing_definitions"]


@pytest.mark.asyncio
async def test_unknown_tool_raises(executor, sample_session):
    with pytest.raises(ValueError, match="Unknown tool"):
        await executor.execute("not_a_tool", sample_session.id, "schematiq", {})


@pytest.fixture
def patched_reextraction(monkeypatch):
    """Stub the expensive re-extraction plumbing and capture the scoped columns."""
    from app.services.chat import tool_executor as te

    captured: dict[str, list] = {}

    async def fake_start(
        session_id,
        columns,
        renamed_from=None,
        paper_discovery=None,
        documents=None,
        rows=None,
        only_empty=False,
        only_empty_targets=None,
        retry_confirmed_empty=False,
        feedback=None,
        honor_user_llm_config=True,
    ):
        captured["columns"] = list(columns)
        return {"status": "started", "columns": list(columns)}

    async def noop(*args, **kwargs):
        return None

    async def fake_discover(*args, **kwargs):
        return {
            "total_rows": 0,
            "rows_with_papers": 0,
            "available_papers": ["doc1.txt"],
            "missing_papers": [],
            "paper_to_rows": {},
            "cloud_papers": {},
            "local_papers": ["doc1.txt"],
            "session_document_count": 1,
        }

    async def fake_precheck(*args, **kwargs):
        return {"can_proceed": True, "missing_documents": []}

    monkeypatch.setattr(te.reextraction_service, "discover_papers", fake_discover)
    monkeypatch.setattr(te.reextraction_service, "start_reextraction", fake_start)
    monkeypatch.setattr(te.reextraction_service, "capture_and_save_baseline", noop)
    monkeypatch.setattr(te.reextraction_service, "precheck_document_availability", fake_precheck)
    monkeypatch.setattr(te.concurrency_limiter, "acquire", noop)
    monkeypatch.setattr(te.concurrency_limiter, "release", noop)
    return te, captured


@pytest.mark.asyncio
async def test_reextract_scopes_to_explicit_columns(executor, sample_session, patched_reextraction):
    _, captured = patched_reextraction
    result = await executor.execute(
        "reextract", sample_session.id, "schematiq", {"columns": ["Title"]}
    )
    assert captured["columns"] == ["Title"]
    assert result["columns"] == ["Title"]


@pytest.mark.asyncio
async def test_reextract_rejects_unknown_columns(executor, sample_session, patched_reextraction):
    with pytest.raises(ValueError, match="exist in the schema"):
        await executor.execute(
            "reextract", sample_session.id, "schematiq", {"columns": ["Nope"]}
        )


@pytest.mark.asyncio
async def test_reextract_edited_only_does_not_widen_to_all(executor, sample_session, patched_reextraction):
    te, _ = patched_reextraction
    te.reextraction_service.detect_schema_changes = lambda session: {}
    with pytest.raises(ValueError, match="No edited or new columns"):
        await executor.execute(
            "reextract", sample_session.id, "schematiq", {"scope": "edited_only"}
        )


@pytest.mark.asyncio
async def test_reprocess_scopes_to_explicit_columns(executor, sample_session, patched_reextraction):
    _, captured = patched_reextraction
    result = await executor.execute(
        "reprocess", sample_session.id, "schematiq", {"columns": ["Title"]}
    )
    assert captured["columns"] == ["Title"]
    assert result["columns"] == ["Title"]


@pytest.mark.asyncio
async def test_reprocess_rejects_unknown_columns(executor, sample_session, patched_reextraction):
    with pytest.raises(ValueError, match="exist in the schema"):
        await executor.execute(
            "reprocess", sample_session.id, "schematiq", {"columns": ["Nope"]}
        )


@pytest.mark.asyncio
async def test_reprocess_rejects_excerpt_only_columns(
    executor, sample_session, patched_reextraction, session_manager_fixture,
):
    sample_session.columns.append(ColumnInfo(name="Title_excerpt", definition="Supporting text"))
    session_manager_fixture.update_session(sample_session)

    with pytest.raises(ValueError, match="No columns available for re-extraction"):
        await executor.execute(
            "reprocess",
            sample_session.id,
            "schematiq",
            {"columns": ["Title_excerpt"]},
        )


@pytest.mark.asyncio
async def test_reprocess_strips_excerpt_from_mixed_column_list(
    executor, sample_session, patched_reextraction, session_manager_fixture,
):
    sample_session.columns.append(ColumnInfo(name="Title_excerpt", definition="Supporting text"))
    session_manager_fixture.update_session(sample_session)
    _, captured = patched_reextraction

    result = await executor.execute(
        "reprocess",
        sample_session.id,
        "schematiq",
        {"columns": ["Title", "Title_excerpt"]},
    )

    assert captured["columns"] == ["Title"]
    assert result["columns"] == ["Title"]


@pytest.mark.asyncio
async def test_fill_tool_delegates_to_background_service(executor, sample_session, monkeypatch):
    """The chat tool starts the background fill service (returns immediately)
    rather than looping synchronously in the chat turn."""
    import app.services.chat.tool_executor as te

    captured: dict = {}

    async def fake_start(session_id, column, reference_id, rows=None, only_empty=False):
        captured.update(
            {
                "session_id": session_id,
                "column": column,
                "reference_id": reference_id,
                "only_empty": only_empty,
            }
        )
        return {"status": "started", "fill_id": "f1", "total": 3}

    monkeypatch.setattr(te.reference_fill_service, "start_fill", fake_start)
    result = await executor.execute(
        "fill_column_from_reference", sample_session.id, "schematiq",
        {"column": "Year", "reference_id": "r1"},
    )
    assert result["status"] == "started"
    assert captured == {
        "session_id": sample_session.id,
        "column": "Year",
        "reference_id": "r1",
        "only_empty": False,
    }


@pytest.mark.asyncio
async def test_estimate_cost_run_schematiq_reads_dataclass_and_data_dir(executor, tmp_path, monkeypatch):
    """estimate_cost reads CostEstimateResult attributes and loads docs from DEFAULT_DATA_DIR."""
    import json
    import app.services.chat.tool_executor as te

    sid = "est-session-1"
    work_dir = tmp_path / "work"
    data_dir = tmp_path / "data"
    (work_dir / sid).mkdir(parents=True)
    pending = data_dir / sid / "pending_documents"
    pending.mkdir(parents=True)
    (pending / "doc1.txt").write_text("Academic paper content " * 500, encoding="utf-8")
    (pending / "doc2.txt").write_text("Second paper content " * 500, encoding="utf-8")

    cfg = {
        "query": "Compare methods",
        "documents_batch_size": 1,
        "retriever": None,
        "initial_schema": None,
        "schema_creation_backend": {"provider": "gemini", "model": "gemini-3.8-flash"},
        "value_extraction_backend": {"provider": "gemini", "model": "gemini-3.5-flash-lite"},
    }
    (work_dir / sid / "config.json").write_text(json.dumps(cfg), encoding="utf-8")

    monkeypatch.setattr(te, "WORK_DIR", work_dir)
    monkeypatch.setattr(te, "DEFAULT_DATA_DIR", str(data_dir))

    desc = await executor.estimate_cost("run_schematiq", sid, {})
    assert desc.startswith("Estimated cost: $")
    assert "API calls." in desc
    # 2 short docs (~1500 tok each) pack into 1 smart batch -> 2 schema + 5 value = 7 calls.
    assert ", 7 API calls." in desc
    assert "$0.0000" not in desc

    # With batch_strategy="fixed" and documents_batch_size=1 -> 3 schema + 5 value = 8 calls.
    cfg["batch_strategy"] = "fixed"
    (work_dir / sid / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    desc_fixed = await executor.estimate_cost("run_schematiq", sid, {})
    assert ", 8 API calls." in desc_fixed


@pytest.mark.asyncio
async def test_estimate_cost_run_schematiq_falls_back_to_committed_docs_and_handles_corrupt_config(
    executor, tmp_path, monkeypatch
):
    import json
    import app.services.chat.tool_executor as te

    sid = "est-session-2"
    work_dir = tmp_path / "work"
    data_dir = tmp_path / "data"
    (work_dir / sid).mkdir(parents=True)
    committed = data_dir / sid / "documents"
    committed.mkdir(parents=True)
    (committed / "committed.txt").write_text("Committed paper text " * 400, encoding="utf-8")

    monkeypatch.setattr(te, "WORK_DIR", work_dir)
    monkeypatch.setattr(te, "DEFAULT_DATA_DIR", str(data_dir))

    # Missing config.json -> clear message.
    assert "not configured" in await executor.estimate_cost("run_schematiq", sid, {})

    # Valid config with documents only in committed documents/ dir.
    cfg = {
        "query": "Compare methods",
        "documents_batch_size": 1,
        "retriever": None,
        "schema_creation_backend": {"provider": "gemini", "model": "gemini-3.8-flash"},
        "value_extraction_backend": {"provider": "gemini", "model": "gemini-3.5-flash-lite"},
    }
    (work_dir / sid / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    desc = await executor.estimate_cost("run_schematiq", sid, {})
    assert desc.startswith("Estimated cost: $")
    assert ", 4 API calls." in desc  # 1 doc -> 2 schema + 2 value calls

    # Corrupt config.json -> graceful confirmation fallback instead of raising.
    (work_dir / sid / "config.json").write_text("{not valid json", encoding="utf-8")
    fallback = await executor.estimate_cost("run_schematiq", sid, {})
    assert "Confirm to proceed." in fallback
