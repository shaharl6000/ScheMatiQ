"""Tests for max_units_per_document plumbing in backend config and observation unit manager."""

import json
from unittest.mock import AsyncMock, MagicMock

import pytest

from app.models.schematiq import InitialObservationUnit, LLMConfig, ScheMatiQConfig
from app.models.session import ObservationUnitInfo, SessionMetadata, SessionStatus, VisualizationSession
from app.services.observation_unit_manager import ObservationUnitManager
from app.services.pipeline.config_handler import convert_config_to_schematiq_format


def test_prepare_schematiq_config_includes_max_units_per_document(tmp_path):
    cfg = ScheMatiQConfig(
        query="Extract all items",
        upload_pending=True,
        output_path="outputs/out.json",
        schema_creation_backend=LLMConfig(provider="gemini", model="gemini-3.8-flash"),
        value_extraction_backend=LLMConfig(provider="gemini", model="gemini-3.5-flash-lite"),
        initial_observation_unit=InitialObservationUnit(
            name="Item",
            definition="Each item in the document",
            max_units_per_document=40,
        ),
        max_units_per_document=40,
    )
    prepared = convert_config_to_schematiq_format(cfg, "sess-1", tmp_path, [str(tmp_path)])
    assert prepared["max_units_per_document"] == 40
    assert prepared["initial_observation_unit"]["max_units_per_document"] == 40


@pytest.mark.asyncio
async def test_update_observation_unit_definition_preserves_and_updates_max_units(tmp_path, monkeypatch):
    monkeypatch.setattr("app.services.observation_unit_manager.DEFAULT_SCHEMATIQ_WORK_DIR", str(tmp_path))

    session_id = "sess-max-units"
    work_dir = tmp_path / session_id
    work_dir.mkdir(parents=True)
    schema_file = work_dir / "discovered_schema.json"
    schema_file.write_text(json.dumps({"query": "Q", "schema": [], "observation_unit": {"name": "Old", "definition": "Old definition text"}}))

    session = VisualizationSession(
        id=session_id,
        type="schematiq",
        status=SessionStatus.COMPLETED,
        observation_unit=ObservationUnitInfo(
            name="Old",
            definition="Old definition text",
            max_units_per_document=30,
        ),
        metadata=SessionMetadata(
            source="schematiq",
            extracted_schema={
                "query": "Q",
                "schema": [],
                "observation_unit": {"name": "Old", "definition": "Old definition text", "max_units_per_document": 30},
            },
        ),
    )

    session_manager = MagicMock()
    session_manager.get_session.return_value = session
    ws_manager = MagicMock()
    ws_manager.broadcast_to_session = AsyncMock()

    mgr = ObservationUnitManager(ws_manager, session_manager)

    # Omitting max_units_per_document preserves the existing value (30).
    res1 = await mgr.update_observation_unit_definition(
        session_id=session_id,
        name="Renamed",
        definition="Updated definition text",
    )
    assert res1["observation_unit"]["max_units_per_document"] == 30
    assert json.loads(schema_file.read_text())["observation_unit"]["max_units_per_document"] == 30

    # Explicitly updating max_units_per_document writes the new value (50).
    res2 = await mgr.update_observation_unit_definition(
        session_id=session_id,
        name="Renamed",
        definition="Updated definition text",
        max_units_per_document=50,
    )
    assert res2["observation_unit"]["max_units_per_document"] == 50
    assert json.loads(schema_file.read_text())["observation_unit"]["max_units_per_document"] == 50
    assert session.metadata.extracted_schema["observation_unit"]["max_units_per_document"] == 50

    # Explicitly passing None clears it back to default.
    res3 = await mgr.update_observation_unit_definition(
        session_id=session_id,
        name="Renamed",
        definition="Updated definition text",
        max_units_per_document=None,
    )
    assert res3["observation_unit"]["max_units_per_document"] is None
    assert "max_units_per_document" not in json.loads(schema_file.read_text())["observation_unit"]
    assert "max_units_per_document" not in session.metadata.extracted_schema["observation_unit"]
