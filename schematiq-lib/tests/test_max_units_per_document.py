"""Tests for configurable max observation units per document and prompt count-guidance toggle."""

import json

import pytest

from schematiq.core.schema import Column, ObservationUnit, Schema
from schematiq.value_extraction.config.constants import DEFAULT_MAX_UNITS_PER_DOCUMENT
from schematiq.value_extraction.config.prompts import (
    SYSTEM_PROMPT_UNIT_IDENTIFICATION,
    build_unit_identification_system_prompt,
)
from schematiq.value_extraction.core import paper_processor as pp_mod
from schematiq.value_extraction.core.paper_processor import (
    PaperProcessor,
    _max_units_from_env,
)


class _StubLLM:
    _provider = "openai"
    context_window_size = 32768

    def __init__(self, unit_count: int = 25):
        self.unit_count = unit_count
        self.seen_messages = []

    def max_tokens_for_task(self, _task: str) -> int:
        return 4096

    def generate(self, messages, **_kwargs) -> str:
        self.seen_messages.append(messages)
        units = [
            {"unit_name": f"Unit {i}", "confidence": "high"}
            for i in range(1, self.unit_count + 1)
        ]
        return json.dumps({
            "observation_units": units,
            "total_units_found": len(units),
            "notes": "",
        })


@pytest.mark.parametrize("max_units", [None, 5, DEFAULT_MAX_UNITS_PER_DOCUMENT])
def test_prompt_keeps_count_guidance_at_or_below_default(max_units):
    prompt = build_unit_identification_system_prompt(max_units=max_units)
    assert prompt == SYSTEM_PROMPT_UNIT_IDENTIFICATION
    assert "Most documents contain **1-5** primary observation units." in prompt
    assert "If you identify more than 8, you are very likely **splitting too finely**." in prompt


@pytest.mark.parametrize("max_units", [DEFAULT_MAX_UNITS_PER_DOCUMENT + 1, 50, 100])
def test_prompt_omits_count_guidance_above_default(max_units):
    prompt = build_unit_identification_system_prompt(max_units=max_units)
    assert "Most documents contain **1-5** primary observation units." not in prompt
    assert "If you identify more than 8, you are very likely **splitting too finely**." not in prompt
    # Consolidation guidance and template placeholders stay intact.
    assert "CONSOLIDATE rather than split" in prompt
    assert "{unit_name}" in prompt
    assert "{query}" in prompt


def test_observation_unit_serialization_round_trip():
    default_unit = ObservationUnit(name="Case", definition="A court case")
    assert "max_units_per_document" not in default_unit.to_dict()
    assert ObservationUnit.from_dict(default_unit.to_dict()).max_units_per_document is None

    custom_unit = ObservationUnit(
        name="Case",
        definition="A court case",
        max_units_per_document=40,
    )
    serialized = custom_unit.to_dict()
    assert serialized["max_units_per_document"] == 40
    assert ObservationUnit.from_dict(serialized).max_units_per_document == 40


def test_env_max_units_parsing(monkeypatch):
    monkeypatch.delenv("SCHEMATIQ_MAX_UNITS_PER_DOC", raising=False)
    assert _max_units_from_env() is None

    monkeypatch.setenv("SCHEMATIQ_MAX_UNITS_PER_DOC", " 35 ")
    assert _max_units_from_env() == 35

    for bad in ("0", "-3", "abc", "12.5"):
        monkeypatch.setenv("SCHEMATIQ_MAX_UNITS_PER_DOC", bad)
        assert _max_units_from_env() is None


@pytest.mark.parametrize("bad", [0, -1, True])
def test_invalid_max_units_rejected_in_init(bad):
    with pytest.raises(ValueError, match="max_units_per_document"):
        PaperProcessor(_StubLLM(), max_units_per_document=bad)


def test_resolve_max_units_priority(monkeypatch):
    monkeypatch.delenv("SCHEMATIQ_MAX_UNITS_PER_DOC", raising=False)
    plain_unit = ObservationUnit(name="Item", definition="An item")
    schema_unit = ObservationUnit(name="Item", definition="An item", max_units_per_document=25)

    # Default
    proc = PaperProcessor(_StubLLM())
    assert proc._resolve_max_units(plain_unit) == DEFAULT_MAX_UNITS_PER_DOCUMENT

    # Env overrides default
    monkeypatch.setenv("SCHEMATIQ_MAX_UNITS_PER_DOC", "20")
    assert proc._resolve_max_units(plain_unit) == 20

    # Schema observation_unit overrides env
    assert proc._resolve_max_units(schema_unit) == 25

    # Explicit PaperProcessor arg overrides schema and env
    proc_override = PaperProcessor(_StubLLM(), max_units_per_document=40)
    assert proc_override._resolve_max_units(schema_unit) == 40


def test_identify_observation_units_default_caps_at_15_and_keeps_guidance(monkeypatch):
    monkeypatch.delenv("SCHEMATIQ_MAX_UNITS_PER_DOC", raising=False)
    monkeypatch.setattr(PaperProcessor, "_deduplicate_units", lambda self, units: units)

    warnings_seen = []
    llm = _StubLLM(unit_count=25)
    proc = PaperProcessor(
        llm,
        on_warning=lambda title, kind, msg: warnings_seen.append((title, kind, msg)),
    )
    unit = ObservationUnit(name="Item", definition="An item in the doc")
    schema = Schema(query="List items", columns=[Column(name="col1")], observation_unit=unit)

    res = proc.identify_observation_units("doc1", "Some text", unit, schema)
    assert len(res.units) == DEFAULT_MAX_UNITS_PER_DOCUMENT
    assert any(kind == "unit_cap_reached" for _, kind, _ in warnings_seen)

    system_msg = llm.seen_messages[0][0]["content"]
    assert "Most documents contain **1-5** primary observation units." in system_msg


def test_identify_observation_units_raised_cap_keeps_all_and_omits_guidance(monkeypatch):
    monkeypatch.delenv("SCHEMATIQ_MAX_UNITS_PER_DOC", raising=False)
    monkeypatch.setattr(PaperProcessor, "_deduplicate_units", lambda self, units: units)

    warnings_seen = []
    llm = _StubLLM(unit_count=25)
    proc = PaperProcessor(
        llm,
        on_warning=lambda title, kind, msg: warnings_seen.append((title, kind, msg)),
    )
    unit = ObservationUnit(
        name="Item",
        definition="An item in the doc",
        max_units_per_document=30,
    )
    schema = Schema(query="List items", columns=[Column(name="col1")], observation_unit=unit)

    res = proc.identify_observation_units("doc1", "Some text", unit, schema)
    assert len(res.units) == 25
    assert not any(kind == "unit_cap_reached" for _, kind, _ in warnings_seen)

    system_msg = llm.seen_messages[0][0]["content"]
    assert "Most documents contain **1-5** primary observation units." not in system_msg
    assert "If you identify more than 8" not in system_msg
