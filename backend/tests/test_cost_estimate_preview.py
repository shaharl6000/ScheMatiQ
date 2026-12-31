"""Tests for POST /schematiq/estimate-cost-preview PDF sizing and figure cost modeling."""

import asyncio

from app.api.routes.schematiq import estimate_schematiq_cost_preview
from app.models.schematiq import (
    CostEstimateRequest,
    LLMConfig,
    RetrieverConfig,
    ScheMatiQConfig,
    UploadedFileInfo,
)
from schematiq.core.model_specs import ModelNames


def _make_config(**overrides) -> ScheMatiQConfig:
    base = dict(
        query="Under what conditions does RLM outperform other approaches to long inputs?",
        documents_batch_size=1,
        schema_creation_backend=LLMConfig(
            provider="gemini", model=ModelNames.GEMINI_38_FLASH
        ),
        value_extraction_backend=LLMConfig(
            provider="gemini", model=ModelNames.GEMINI_35_FLASH_LITE
        ),
        output_path="out.json",
    )
    base.update(overrides)
    return ScheMatiQConfig(**base)


def test_preview_pdf_estimate_does_not_inflate_raw_bytes():
    """65 ~1.73 MB academic PDFs with figures off should estimate ~$1.90, not ~$23."""
    files = [UploadedFileInfo(name=f"paper_{i}.pdf", size=1_813_000) for i in range(65)]
    req = CostEstimateRequest(
        config=_make_config(enable_figure_extraction=False),
        uploaded_files=files,
    )
    est = asyncio.run(estimate_schematiq_cost_preview(req))

    assert est.total_api_calls == 228
    assert est.document_stats.avg_tokens_per_document < 15_000
    assert 1.0 <= est.total_cost_usd <= 3.0


def test_preview_figure_toggle_changes_estimate_for_pdfs_only():
    pdfs = [UploadedFileInfo(name=f"paper_{i}.pdf", size=1_500_000) for i in range(20)]
    est_pdf_off = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(config=_make_config(enable_figure_extraction=False), uploaded_files=pdfs)
        )
    )
    est_pdf_on = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(config=_make_config(enable_figure_extraction=True), uploaded_files=pdfs)
        )
    )
    assert est_pdf_on.total_cost_usd > est_pdf_off.total_cost_usd
    assert est_pdf_on.value_extraction.input_tokens > est_pdf_off.value_extraction.input_tokens

    # Plain text files never have Docling figures, so toggling figures makes no difference.
    txts = [UploadedFileInfo(name=f"doc_{i}.txt", size=40_000) for i in range(20)]
    est_txt_off = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(config=_make_config(enable_figure_extraction=False), uploaded_files=txts)
        )
    )
    est_txt_on = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(config=_make_config(enable_figure_extraction=True), uploaded_files=txts)
        )
    )
    assert est_txt_on.total_cost_usd == est_txt_off.total_cost_usd
    assert est_txt_off.document_stats.avg_tokens_per_document == 10_000


def test_preview_respects_missing_retriever_matching_runner():
    """When config.retriever is None, schema discovery sees full documents, not k=8 passages."""
    txts = [UploadedFileInfo(name=f"doc_{i}.txt", size=80_000) for i in range(10)]
    est_no_ret = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(config=_make_config(retriever=None), uploaded_files=txts)
        )
    )
    est_with_ret = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(
                config=_make_config(retriever=RetrieverConfig(k=8)), uploaded_files=txts
            )
        )
    )
    assert est_no_ret.schema_discovery.input_tokens > est_with_ret.schema_discovery.input_tokens * 3


def test_estimate_cost_for_session_handles_null_retriever_and_committed_docs(tmp_path, monkeypatch):
    """POST /schematiq/estimate-cost/{session_id} works on completed sessions with null retriever and manifests."""
    import json
    from types import SimpleNamespace
    import app.api.routes.schematiq as routes_mod

    sid = "sess-completed-1"
    work_dir = tmp_path / "work"
    data_dir = tmp_path / "data"
    (work_dir / sid).mkdir(parents=True)
    committed = data_dir / sid / "documents"
    committed.mkdir(parents=True)
    (committed / "paper_a.txt").write_text("Long paper text " * 2000, encoding="utf-8")
    fig_dir = committed / "figures" / "paper_a"
    fig_dir.mkdir(parents=True)
    (fig_dir / "manifest.json").write_text(
        json.dumps({"figures": [{"id": "fig1"}, {"id": "fig2"}, {"id": "fig3"}]}),
        encoding="utf-8",
    )

    cfg_dict = _make_config(enable_figure_extraction=True, retriever=None).model_dump()
    (work_dir / sid / "config.json").write_text(json.dumps(cfg_dict), encoding="utf-8")

    monkeypatch.setattr(routes_mod, "DEFAULT_SCHEMATIQ_WORK_DIR", str(work_dir))
    monkeypatch.setattr(routes_mod, "DEFAULT_DATA_DIR", str(data_dir))
    monkeypatch.setattr(
        routes_mod.session_manager,
        "get_session",
        lambda _sid: SimpleNamespace(metadata=SimpleNamespace(enable_figure_extraction=True)),
    )

    est_on = asyncio.run(routes_mod.estimate_schematiq_cost(sid))
    assert est_on.document_stats.num_documents == 1
    assert est_on.total_cost_usd > 0

    cfg_dict["enable_figure_extraction"] = False
    (work_dir / sid / "config.json").write_text(json.dumps(cfg_dict), encoding="utf-8")
    est_off = asyncio.run(routes_mod.estimate_schematiq_cost(sid))
    assert est_on.value_extraction.input_tokens > est_off.value_extraction.input_tokens
    # Upload-time caption verification is not re-counted for already-uploaded sessions.
    assert est_on.value_extraction.api_calls == est_off.value_extraction.api_calls


def test_preview_respects_smart_batch_strategy_and_max_units_per_document():
    # 20 short text files (~500 tokens each) pack into 3 smart batches instead of 20 fixed batches.
    short_txts = [UploadedFileInfo(name=f"note_{i}.txt", size=2_000) for i in range(20)]
    est_smart = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(
                config=_make_config(batch_strategy="smart", documents_batch_size=1),
                uploaded_files=short_txts,
            )
        )
    )
    est_fixed = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(
                config=_make_config(batch_strategy="fixed", documents_batch_size=1),
                uploaded_files=short_txts,
            )
        )
    )
    assert est_fixed.schema_discovery.api_calls == 21
    assert est_smart.schema_discovery.api_calls < 6
    assert est_smart.schema_discovery.cost_usd < est_fixed.schema_discovery.cost_usd

    # Setting max_units_per_document=1 lowers extraction calls from 50 (20 + 30) to 40 (20 + 20).
    est_single_unit = asyncio.run(
        estimate_schematiq_cost_preview(
            CostEstimateRequest(
                config=_make_config(batch_strategy="fixed", documents_batch_size=1, max_units_per_document=1),
                uploaded_files=short_txts,
            )
        )
    )
    assert est_fixed.value_extraction.api_calls == 50
    assert est_single_unit.value_extraction.api_calls == 40
    assert est_single_unit.value_extraction.cost_usd < est_fixed.value_extraction.cost_usd
