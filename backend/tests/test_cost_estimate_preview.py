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
