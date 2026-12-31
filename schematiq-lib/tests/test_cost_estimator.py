"""Unit tests for cost_estimator full-document extraction and thinking-token accounting."""

from schematiq.core.cost_estimator import (
    estimate_figures_from_file,
    estimate_from_config,
    estimate_schema_discovery_cost,
    estimate_schematiq_cost,
    estimate_tokens_from_file_size,
    estimate_value_extraction_cost,
)
from schematiq.core.model_specs import ModelNames


def test_value_extraction_uses_full_document_when_retriever_disabled():
    # 10 long documents of 20,000 tokens each.
    doc_counts = [20_000] * 10
    est = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_observation_units=True,
        document_token_counts=doc_counts,
        use_retriever=False,
    )
    # 10 unit ID calls + 15 extraction calls = 25 calls, each receiving ~20k doc tokens.
    assert est.api_calls == 25
    assert est.input_tokens >= 25 * 20_000


def test_value_extraction_with_retriever_limits_extraction_but_not_unit_id():
    doc_counts = [20_000] * 10
    est_no_ret = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_observation_units=True,
        document_token_counts=doc_counts,
        use_retriever=False,
    )
    est_with_ret = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_observation_units=True,
        document_token_counts=doc_counts,
        use_retriever=True,
    )
    # Unit ID still gets full 20k doc (10 * 20k = 200k), while extraction uses k*250 (15 * 3750).
    assert est_with_ret.input_tokens >= 10 * 20_000
    assert est_with_ret.input_tokens < est_no_ret.input_tokens


def test_thinking_tokens_included_for_gemini_3x_but_not_non_thinking_models():
    doc_counts = [5_000] * 5
    gemini_schema = estimate_schema_discovery_cost(
        documents=[],
        batch_size=1,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        document_token_counts=doc_counts,
    )
    openai_schema = estimate_schema_discovery_cost(
        documents=[],
        batch_size=1,
        max_output_tokens=16_384,
        provider="openai",
        model="gpt-5",
        document_token_counts=doc_counts,
    )
    assert gemini_schema.output_tokens > openai_schema.output_tokens

    # Gemini 3.x maps thinking_budget=0 to "low" during value extraction;
    # Gemini 2.5 disables thinking when thinking_budget=0.
    g3_val = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_observation_units=False,
        document_token_counts=doc_counts,
        use_retriever=False,
    )
    g25_val = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_535,
        provider="gemini",
        model=ModelNames.GEMINI_25_FLASH,
        has_observation_units=False,
        document_token_counts=doc_counts,
        use_retriever=False,
    )
    assert g3_val.output_tokens > g25_val.output_tokens


def test_full_pipeline_estimate_scales_with_long_documents():
    short_est = estimate_schematiq_cost(
        documents=[],
        query="Test question",
        schema_creation_model=ModelNames.GEMINI_38_FLASH,
        value_extraction_model=ModelNames.GEMINI_38_FLASH,
        document_token_counts=[2_000] * 50,
    )
    long_est = estimate_schematiq_cost(
        documents=[],
        query="Test question",
        schema_creation_model=ModelNames.GEMINI_38_FLASH,
        value_extraction_model=ModelNames.GEMINI_38_FLASH,
        document_token_counts=[20_000] * 50,
    )
    # Previously capped at 4k for unit ID and 3.75k for extraction; now scales with doc length.
    assert long_est.value_extraction.input_tokens > short_est.value_extraction.input_tokens * 5
    assert long_est.total_cost_usd > short_est.total_cost_usd * 2


def test_estimate_tokens_from_file_size_handles_pdf_and_plain_text():
    # Plain text uses ~4 bytes/token.
    assert estimate_tokens_from_file_size("paper.txt", 40_000) == 10_000
    assert estimate_tokens_from_file_size("notes.md", 4_000) == 1_000

    # A 1.73 MB academic PDF has ~10k text tokens, NOT ~453k (raw bytes // 4).
    pdf_1_7mb = estimate_tokens_from_file_size("paper.pdf", 1_813_000)
    assert 8_000 <= pdf_1_7mb <= 15_000

    # Monotonic across PDF sizes and capped for huge image-heavy PDFs.
    sizes = [10_000, 100_000, 500_000, 2_000_000, 10_000_000, 200_000_000]
    counts = [estimate_tokens_from_file_size("doc.pdf", s) for s in sizes]
    assert counts == sorted(counts)
    assert counts[-1] <= 200_000

    # Binary office formats stay far below raw bytes // 4 for large files.
    assert estimate_tokens_from_file_size("slides.docx", 5_000_000) < 100_000
    assert estimate_tokens_from_file_size("report.rtf", 5_000_000) < 100_000


def test_estimate_figures_from_file():
    assert estimate_figures_from_file("notes.txt", 5_000_000) == 0
    assert estimate_figures_from_file("paper.docx", 5_000_000) == 0
    assert estimate_figures_from_file("short.pdf", 50_000) == 1
    assert estimate_figures_from_file("medium.pdf", 300_000) == 3
    assert estimate_figures_from_file("paper.pdf", 1_500_000) == 5
    assert estimate_figures_from_file("heavy.pdf", 5_000_000) == 7


def test_figure_extraction_adds_vision_and_caption_verification_cost():
    doc_counts = [10_000] * 10
    fig_counts = [5] * 10  # 50 total figures

    base_config = {
        "query": "Compare methods",
        "documents_batch_size": 1,
        "schema_creation_backend": {"provider": "gemini", "model": ModelNames.GEMINI_38_FLASH},
        "value_extraction_backend": {"provider": "gemini", "model": ModelNames.GEMINI_35_FLASH_LITE},
        "enable_figure_extraction": False,
    }
    est_off = estimate_from_config(
        [], base_config, document_token_counts=doc_counts, figure_counts=fig_counts
    )

    on_config = {**base_config, "enable_figure_extraction": True}
    est_on_no_verify = estimate_from_config(
        [],
        on_config,
        document_token_counts=doc_counts,
        figure_counts=fig_counts,
        include_caption_verification=False,
    )
    est_on_with_verify = estimate_from_config(
        [],
        on_config,
        document_token_counts=doc_counts,
        figure_counts=fig_counts,
        include_caption_verification=True,
        caption_verification_model=ModelNames.GEMINI_35_FLASH_LITE,
    )

    # Turning figures on adds vision input tokens during extraction without extra calls.
    assert est_on_no_verify.value_extraction.api_calls == est_off.value_extraction.api_calls
    assert est_on_no_verify.value_extraction.input_tokens > est_off.value_extraction.input_tokens
    assert est_on_no_verify.total_cost_usd > est_off.total_cost_usd

    # Caption verification adds 1 call per figure + vision/output cost.
    assert est_on_with_verify.value_extraction.api_calls == est_off.value_extraction.api_calls + 50
    assert est_on_with_verify.total_cost_usd > est_on_no_verify.total_cost_usd

    # Schema discovery is unaffected by figures.
    assert est_on_with_verify.schema_discovery == est_off.schema_discovery


def test_estimate_from_config_handles_null_retriever_zero_batch_and_non_gemini_figures():
    # Config dicts serialized from Pydantic often contain explicit nulls (e.g. "retriever": None).
    cfg = {
        "query": "Test",
        "documents_batch_size": 0,
        "retriever": None,
        "initial_schema": None,
        "schema_creation_backend": {"provider": "openai", "model": "gpt-5"},
        "value_extraction_backend": {"provider": "openai", "model": "gpt-5-mini"},
        "enable_figure_extraction": True,
    }
    est_no_verify = estimate_from_config(
        [], cfg, document_token_counts=[5_000] * 4, figure_counts=[5] * 4, include_caption_verification=False
    )
    est_off = estimate_from_config(
        [], {**cfg, "enable_figure_extraction": False}, document_token_counts=[5_000] * 4, figure_counts=[5] * 4
    )
    # Non-Gemini extraction backends drop images=, so extraction input tokens don't change without verification.
    assert est_no_verify.value_extraction.input_tokens == est_off.value_extraction.input_tokens
    assert est_no_verify.schema_discovery.api_calls == 5  # 4 docs (batch clamped to 1) + 1 obs unit

    # Uppercase / trailing whitespace extensions still classify as PDF.
    assert estimate_tokens_from_file_size("REPORT.PDF ", 1_813_000) == estimate_tokens_from_file_size("report.pdf", 1_813_000)
    assert estimate_figures_from_file("REPORT.PDF ", 1_500_000) == 5


def test_smart_batch_strategy_matches_batch_planner_call_count():
    # 20 short docs of 500 tokens each: default smart budget (~4575 tok) packs ~9 per bin -> 3 batches + 1 obs = 4 calls.
    short_docs = [500] * 20
    est_smart = estimate_schema_discovery_cost(
        documents=[],
        batch_size=1,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_retriever=False,
        document_token_counts=short_docs,
        batch_strategy="smart",
    )
    est_fixed = estimate_schema_discovery_cost(
        documents=[],
        batch_size=1,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_retriever=False,
        document_token_counts=short_docs,
        batch_strategy="fixed",
    )
    assert est_fixed.api_calls == 21
    assert est_smart.api_calls == 4  # 3 packed batches + 1 obs unit call
    assert est_smart.cost_usd < est_fixed.cost_usd

    # Long docs (~10k tokens each) exceed the 4575 default smart budget -> 1 doc per batch (matches fixed batch_size=1).
    long_docs = [10_000] * 10
    est_long_smart = estimate_schema_discovery_cost(
        documents=[],
        batch_size=1,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_38_FLASH,
        has_retriever=False,
        document_token_counts=long_docs,
        batch_strategy="smart",
    )
    assert est_long_smart.api_calls == 11


def test_max_units_per_document_caps_value_extraction_calls():
    doc_counts = [5_000] * 20
    est_default = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_35_FLASH_LITE,
        has_observation_units=True,
        document_token_counts=doc_counts,
        use_retriever=False,
    )
    est_one_per_doc = estimate_value_extraction_cost(
        documents=[],
        num_columns=10,
        retrieval_k=15,
        max_output_tokens=65_536,
        provider="gemini",
        model=ModelNames.GEMINI_35_FLASH_LITE,
        has_observation_units=True,
        document_token_counts=doc_counts,
        use_retriever=False,
        max_units_per_document=1,
    )
    # Default: 20 unit_id + 30 extraction = 50 calls. Capped at 1 unit/doc: 20 + 20 = 40 calls.
    assert est_default.api_calls == 50
    assert est_one_per_doc.api_calls == 40
    assert est_one_per_doc.cost_usd < est_default.cost_usd
