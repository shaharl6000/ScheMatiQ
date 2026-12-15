"""Unit tests for cost_estimator full-document extraction and thinking-token accounting."""

from schematiq.core.cost_estimator import (
    estimate_schema_discovery_cost,
    estimate_schematiq_cost,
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
