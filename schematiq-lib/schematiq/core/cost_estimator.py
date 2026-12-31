# cost_estimator.py
"""
Cost estimation for LLM API calls in ScheMatiQ pipeline.

Provides pre-execution cost estimates based on:
- Document token counts
- Model pricing configuration
- Pipeline parameters (batch size, retrieval k, etc.)

## Estimation Methodology

### Schema Discovery Phase
- Input = system_prompt + user_prompt_template + query + passages + draft_schema
- The system prompt is ~700 tokens (measured from prompts.py SYSTEM_PROMPT_STANDARD)
- If retriever is used: passages = retriever.k passages × avg_passage_size
- If no retriever: passages = full document content
- Output = JSON with columns (typically 500-2000 tokens depending on schema complexity)

### Value Extraction Phase  
- Input = system_prompt + column_definitions + retrieved_passages
- The system prompt is ~400 tokens (measured from SYSTEM_PROMPT_VAL)
- One API call per document (extracts all columns at once)
- Output = JSON with answers + excerpts (typically 200-500 tokens)
"""

from __future__ import annotations
import json
import math
from pathlib import Path
from typing import Dict, Any, List, Optional, Tuple
from dataclasses import dataclass, field, asdict
from datetime import date, datetime, timezone
import logging
import tiktoken
from importlib import resources as importlib_resources
from schematiq.core.model_specs import ModelNames, get_model_spec


def _is_value_extraction_retriever_disabled() -> bool:
    """Read DISABLE_RETRIEVER lazily to avoid a circular import at module load."""
    try:
        from schematiq.value_extraction.config.constants import DISABLE_RETRIEVER
        return bool(DISABLE_RETRIEVER)
    except ImportError:
        return True

# Load tiktoken encoder (use gpt-4o as baseline - close enough for all models)
try:
    _enc = tiktoken.encoding_for_model(ModelNames.TIKTOKEN_ENCODING_MODEL)
except Exception:
    _enc = tiktoken.get_encoding("cl100k_base")

logger = logging.getLogger(__name__)

# (provider, model) pairs already warned about, so the live cost tracker
# (which re-prices every call on each progress update) does not spam the log.
_warned_unpriced: set = set()

# Pricing config will be loaded on first use
_pricing_config: Optional[Dict[str, Any]] = None

# Fallback pricing (per 1M tokens) for models absent from pricing_config.json.
# Mirrors the config's ``defaults.unknown_model`` block and the implicit 1.0/3.0
# defaults in ``calculate_cost``. Ensures cost estimation degrades to an
# approximate estimate instead of raising when a newly-introduced model has not
# yet been added to the pricing config.
_DEFAULT_MODEL_PRICING: Dict[str, float] = {
    "input": 1.0,
    "output": 3.0,
    "context_window": 1048576,
}

# ============================================================================
# MEASURED PROMPT TOKEN COUNTS (from actual prompts in prompts.py)
# These are computed once at module load to ensure accuracy
# ============================================================================

# Schema discovery prompts (from schematiq/core/prompts.py)
_SCHEMA_SYSTEM_PROMPT_TOKENS: Optional[int] = None
_SCHEMA_USER_TEMPLATE_TOKENS: Optional[int] = None
_OBSERVATION_UNIT_PROMPT_TOKENS: Optional[int] = None

# Value extraction prompts (from schematiq/value_extraction/config/prompts.py)  
_VALUE_EXTRACTION_SYSTEM_TOKENS: Optional[int] = None
_UNIT_IDENTIFICATION_PROMPT_TOKENS: Optional[int] = None


def _measure_prompt_tokens() -> Dict[str, int]:
    """
    Measure actual token counts of our prompt templates.
    
    Returns dict with measured values for documentation/verification.
    """
    global _SCHEMA_SYSTEM_PROMPT_TOKENS, _SCHEMA_USER_TEMPLATE_TOKENS
    global _OBSERVATION_UNIT_PROMPT_TOKENS, _VALUE_EXTRACTION_SYSTEM_TOKENS
    global _UNIT_IDENTIFICATION_PROMPT_TOKENS
    
    # Try to import actual prompts - fall back to estimates if not available
    try:
        from schematiq.core.prompts import (
            SYSTEM_PROMPT_STANDARD, USER_PROMPT_TMPL_STANDARD,
            SYSTEM_PROMPT_OBSERVATION_UNIT
        )
        _SCHEMA_SYSTEM_PROMPT_TOKENS = count_tokens(SYSTEM_PROMPT_STANDARD)
        _SCHEMA_USER_TEMPLATE_TOKENS = count_tokens(USER_PROMPT_TMPL_STANDARD)
        _OBSERVATION_UNIT_PROMPT_TOKENS = count_tokens(SYSTEM_PROMPT_OBSERVATION_UNIT)
    except ImportError:
        # Fallback estimates based on prompt length analysis
        _SCHEMA_SYSTEM_PROMPT_TOKENS = 700
        _SCHEMA_USER_TEMPLATE_TOKENS = 50
        _OBSERVATION_UNIT_PROMPT_TOKENS = 600
    
    try:
        from schematiq.value_extraction.config.prompts import (
            SYSTEM_PROMPT_VAL, SYSTEM_PROMPT_UNIT_IDENTIFICATION
        )
        _VALUE_EXTRACTION_SYSTEM_TOKENS = count_tokens(SYSTEM_PROMPT_VAL)
        _UNIT_IDENTIFICATION_PROMPT_TOKENS = count_tokens(SYSTEM_PROMPT_UNIT_IDENTIFICATION)
    except ImportError:
        # Fallback estimates
        _VALUE_EXTRACTION_SYSTEM_TOKENS = 400
        _UNIT_IDENTIFICATION_PROMPT_TOKENS = 800
    
    return {
        "schema_system_prompt": _SCHEMA_SYSTEM_PROMPT_TOKENS,
        "schema_user_template": _SCHEMA_USER_TEMPLATE_TOKENS,
        "observation_unit_prompt": _OBSERVATION_UNIT_PROMPT_TOKENS,
        "value_extraction_system": _VALUE_EXTRACTION_SYSTEM_TOKENS,
        "unit_identification_prompt": _UNIT_IDENTIFICATION_PROMPT_TOKENS,
    }


def _ensure_prompts_measured():
    """Ensure prompt tokens have been measured."""
    global _SCHEMA_SYSTEM_PROMPT_TOKENS
    if _SCHEMA_SYSTEM_PROMPT_TOKENS is None:
        _measure_prompt_tokens()


def _load_pricing_config() -> Dict[str, Any]:
    """Load pricing configuration from JSON file.
    
    Uses importlib.resources for robust access in installed packages,
    with fallback to file path for development/editable installs.
    """
    global _pricing_config
    if _pricing_config is None:
        # Try importlib.resources first (works for installed packages)
        try:
            pkg_files = importlib_resources.files("schematiq.core")
            config_file = pkg_files.joinpath("pricing_config.json")
            _pricing_config = json.loads(config_file.read_text())
            return _pricing_config
        except (TypeError, AttributeError, FileNotFoundError):
            pass  # Fall back to file path
        
        # Fallback: direct file path (for editable installs / development)
        config_path = Path(__file__).parent / "pricing_config.json"
        with open(config_path, 'r') as f:
            _pricing_config = json.load(f)
    return _pricing_config


def count_tokens(text: str) -> int:
    """Count tokens in a text string using tiktoken."""
    if not text:
        return 0
    try:
        return len(_enc.encode(text))
    except Exception:
        # Fallback: rough estimate of 4 chars per token
        return len(text) // 4


# Upper cap on file-size-derived token estimates so a single huge binary/scanned
# file cannot dominate a preview estimate with tens of millions of bogus tokens.
_MAX_ESTIMATED_DOC_TOKENS = 200_000


def estimate_tokens_from_file_size(filename: str, size_bytes: int) -> int:
    """Estimate text token count from an unparsed file's name and byte size.

    Plain text formats (.txt, .md, .json, .csv, etc.) average ~4 bytes/token.
    Binary and container formats (.pdf, .docx, .doc, .rtf) carry substantial
    non-text overhead — embedded fonts, compressed streams, vector plots, and
    raster figures — so dividing raw PDF bytes by 4 inflates token estimates
    by ~20-40x on typical scientific papers.

    For binary formats we use a monotonic tiered marginal rate:
    - PDF: first 150 KB at ~30 B/tok (text + font subsets), 150 KB..2 MB at
      ~300 B/tok (text + typical figures), above 2 MB at ~500 B/tok (mostly
      raster images/scans), capped at 200k tokens.
    - DOCX: ZIP compression (~4x) roughly offsets XML tag inflation for small
      text-heavy docs (~6 B/tok up to 200 KB), while bytes above 200 KB are
      predominantly embedded media (~150 B/tok).
    - DOC/RTF: uncompressed binary/markup overhead (~12 B/tok up to 500 KB,
      ~150 B/tok above 500 KB).
    """
    if size_bytes <= 0:
        return 1

    ext = Path((filename or "").strip()).suffix.lower()

    if ext == ".pdf":
        tier1 = min(size_bytes, 153_600)  # 0 .. 150 KB
        tier2 = max(0, min(size_bytes, 2_097_152) - 153_600)  # 150 KB .. 2 MB
        tier3 = max(0, size_bytes - 2_097_152)  # > 2 MB
        tokens = (tier1 // 30) + (tier2 // 300) + (tier3 // 500)
        return max(1, min(tokens, _MAX_ESTIMATED_DOC_TOKENS))

    if ext == ".docx":
        tier1 = min(size_bytes, 204_800)  # 0 .. 200 KB
        tier2 = max(0, size_bytes - 204_800)  # > 200 KB
        tokens = (tier1 // 6) + (tier2 // 150)
        return max(1, min(tokens, _MAX_ESTIMATED_DOC_TOKENS))

    if ext in (".doc", ".rtf"):
        tier1 = min(size_bytes, 512_000)  # 0 .. 500 KB
        tier2 = max(0, size_bytes - 512_000)  # > 500 KB
        tokens = (tier1 // 12) + (tier2 // 150)
        return max(1, min(tokens, _MAX_ESTIMATED_DOC_TOKENS))

    # Plain text / markup / structured text (.txt, .md, .json, .csv, etc.)
    return max(1, size_bytes // 4)


def estimate_figures_from_file(filename: str, size_bytes: int) -> int:
    """Estimate number of captioned figures/tables in an unparsed uploaded file.

    Only PDF files undergo Docling figure extraction; all other formats return 0.
    """
    if Path((filename or "").strip()).suffix.lower() != ".pdf" or size_bytes <= 0:
        return 0
    if size_bytes < 102_400:  # < 100 KB (short text-only PDF)
        return 1
    if size_bytes < 512_000:  # 100 KB .. 500 KB
        return 3
    if size_bytes < 2_097_152:  # 500 KB .. 2 MB (typical academic paper)
        return 5
    return 7  # >= 2 MB (figure-heavy paper / report)


def count_tokens_in_documents(
    documents: List[str],
    token_counts: Optional[List[int]] = None
) -> Tuple[int, int, int]:
    """
    Count tokens across multiple documents.
    
    Args:
        documents: List of document contents
        token_counts: Optional precomputed token counts per document
    
    Returns:
        Tuple of (total_tokens, avg_tokens_per_doc, max_tokens_in_doc)
    """
    if token_counts is not None:
        if not token_counts:
            return 0, 0, 0
        total = sum(token_counts)
        avg = total // len(token_counts)
        max_tokens = max(token_counts)
        return total, avg, max_tokens
    
    if not documents:
        return 0, 0, 0
    
    token_counts = [count_tokens(doc) for doc in documents]
    total = sum(token_counts)
    avg = total // len(documents)
    max_tokens = max(token_counts)
    
    return total, avg, max_tokens


def _estimate_schema_tokens(initial_schema: List[Dict[str, Any]]) -> int:
    """Estimate tokens for schema column definitions using actual text."""
    if not initial_schema:
        return 0
    parts: List[str] = []
    for col in initial_schema:
        name = col.get("name", "")
        definition = col.get("definition", "")
        rationale = col.get("rationale", "")
        allowed_values = col.get("allowed_values") or []
        allowed_values_str = ", ".join(allowed_values) if isinstance(allowed_values, list) else str(allowed_values)
        parts.append(
            f"Name: {name}\nDefinition: {definition}\nRationale: {rationale}\nAllowed: {allowed_values_str}"
        )
    return count_tokens("\n\n".join(parts))


def _apply_price_schedule(pricing: Dict[str, Any], as_of: date) -> Dict[str, Any]:
    """Return *pricing* with any scheduled rate change that is already in effect.

    A config entry may carry ``schedule: [{"from": "YYYY-MM-DD", "input": ..,
    "output": ..}, ...]`` for announced price changes (e.g. Gemini 3.6-3.8 Flash
    intro rates that double on 2027-01-01). The latest step whose ``from`` date
    is on or before *as_of* overrides the rates it lists (``input``, ``output``,
    ``cached_input``, ``cache_storage_per_hour``). The ``schedule`` key
    itself is not returned, so callers only ever see flat rates.
    """
    resolved = {k: v for k, v in pricing.items() if k != "schedule"}
    steps = pricing.get("schedule") or []
    effective = None
    for step in steps:
        try:
            starts = date.fromisoformat(str(step.get("from")))
        except ValueError:
            continue
        if starts <= as_of and (effective is None or starts >= effective[0]):
            effective = (starts, step)
    if effective is not None:
        for key, value in effective[1].items():
            if key != "from":
                resolved[key] = value
    return resolved


def get_model_pricing(
    provider: str, model: str, as_of: Optional[date] = None,
) -> Dict[str, float]:
    """
    Get pricing for a specific model.

    Lookup is exact match first, then the LONGEST configured name that the model
    id starts with (so a dated or suffixed id such as ``gemini-3.8-flash-001``
    resolves to ``gemini-3.8-flash``). There is deliberately no reverse or
    substring match: the old bidirectional substring rule priced
    ``gemini-3.5-flash-lite`` as ``gemini-3.5-flash`` (5x the input rate), and
    an unlisted newer model silently fell back to the unknown-model default.

    Args:
        provider: LLM provider (openai, gemini, together)
        model: Model name/identifier
        as_of: Date used to apply scheduled price changes (default: today, UTC)

    Returns:
        Dict with 'input', 'output' (per 1M tokens), and 'context_window'
    """
    config = _load_pricing_config()
    provider_lower = (provider or "").lower()
    model_id = (model or "").strip()
    # The Gemini SDK sometimes reports ids as "models/<name>".
    if model_id.lower().startswith("models/"):
        model_id = model_id[len("models/"):]
    model_lower = model_id.lower()
    when = as_of or datetime.now(timezone.utc).date()

    provider_models = config.get("providers", {}).get(provider_lower, {})
    lowered = {key.lower(): pricing for key, pricing in provider_models.items()}

    if model_lower in lowered:
        return _apply_price_schedule(lowered[model_lower], when)

    prefix_matches = [key for key in lowered if model_lower.startswith(key)]
    if prefix_matches:
        best = max(prefix_matches, key=len)
        return _apply_price_schedule(lowered[best], when)

    # Return default pricing for unknown models. Never raise: an unpriced model
    # should degrade to an approximate estimate, not a 500 error. Log it so a
    # newly adopted model missing from pricing_config.json is noticed.
    if (provider_lower, model_lower) not in _warned_unpriced:
        _warned_unpriced.add((provider_lower, model_lower))
        logger.warning(
            "No pricing configured for %s/%s; using unknown-model default rates",
            provider_lower, model_id,
        )
    defaults = config.get("defaults") or {}
    return dict(defaults.get("unknown_model", _DEFAULT_MODEL_PRICING))


def get_estimation_constants() -> Dict[str, int]:
    """Get estimation constants from config."""
    config = _load_pricing_config()
    return config.get("estimation_constants", {})


def _thinking_tokens_for_phase(
    provider: str,
    model: str,
    phase: str,
    constants: Dict[str, Any],
) -> int:
    """Estimate billed thinking tokens per call for a pipeline phase.

    Gemini bills thinking tokens at the output rate. Models without thinking
    support incur 0. On Gemini 3.x models (``uses_thinking_level=True``), even
    value-extraction calls that pass ``thinking_budget=0`` map to
    ``thinking_level="low"`` and still emit thinking tokens.
    """
    spec = get_model_spec(provider, model)
    if not spec.supports_thinking:
        return 0
    if phase == "schema_discovery":
        return int(constants.get("schema_discovery_thinking_tokens", 1000))
    if phase == "observation_unit":
        return int(constants.get("observation_unit_thinking_tokens", 600))
    if phase == "unit_identification":
        return int(constants.get("unit_identification_thinking_tokens", 800))
    if phase == "value_extraction":
        if spec.uses_thinking_level:
            return int(constants.get("value_extraction_thinking_tokens", 500))
        return 0
    return 0


@dataclass
class PhaseEstimate:
    """Cost estimate for a single phase (schema discovery or value extraction)."""
    input_tokens: int = 0
    output_tokens: int = 0
    api_calls: int = 0
    cost_usd: float = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


@dataclass
class CostEstimateResult:
    """Complete cost estimate for ScheMatiQ execution."""
    schema_discovery: PhaseEstimate = field(default_factory=PhaseEstimate)
    value_extraction: PhaseEstimate = field(default_factory=PhaseEstimate)
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    total_api_calls: int = 0
    total_cost_usd: float = 0.0
    warnings: List[str] = field(default_factory=list)
    document_stats: Dict[str, Any] = field(default_factory=dict)
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_discovery": self.schema_discovery.to_dict(),
            "value_extraction": self.value_extraction.to_dict(),
            "total_input_tokens": self.total_input_tokens,
            "total_output_tokens": self.total_output_tokens,
            "total_api_calls": self.total_api_calls,
            "total_cost_usd": self.total_cost_usd,
            "warnings": self.warnings,
            "document_stats": self.document_stats
        }


def calculate_cost(input_tokens: int, output_tokens: int, pricing: Dict[str, float]) -> float:
    """
    Calculate cost in USD based on token counts and pricing.
    
    Args:
        input_tokens: Number of input tokens
        output_tokens: Number of output tokens
        pricing: Dict with 'input' and 'output' prices per 1M tokens
        
    Returns:
        Cost in USD
    """
    input_cost = (input_tokens / 1_000_000) * pricing.get("input", 1.0)
    output_cost = (output_tokens / 1_000_000) * pricing.get("output", 3.0)
    return round(input_cost + output_cost, 6)


def _plan_smart_batch_token_counts(
    doc_tokens: List[int],
    context_window_size: Optional[int] = None,
) -> List[List[int]]:
    """Mirror ``schematiq.discovery.batch_planner._smart_batches`` on token counts.

    Uses the exact token budget and safety cap from ``batch_planner`` so cost
    estimation matches the real smart-batching FFD bin-packing call count.
    """
    if not doc_tokens:
        return []
    try:
        from schematiq.discovery.batch_planner import (
            _SMART_SAFETY_MAX_DOCS_PER_BATCH,
            _batch_token_budget,
        )
        token_budget = _batch_token_budget(context_window_size)
        max_docs = _SMART_SAFETY_MAX_DOCS_PER_BATCH
    except Exception:
        cw = context_window_size if isinstance(context_window_size, int) and context_window_size > 0 else 8192
        token_budget = max(cw - 750 - int(cw * 0.35), 256)
        max_docs = 30

    sorted_tokens = sorted(doc_tokens, reverse=True)
    bins: List[List[int]] = []
    bin_sums: List[int] = []

    for tok in sorted_tokens:
        if tok >= token_budget:
            bins.append([tok])
            bin_sums.append(tok)
            continue

        placed = False
        for idx, b in enumerate(bins):
            solo_oversized = len(b) == 1 and bin_sums[idx] >= token_budget
            if not solo_oversized and len(b) < max_docs and bin_sums[idx] + tok <= token_budget:
                b.append(tok)
                bin_sums[idx] += tok
                placed = True
                break
        if not placed:
            bins.append([tok])
            bin_sums.append(tok)

    return bins


def estimate_schema_discovery_cost(
    documents: List[str],
    batch_size: int,
    max_output_tokens: int,
    provider: str,
    model: str,
    initial_schema_columns: int = 0,
    retrieval_k: int = 15,
    has_retriever: bool = True,
    query: str = "",
    initial_schema_tokens: Optional[int] = None,
    document_token_counts: Optional[List[int]] = None,
    batch_strategy: str = "fixed",
    schema_context_window: Optional[int] = None,
) -> PhaseEstimate:
    """
    Estimate cost for schema discovery phase.
    
    Schema discovery iterates through document batches, sending relevant
    content to the LLM to discover/refine schema columns.
    
    ## How content selection works (from schematiq.py select_relevant_content):
    - If retriever is configured: retriever.query() returns k passages per document
    - If NO retriever: entire document content is sent to LLM
    
    ## Input composition per API call:
    1. System prompt (~700 tokens, measured from SYSTEM_PROMPT_STANDARD)
    2. User prompt template (~50 tokens)
    3. Query text (variable, typically 50-200 tokens)
    4. Passages/content from batch documents
    5. Draft schema if exists (~50 tokens per existing column)
    
    ## Output:
    - JSON with document_helpful flag + columns array
    - Typically 500-2000 tokens depending on columns discovered
    """
    if not documents and not document_token_counts:
        return PhaseEstimate()
    
    _ensure_prompts_measured()
    constants = get_estimation_constants()
    pricing = get_model_pricing(provider, model)
    
    # Calculate document statistics
    per_doc_token_list = (
        list(document_token_counts)
        if document_token_counts is not None
        else [count_tokens(doc) for doc in documents]
    )
    total_doc_tokens, avg_doc_tokens, max_doc_tokens = count_tokens_in_documents(
        documents,
        token_counts=per_doc_token_list
    )
    num_documents = len(per_doc_token_list)
    
    # Number of API calls = number of batches + 1 for observation unit discovery
    strategy = (batch_strategy or "fixed").lower()
    batch_size = max(1, int(batch_size or 1))
    if strategy == "smart":
        planned_bins = _plan_smart_batch_token_counts(per_doc_token_list, schema_context_window)
        num_batches = len(planned_bins)
    else:
        planned_bins = None
        num_batches = math.ceil(num_documents / batch_size)
    num_api_calls = num_batches + 1  # +1 for observation unit discovery in first batch
    
    # === INPUT TOKENS CALCULATION ===
    
    # Fixed prompt overhead (measured from actual prompts)
    system_prompt_tokens = _SCHEMA_SYSTEM_PROMPT_TOKENS or 700
    user_template_tokens = _SCHEMA_USER_TEMPLATE_TOKENS or 50
    query_tokens_estimate = count_tokens(query)
    
    # Draft schema tokens (~50 tokens per column for name + definition + rationale)
    # This grows as schema evolves, so use average across iterations
    avg_new_columns = 5
    if initial_schema_tokens is not None and initial_schema_tokens > 0:
        schema_tokens_per_call = initial_schema_tokens + (avg_new_columns * 50)
    else:
        avg_schema_columns = initial_schema_columns + avg_new_columns
        schema_tokens_per_call = avg_schema_columns * 50

    fixed_overhead_per_call = (
        system_prompt_tokens +
        user_template_tokens +
        query_tokens_estimate +
        schema_tokens_per_call
    )

    # Content tokens across all batches - THIS IS THE KEY DIFFERENCE
    passage_tokens = constants.get("retrieval_passage_avg_tokens", 250)
    if planned_bins is not None:
        if has_retriever:
            cap = retrieval_k * passage_tokens
            total_batch_content = sum(
                min(tok, cap) if tok > 0 else cap
                for b in planned_bins
                for tok in b
            )
        else:
            total_batch_content = sum(tok for b in planned_bins for tok in b)
        total_batch_input = (fixed_overhead_per_call * num_batches) + total_batch_content
    else:
        if has_retriever:
            # Retriever returns k passages per document in the batch
            # Each passage is typically 200-500 tokens (based on retriever.passage_words setting)
            per_doc_tokens = min(avg_doc_tokens, retrieval_k * passage_tokens) if avg_doc_tokens > 0 else retrieval_k * passage_tokens
            content_tokens_per_batch = per_doc_tokens * batch_size
        else:
            # No retriever: entire document content is sent
            content_tokens_per_batch = avg_doc_tokens * batch_size
        total_batch_input = (fixed_overhead_per_call + content_tokens_per_batch) * num_batches
    
    # === OUTPUT TOKENS CALCULATION ===
    # Based on observed schema responses:
    # - Empty response (document_helpful: false): ~50 tokens
    # - Response with 1-3 new columns: ~200-600 tokens
    # - Response with many columns (rare): ~1000+ tokens
    # 
    # Conservative estimate: 300 tokens average (most batches add 0-2 columns),
    # plus billed thinking tokens for thinking-enabled models.
    avg_output_tokens = constants.get("schema_discovery_avg_output_tokens", 300)
    schema_thinking_tokens = _thinking_tokens_for_phase(provider, model, "schema_discovery", constants)
    output_tokens_per_call = min(avg_output_tokens + schema_thinking_tokens, max_output_tokens or 4096)
    
    # Add observation unit discovery (separate call with different prompt)
    obs_unit_content = (
        min(avg_doc_tokens, retrieval_k * passage_tokens)
        if has_retriever and avg_doc_tokens > 0
        else (retrieval_k * passage_tokens if has_retriever else avg_doc_tokens)
    )
    obs_unit_input = (_OBSERVATION_UNIT_PROMPT_TOKENS or 600) + query_tokens_estimate + obs_unit_content
    obs_unit_thinking_tokens = _thinking_tokens_for_phase(provider, model, "observation_unit", constants)
    obs_unit_output = 200 + obs_unit_thinking_tokens  # Observation unit response + thinking
    
    # Total tokens
    total_input = total_batch_input + obs_unit_input
    total_output = (output_tokens_per_call * num_batches) + obs_unit_output
    
    # Calculate cost
    cost = calculate_cost(total_input, total_output, pricing)
    
    return PhaseEstimate(
        input_tokens=total_input,
        output_tokens=total_output,
        api_calls=num_api_calls,
        cost_usd=cost
    )


def estimate_value_extraction_cost(
    documents: List[str],
    num_columns: int,
    retrieval_k: int,
    max_output_tokens: int,
    provider: str,
    model: str,
    skip_value_extraction: bool = False,
    has_observation_units: bool = True,
    query: str = "",
    column_def_tokens: Optional[int] = None,
    document_token_counts: Optional[List[int]] = None,
    use_retriever: Optional[bool] = None,
    enable_figure_extraction: bool = False,
    figure_counts: Optional[List[int]] = None,
    num_pdf_documents: int = 0,
    include_caption_verification: bool = False,
    caption_verification_provider: str = "gemini",
    caption_verification_model: str = ModelNames.DEFAULT_VALUE_EXTRACTION,
    max_units_per_document: Optional[int] = None,
) -> PhaseEstimate:
    """
    Estimate cost for value extraction phase.
    
    Value extraction processes each document to extract column values.
    
    ## How value extraction works (from value_extraction/main.py):
    1. For each document:
       a. Identify observation units (if multi-unit schema) - 1 API call
       b. For each observation unit: extract all columns at once - 1 API call per unit
    
    ## Input composition per extraction call:
    1. System prompt (~400 tokens, measured from SYSTEM_PROMPT_VAL)
    2. Column definitions with allowed_values (~80 tokens per column)
    3. Retrieved passages (retrieval_k × avg_passage_size)
    4. Query context (~100 tokens)
    
    ## Output:
    - JSON with column answers + supporting excerpts
    - Typically 50-100 tokens per column (answer + 1-2 short excerpts)
    
    ## Observation unit identification (if applicable):
    - Additional API call per document to identify units
    - Input: ~800 tokens (prompt) + document content
    - Output: ~200 tokens (list of identified units)
    """
    if (not documents and not document_token_counts) or skip_value_extraction or num_columns == 0:
        return PhaseEstimate()
    
    _ensure_prompts_measured()
    constants = get_estimation_constants()
    pricing = get_model_pricing(provider, model)
    
    # Calculate document statistics for unit identification
    total_doc_tokens, avg_doc_tokens, max_doc_tokens = count_tokens_in_documents(
        documents,
        token_counts=document_token_counts
    )
    num_documents = len(document_token_counts) if document_token_counts is not None else len(documents)
    
    # === API CALLS CALCULATION ===
    # Base: 1 extraction call per document
    # If observation units: +1 unit identification call per document
    # Average ~1.5 units per document (some docs have multiple, some have 1),
    # capped by an explicit max_units_per_document (e.g. 1 for 1-row-per-doc).
    avg_units_per_doc = 1.5 if has_observation_units else 1.0
    if max_units_per_document is not None and max_units_per_document >= 1:
        avg_units_per_doc = min(avg_units_per_doc, float(max_units_per_document))
    
    if has_observation_units:
        # Unit identification calls + extraction calls
        unit_id_calls = num_documents
        extraction_calls = int(num_documents * avg_units_per_doc)
        num_api_calls = unit_id_calls + extraction_calls
    else:
        num_api_calls = num_documents
        extraction_calls = num_documents
    
    # === INPUT TOKENS CALCULATION ===
    
    # Value extraction system prompt (measured from actual prompt)
    system_prompt_tokens = _VALUE_EXTRACTION_SYSTEM_TOKENS or 400
    
    # Column definitions: name + definition + allowed_values
    # ~80 tokens per column is a good estimate
    if column_def_tokens is None:
        column_def_tokens = num_columns * 80
    
    # Query context
    query_tokens = count_tokens(query)
    
    # Document content sent per call:
    # When DISABLE_RETRIEVER is enabled (the default in value_extraction), both
    # unit identification and per-unit extraction send the full document fitted
    # to the model's context window rather than k retrieved passages or a 4k cap.
    effective_use_retriever = (
        (not _is_value_extraction_retriever_disabled())
        if use_retriever is None
        else use_retriever
    )
    context_window = int(pricing.get("context_window", 1_048_576))
    max_doc_content = max(1, context_window - 4096)
    full_doc_content = min(avg_doc_tokens, max_doc_content)

    if effective_use_retriever:
        passage_tokens = constants.get("retrieval_passage_avg_tokens", 250)
        retrieved_budget = retrieval_k * passage_tokens
        retrieved_content_tokens = min(avg_doc_tokens, retrieved_budget) if avg_doc_tokens > 0 else retrieved_budget
    else:
        retrieved_content_tokens = full_doc_content
    
    # Input per extraction call
    extraction_input_per_call = (
        system_prompt_tokens +
        column_def_tokens +
        query_tokens +
        retrieved_content_tokens
    )
    
    # Unit identification input (if applicable) — always receives full document text
    # fitted to context_window (paper_processor.py identify_observation_units).
    unit_id_input_per_call = 0
    if has_observation_units:
        unit_id_prompt_tokens = _UNIT_IDENTIFICATION_PROMPT_TOKENS or 800
        unit_id_input_per_call = unit_id_prompt_tokens + full_doc_content
    
    # === OUTPUT TOKENS CALCULATION ===
    # Based on observed extraction responses:
    # - Each column value: ~30-50 tokens (answer + 1-2 excerpt quotes)
    # - Empty columns are omitted (saves tokens)
    # - Assume ~70% of columns have values on average
    # 
    # Per column with value: ~40 tokens
    # Expected columns with values: num_columns * 0.7
    # Plus billed thinking tokens (Gemini bills thinking tokens at the output rate).
    tokens_per_column = constants.get("tokens_per_extracted_column", 40)
    fill_rate = constants.get("value_extraction_fill_rate", 0.7)
    extraction_thinking_tokens = _thinking_tokens_for_phase(provider, model, "value_extraction", constants)
    extraction_output_per_call = int(num_columns * fill_rate * tokens_per_column)
    extraction_output_per_call = max(100, extraction_output_per_call) + extraction_thinking_tokens
    extraction_output_per_call = min(extraction_output_per_call, max_output_tokens or 4096)
    
    # Unit identification output + thinking
    unit_id_thinking_tokens = _thinking_tokens_for_phase(provider, model, "unit_identification", constants) if has_observation_units else 0
    unit_id_output = (200 + unit_id_thinking_tokens) if has_observation_units else 0
    
    # Total tokens
    total_input = (extraction_input_per_call * extraction_calls)
    if has_observation_units:
        total_input += (unit_id_input_per_call * num_documents)
    
    total_output = (extraction_output_per_call * extraction_calls)
    if has_observation_units:
        total_output += (unit_id_output * num_documents)

    # === PDF FIGURE VISION TOKENS (when enable_figure_extraction=True) ===
    # PaperProcessor attaches every extracted figure image for a document to
    # its unit-identification call and to every per-unit extraction call
    # (outside the text context cache). Upload-time caption verification adds
    # one vision call per extracted figure on the verification model.
    total_figures = 0
    if enable_figure_extraction:
        if figure_counts is not None:
            total_figures = sum(max(0, int(c)) for c in figure_counts)
        elif num_pdf_documents > 0:
            avg_figs = int(constants.get("avg_figures_per_pdf", 5))
            total_figures = num_pdf_documents * avg_figs

    figure_verify_cost = 0.0
    if total_figures > 0:
        tokens_per_figure = int(constants.get("tokens_per_figure_image", 750))
        # Only GeminiLLM attaches figure images during value extraction; other
        # providers ignore images= in _filter_supported_kwargs.
        if (provider or "").lower() == "gemini":
            calls_per_doc = (extraction_calls + (num_documents if has_observation_units else 0)) / max(1, num_documents)
            total_input += int(round(total_figures * tokens_per_figure * calls_per_doc))

        if include_caption_verification:
            verify_pricing = get_model_pricing(
                caption_verification_provider, caption_verification_model
            )
            verify_prompt_tokens = int(constants.get("figure_caption_verification_input_tokens", 120))
            verify_out_tokens = int(constants.get("figure_caption_verification_output_tokens", 350))
            verify_input = total_figures * (tokens_per_figure + verify_prompt_tokens)
            verify_output = total_figures * verify_out_tokens
            figure_verify_cost = calculate_cost(verify_input, verify_output, verify_pricing)
            num_api_calls += total_figures
            # Add verification tokens into the phase totals after pricing the
            # extraction model separately (verification may use a different model).
            extraction_cost = calculate_cost(total_input, total_output, pricing)
            total_input += verify_input
            total_output += verify_output
            cost = round(extraction_cost + figure_verify_cost, 6)
            return PhaseEstimate(
                input_tokens=total_input,
                output_tokens=total_output,
                api_calls=num_api_calls,
                cost_usd=cost
            )

    # Calculate cost
    cost = calculate_cost(total_input, total_output, pricing)
    
    return PhaseEstimate(
        input_tokens=total_input,
        output_tokens=total_output,
        api_calls=num_api_calls,
        cost_usd=cost
    )


def estimate_schematiq_cost(
    documents: List[str],
    query: str,
    batch_size: int = 1,
    retrieval_k: int = 15,
    schema_creation_provider: str = "gemini",
    schema_creation_model: str = ModelNames.DEFAULT_SCHEMA_CREATION,
    schema_creation_max_output_tokens: int = 8192,
    value_extraction_provider: str = "gemini",
    value_extraction_model: str = ModelNames.DEFAULT_VALUE_EXTRACTION,
    value_extraction_max_output_tokens: int = 8192,
    initial_schema_columns: int = 0,
    estimated_columns: int = 10,
    skip_value_extraction: bool = False,
    has_retriever: bool = True,
    initial_schema_tokens: Optional[int] = None,
    document_token_counts: Optional[List[int]] = None,
    enable_figure_extraction: bool = False,
    figure_counts: Optional[List[int]] = None,
    num_pdf_documents: int = 0,
    include_caption_verification: bool = False,
    caption_verification_provider: str = "gemini",
    caption_verification_model: str = ModelNames.DEFAULT_VALUE_EXTRACTION,
    batch_strategy: str = "fixed",
    schema_context_window: Optional[int] = None,
    max_units_per_document: Optional[int] = None,
) -> CostEstimateResult:
    """
    Estimate total cost for running ScheMatiQ pipeline.
    
    Args:
        documents: List of document contents
        query: The schema discovery query
        batch_size: Documents per batch in schema discovery
        retrieval_k: Number of passages to retrieve per extraction
        schema_creation_provider: LLM provider for schema discovery
        schema_creation_model: Model for schema discovery
        schema_creation_max_output_tokens: Max output tokens for schema discovery
        value_extraction_provider: LLM provider for value extraction
        value_extraction_model: Model for value extraction
        value_extraction_max_output_tokens: Max output tokens for value extraction
        initial_schema_columns: Number of columns in initial schema (if any)
        estimated_columns: Estimated number of columns to discover
        skip_value_extraction: Whether value extraction will be skipped
        
    Returns:
        CostEstimateResult with detailed breakdown
    """
    result = CostEstimateResult()
    warnings = []
    
    # Document statistics
    if documents or document_token_counts:
        total_tokens, avg_tokens, max_tokens = count_tokens_in_documents(
            documents,
            token_counts=document_token_counts
        )
        result.document_stats = {
            "num_documents": len(document_token_counts) if document_token_counts is not None else len(documents),
            "total_tokens": total_tokens,
            "avg_tokens_per_document": avg_tokens,
            "max_tokens_in_document": max_tokens
        }
        
        # Check for context window issues
        schema_pricing = get_model_pricing(schema_creation_provider, schema_creation_model)
        value_pricing = get_model_pricing(value_extraction_provider, value_extraction_model)
        
        schema_context = schema_pricing.get("context_window", 8192)
        value_context = value_pricing.get("context_window", 8192)
        
        if max_tokens > schema_context * 0.8:
            warnings.append(
                f"Largest document ({max_tokens:,} tokens) may exceed {schema_creation_model} "
                f"context window ({schema_context:,} tokens). Consider splitting large documents."
            )
        
        if (batch_strategy or "fixed").lower() == "fixed" and avg_tokens * batch_size > schema_context * 0.7:
            warnings.append(
                f"Batch size {batch_size} with avg document size ({avg_tokens:,} tokens) "
                f"may exceed context window. Consider reducing batch size."
            )
    else:
        result.document_stats = {
            "num_documents": 0,
            "total_tokens": 0,
            "avg_tokens_per_document": 0,
            "max_tokens_in_document": 0
        }
        warnings.append("No documents provided - cost estimate is for schema discovery from query only.")
    
    # Estimate schema discovery phase
    result.schema_discovery = estimate_schema_discovery_cost(
        documents=documents,
        batch_size=batch_size,
        max_output_tokens=schema_creation_max_output_tokens,
        provider=schema_creation_provider,
        model=schema_creation_model,
        initial_schema_columns=initial_schema_columns,
        retrieval_k=retrieval_k,
        has_retriever=has_retriever,
        query=query,
        initial_schema_tokens=initial_schema_tokens,
        document_token_counts=document_token_counts,
        batch_strategy=batch_strategy,
        schema_context_window=schema_context_window,
    )
    
    # Estimate value extraction phase
    # Use estimated_columns if no initial schema, otherwise use initial + some new columns
    num_columns = initial_schema_columns + estimated_columns if initial_schema_columns == 0 else initial_schema_columns + 5
    
    result.value_extraction = estimate_value_extraction_cost(
        documents=documents,
        num_columns=num_columns,
        retrieval_k=retrieval_k,
        max_output_tokens=value_extraction_max_output_tokens,
        provider=value_extraction_provider,
        model=value_extraction_model,
        skip_value_extraction=skip_value_extraction,
        has_observation_units=True,  # Most schemas use observation units
        query=query,
        column_def_tokens=initial_schema_tokens,
        document_token_counts=document_token_counts,
        use_retriever=has_retriever and not _is_value_extraction_retriever_disabled(),
        enable_figure_extraction=enable_figure_extraction,
        figure_counts=figure_counts,
        num_pdf_documents=num_pdf_documents,
        include_caption_verification=include_caption_verification,
        caption_verification_provider=caption_verification_provider,
        caption_verification_model=caption_verification_model,
        max_units_per_document=max_units_per_document,
    )
    
    # Calculate totals
    result.total_input_tokens = result.schema_discovery.input_tokens + result.value_extraction.input_tokens
    result.total_output_tokens = result.schema_discovery.output_tokens + result.value_extraction.output_tokens
    result.total_api_calls = result.schema_discovery.api_calls + result.value_extraction.api_calls
    result.total_cost_usd = round(result.schema_discovery.cost_usd + result.value_extraction.cost_usd, 6)
    
    # Add cost-related warnings
    if result.total_cost_usd > 10.0:
        warnings.append(
            f"Estimated cost (${result.total_cost_usd:.2f}) is relatively high. "
            f"Consider using a smaller/cheaper model or processing fewer documents."
        )
    
    if result.total_cost_usd == 0.0 and documents:
        warnings.append(
            "Using free tier model - no API costs, but may have rate limits."
        )
    
    result.warnings = warnings
    
    return result


def estimate_from_config(
    documents: List[str],
    config: Dict[str, Any],
    document_token_counts: Optional[List[int]] = None,
    figure_counts: Optional[List[int]] = None,
    num_pdf_documents: int = 0,
    include_caption_verification: bool = False,
    caption_verification_provider: str = "gemini",
    caption_verification_model: str = ModelNames.DEFAULT_VALUE_EXTRACTION,
    batch_strategy: str = "fixed",
    schema_context_window: Optional[int] = None,
    max_units_per_document: Optional[int] = None,
) -> CostEstimateResult:
    """
    Estimate cost from a ScheMatiQ configuration dictionary.

    This is a convenience function that extracts parameters from
    the standard ScheMatiQ config format used by the backend.
    """
    from schematiq.core.model_specs import get_model_spec

    # Extract schema creation backend config
    schema_backend = config.get("schema_creation_backend") or {}
    schema_provider = schema_backend.get("provider", "gemini")
    schema_model = schema_backend.get("model", ModelNames.DEFAULT_SCHEMA_CREATION)
    # Auto-detect max_output_tokens from model specs if not provided or None
    schema_max_tokens = schema_backend.get("max_output_tokens")
    if schema_max_tokens is None:
        schema_max_tokens = get_model_spec(schema_provider, schema_model).max_output_tokens

    # Extract value extraction backend config
    value_backend = config.get("value_extraction_backend") or {}
    value_provider = value_backend.get("provider", schema_provider)
    value_model = value_backend.get("model", schema_model)
    # Auto-detect max_output_tokens from model specs if not provided or None
    value_max_tokens = value_backend.get("max_output_tokens")
    if value_max_tokens is None:
        value_max_tokens = get_model_spec(value_provider, value_model).max_output_tokens
    
    # Extract other config
    batch_size = config.get("documents_batch_size") or 1
    batch_strategy = (config.get("batch_strategy") or "smart").lower()
    schema_context_window = (
        config.get("context_window_size")
        if "context_window_size" in config
        else schema_backend.get("context_window_size")
    )
    initial_obs_unit = config.get("initial_observation_unit")
    max_units_per_document = (
        initial_obs_unit.get("max_units_per_document")
        if isinstance(initial_obs_unit, dict) and initial_obs_unit.get("max_units_per_document") is not None
        else config.get("max_units_per_document")
    )
    retriever_config = config.get("retriever") or {}
    retrieval_k = retriever_config.get("k", 15)
    has_retriever = bool(retriever_config)  # True if retriever is configured
    skip_value_extraction = config.get("skip_value_extraction", False)
    enable_figure_extraction = bool(config.get("enable_figure_extraction", False))
    
    # Count initial schema columns if provided
    initial_schema = config.get("initial_schema") or []
    initial_columns = len(initial_schema) if initial_schema else 0
    initial_schema_tokens = _estimate_schema_tokens(initial_schema) if initial_schema else None
    
    return estimate_schematiq_cost(
        documents=documents,
        query=config.get("query", ""),
        batch_size=batch_size,
        retrieval_k=retrieval_k,
        schema_creation_provider=schema_provider,
        schema_creation_model=schema_model,
        schema_creation_max_output_tokens=schema_max_tokens,
        value_extraction_provider=value_provider,
        value_extraction_model=value_model,
        value_extraction_max_output_tokens=value_max_tokens,
        initial_schema_columns=initial_columns,
        skip_value_extraction=skip_value_extraction,
        has_retriever=has_retriever,
        initial_schema_tokens=initial_schema_tokens,
        document_token_counts=document_token_counts,
        enable_figure_extraction=enable_figure_extraction,
        figure_counts=figure_counts,
        num_pdf_documents=num_pdf_documents,
        include_caption_verification=include_caption_verification,
        caption_verification_provider=caption_verification_provider,
        caption_verification_model=caption_verification_model,
        batch_strategy=batch_strategy,
        schema_context_window=schema_context_window,
        max_units_per_document=max_units_per_document,
    )

