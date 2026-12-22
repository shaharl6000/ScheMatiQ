"""Paper processing for value extraction."""
from __future__ import annotations

import difflib
import json
import logging
import os
import mimetypes
import threading
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, Set, Callable, Optional, List, Iterator, Tuple

logger = logging.getLogger(__name__)

# What _ground_and_enforce does with an answer that has no supporting excerpt
# in the document: "flag" keeps the value and marks the cell
# ``_ungrounded: True`` so the UI and exports can show it; "drop" deletes the
# answer (the previous behavior). Override with SCHEMATIQ_UNGROUNDED_POLICY.
UNGROUNDED_POLICIES = ("flag", "drop")
DEFAULT_UNGROUNDED_POLICY = "flag"


def _ungrounded_policy_from_env() -> str:
    raw = os.getenv("SCHEMATIQ_UNGROUNDED_POLICY", DEFAULT_UNGROUNDED_POLICY).strip().lower()
    if raw not in UNGROUNDED_POLICIES:
        logger.warning(
            "Ignoring invalid SCHEMATIQ_UNGROUNDED_POLICY=%r (use flag or drop)", raw
        )
        return DEFAULT_UNGROUNDED_POLICY
    return raw


# Unit deduplication (_deduplicate_units) merges unit names whose embeddings are
# at least this similar. The default model (all-MiniLM-L6-v2) is English-only,
# so a non-English corpus (e.g. Hebrew names with titles and initials) should
# set a multilingual model and recalibrate the threshold. Override per
# PaperProcessor, or with SCHEMATIQ_UNIT_DEDUP_MODEL and
# SCHEMATIQ_UNIT_DEDUP_THRESHOLD.
DEFAULT_UNIT_DEDUP_THRESHOLD = 0.85


def _unit_dedup_model_from_env() -> Optional[str]:
    return os.getenv("SCHEMATIQ_UNIT_DEDUP_MODEL", "").strip() or None


def _unit_dedup_threshold_from_env() -> float:
    raw = os.getenv("SCHEMATIQ_UNIT_DEDUP_THRESHOLD", "").strip()
    if not raw:
        return DEFAULT_UNIT_DEDUP_THRESHOLD
    try:
        return validate_similarity_threshold(float(raw))
    except ValueError:
        logger.warning(
            "Ignoring invalid SCHEMATIQ_UNIT_DEDUP_THRESHOLD=%r (use a number in (0, 1])", raw
        )
        return DEFAULT_UNIT_DEDUP_THRESHOLD


def _validate_max_units(value: int) -> int:
    """Validate that a per-document observation-unit cap is a positive integer."""
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"max_units_per_document must be an integer >= 1, got {value!r}")
    return value


def _max_units_from_env() -> Optional[int]:
    raw = os.getenv("SCHEMATIQ_MAX_UNITS_PER_DOC", "").strip()
    if not raw:
        return None
    try:
        return _validate_max_units(int(raw))
    except ValueError:
        logger.warning(
            "Ignoring invalid SCHEMATIQ_MAX_UNITS_PER_DOC=%r (use an integer >= 1)", raw
        )
        return None


def _resolve_max_units(
    processor: Any,
    observation_unit: Optional[ObservationUnit],
) -> int:
    """Resolve effective per-document observation-unit cap.

    Priority:
    1. Explicit ``max_units_per_document`` on the PaperProcessor instance
    2. ``observation_unit.max_units_per_document`` from the schema
    3. ``SCHEMATIQ_MAX_UNITS_PER_DOC`` environment variable
    4. ``DEFAULT_MAX_UNITS_PER_DOCUMENT`` (15)
    """
    override = getattr(processor, "max_units_per_document", None)
    if isinstance(override, int) and not isinstance(override, bool):
        return _validate_max_units(override)
    schema_cap = getattr(observation_unit, "max_units_per_document", None)
    if schema_cap is not None and not isinstance(schema_cap, bool):
        try:
            return _validate_max_units(int(schema_cap))
        except (TypeError, ValueError):
            logger.warning(
                "Ignoring invalid observation_unit.max_units_per_document=%r",
                schema_cap,
            )
    env_cap = _max_units_from_env()
    if env_cap is not None:
        return env_cap
    return DEFAULT_MAX_UNITS_PER_DOCUMENT
from schematiq.core.schema import (
    Schema,
    Column,
    ObservationUnit,
    _embed,
    _numbers_conflict,
    validate_similarity_threshold,
)
from schematiq.core.thread_local import ThreadLocalAttribute
from schematiq.core.results import UnitIdentificationResult, ExtractionResult
from schematiq.value_extraction.config.messages import (
    NO_UNITS_FOUND, NO_KNOWN_UNITS, KNOWN_UNITS_EMPTY
)
from schematiq.core.llm_backends import (
    ConsecutiveFailureBreaker, LLMInterface, _is_missing_cache_error, is_outage_error,
    should_abort_run,
)
from schematiq.core.embedding_model import LazySentenceTransformersUtil

st_util = LazySentenceTransformersUtil()
from schematiq.core.llm_call_tracker import LLMCallTracker
from schematiq.core import utils
from schematiq.value_extraction.core import debug_dumps


def _count_filled_columns(values: Dict[str, Any]) -> tuple[int, int]:
    """Return (filled, empty) answer counts, ignoring ``_``-prefixed metadata.

    A column is present in the result dict even when the model answered with an
    explicit null, so counting keys overstates what was actually extracted.
    """
    filled = empty = 0
    for name, value in values.items():
        if name.startswith("_"):
            continue
        answer = value.get("answer", "") if isinstance(value, dict) else value
        if answer is not None and str(answer).strip():
            filled += 1
        else:
            empty += 1
    return filled, empty


from .llm_cache import LLMCache
from .json_parser import JSONResponseParser
from .unit_parser import UnitIdentificationParser, create_retry_prompt_addition
from ..utils.text_processing import TextProcessor
from ..utils.prompt_builder import PromptBuilder
from ..config.constants import (
    DEFAULT_MAX_UNITS_PER_DOCUMENT,
    MIN_DOCUMENT_SIZE_FOR_SNIPPETS,
    SAFETY_MARGIN_ALL_MODE,
    SAFETY_MARGIN_SINGLE_MODE,
    DISABLE_RETRIEVER,
)
from ..config.prompts import (
    SYSTEM_PROMPT_UNIT_IDENTIFICATION,
    USER_PROMPT_TMPL_UNIT_IDENTIFICATION,
    SYSTEM_PROMPT_VAL_REEXTRACT,
    build_unit_identification_system_prompt,
    build_val_with_unit_prompt,
    build_val_with_unit_retry_prompt,
)
from ..utils.schema_builder import (
    build_extraction_response_schema,
    build_unit_identification_response_schema,
)
from ..utils.reference_retrieval import ReferenceRetriever
from ..utils.reference_grounder import ReferenceGrounder
from ..utils.excerpt_grounder import ExcerptGrounder, _PreparedSource
from ..utils.unit_names import is_mostly_latin, names_contained

# Type alias for warning callback: (paper_title, warning_type, message) -> None
OnWarningCallback = Callable[[str, str, str], None]


_ELLIPSIS_MARKERS = ("...", "\u2026")
_QUOTE_CHARS = "\"'\u201c\u201d\u2018\u2019"
_LOG_EXCERPT_MAX_CHARS = 200
_LOG_EXCERPT_MAX_COUNT = 5


def _describe_ungrounded_excerpts(excerpts: List[Any]) -> Dict[str, Any]:
    """Summarize why a column's excerpts failed grounding, for the null log.

    reason is "no_excerpts" when the model gave no text excerpt at all, and
    "excerpts_not_found" when it gave excerpts but none matched the source.
    The ellipsis / quoted counts flag excerpts the model decorated with
    "..." or wrapping quotes, which the grounder does not strip.
    """
    texts = [
        str(exc.get("text", "")) if isinstance(exc, dict) else str(exc)
        for exc in excerpts or []
        if not (isinstance(exc, dict) and exc.get("type") == "figure")
    ]
    texts = [t for t in texts if t.strip()]
    stripped = [t.strip() for t in texts]
    return {
        "reason": "excerpts_not_found" if texts else "no_excerpts",
        "n_excerpts": len(texts),
        "n_ellipsis": sum(any(m in t for m in _ELLIPSIS_MARKERS) for t in texts),
        "n_quoted": sum(
            len(t) >= 2 and t[0] in _QUOTE_CHARS and t[-1] in _QUOTE_CHARS
            for t in stripped
        ),
        "texts": [
            t[:_LOG_EXCERPT_MAX_CHARS] for t in texts[:_LOG_EXCERPT_MAX_COUNT]
        ],
    }


def _chunk_list(lst: List, size: int) -> Iterator[List]:
    """Split list into chunks of given size."""
    for i in range(0, len(lst), size):
        yield lst[i : i + size]


# Default batch size for fallback column extraction
FALLBACK_BATCH_SIZE = 3

# DISABLE_RETRIEVER moved to config.constants (single source of truth, imported
# above) so prompts.py can select the matching prompt variant without a circular
# import. When True, skip retrieval and send the full document to the LLM,
# disabling chunking/passage-selection so the entire document is sent with the schema.

# External reference below this size is injected whole into each extraction
# prompt (cheap, no retrieval). Above it, the reference is indexed once and only
# the passages relevant to the current unit + columns are injected per prompt.
REFERENCE_FULL_INJECT_MAX_CHARS = 12000

# When True, use Gemini controlled generation (response_schema) for
# value extraction. Only applies when the LLM backend is Gemini.
ENABLE_CONTROLLED_GENERATION = True

# When True, attach each document's extracted figure images (see
# figures_dir on extract_values_for_paper_with_units) to every per-unit
# value-extraction call, alongside that call's own <REQUESTED_COLUMNS> —
# so cell values that only appear inside a graph (an axis label, a legend
# entry) aren't lost to a text-only prompt. Only applies when the LLM
# backend is Gemini. No-ops (same as today) when a document has no figure
# manifest, matching ExtractedFigure's "future vision-LLM step" note in
# backend/app/models/figures.py.
ENABLE_FIGURE_VISION_CONTEXT = True

# Every image pdffigures2 renders is a PNG today (figure_extraction_service.py
# invokes it with "-f", "png"); mimetypes is consulted first so a differently
# -rendered file (a future format change, a manually placed image) is still
# tagged correctly instead of silently mislabeled.
_DEFAULT_FIGURE_MIME_TYPE = "image/png"


def _build_figure_label(fig: Dict[str, Any]) -> str:
    """Build the text label sent immediately before a figure's image.

    Without this, an image reaches the model as an anonymous byte blob with
    no way to know it's "Figure 4" versus any other image in the call — an
    explicit label anchors it, e.g. "[figure_id: paper1_fig003] Figure 4:
    Fig. 4. Expression of the a2,3 sialylated...". The leading
    "[figure_id: ...]" token is a stable, model-citable identifier (see
    `figure_refs` on the response schema) distinct from the human-readable
    "Figure 4" label, which can repeat/reset per document and isn't unique.
    Degrades gracefully (never raises): missing figure_id, label, or caption
    are each just omitted rather than raising.
    """
    prefix = " ".join(
        part for part in (fig.get("figure_label"), fig.get("origin_name")) if part
    ).strip()
    caption = (fig.get("caption") or "").strip()
    if prefix and caption:
        label = f"{prefix}: {caption}"
    else:
        label = caption or prefix

    figure_id = (fig.get("figure_id") or "").strip()
    if not figure_id:
        return label
    tag = f"[figure_id: {figure_id}]"
    return f"{tag} {label}" if label else tag


# Type alias for value extracted callback: (row_name, column_name, value) -> None
OnValueExtractedCallback = Callable[[str, str, Any], None]
OnUnitRowWrittenCallback = Callable[[Dict[str, Any]], None]

# Type alias for should_stop callback: () -> bool
ShouldStopCallback = Callable[[], bool]


def _counted_llm_call(breaker, call, *args, **kwargs):
    """Make one LLM call and report its outcome to the run's failure breaker.

    A call that still fails with an outage error (timeout, 5xx, 429) after the
    backend's own retries counts toward the breaker, which raises
    LLMRunAborted once too many fail in a row; after that every call fails at
    once. Any other error means the provider answered, so it resets the count
    like a success. Errors that end the run anyway (bad key, exhausted quota)
    pass through untouched.
    """
    if breaker is None:
        return call(*args, **kwargs)
    breaker.check()
    try:
        result = call(*args, **kwargs)
    except Exception as e:
        if should_abort_run(e):
            raise
        if is_outage_error(e) and not _is_missing_cache_error(e):
            breaker.record_failure(e)
        else:
            breaker.record_success()
        raise
    breaker.record_success()
    return result


class PaperProcessor:
    """Handles value extraction from individual papers."""

    # Per-document state, kept per thread: TableBuilder may process several
    # documents at once on this one instance, and each must see only its own
    # context cache and figures.
    _active_context_cache = ThreadLocalAttribute(lambda: None)
    _active_figure_images = ThreadLocalAttribute(list)
    _active_figures_by_id = ThreadLocalAttribute(dict)
    _active_norm_captions_cache = ThreadLocalAttribute(lambda: None)
    # (system_prompt, document) for a document without a context cache, or
    # whose cache expired; see _generate. Per thread like the cache itself, or
    # a concurrent document would be sent another document's text.
    _uncached_doc_layout = ThreadLocalAttribute(lambda: None)

    def __init__(
        self,
        llm: LLMInterface,
        cache: LLMCache = None,
        retriever=None,
        on_value_extracted: Optional[OnValueExtractedCallback] = None,
        should_stop: Optional[ShouldStopCallback] = None,
        on_warning: Optional[OnWarningCallback] = None,
        reference_context: Optional[str] = None,
        ungrounded_policy: Optional[str] = None,
        unit_dedup_model: Optional[str] = None,
        unit_dedup_threshold: Optional[float] = None,
        max_units_per_document: Optional[int] = None,
    ):
        self.llm = llm
        # None = schema observation_unit.max_units_per_document, then
        # SCHEMATIQ_MAX_UNITS_PER_DOC, then DEFAULT_MAX_UNITS_PER_DOCUMENT (15).
        self.max_units_per_document = (
            _validate_max_units(max_units_per_document)
            if max_units_per_document is not None
            else None
        )
        # None = SCHEMATIQ_UNIT_DEDUP_MODEL / _THRESHOLD, then the defaults.
        self.unit_dedup_model = unit_dedup_model or _unit_dedup_model_from_env()
        self.unit_dedup_threshold = (
            validate_similarity_threshold(unit_dedup_threshold)
            if unit_dedup_threshold is not None
            else _unit_dedup_threshold_from_env()
        )
        if ungrounded_policy is not None and ungrounded_policy not in UNGROUNDED_POLICIES:
            raise ValueError(f"ungrounded_policy must be one of {UNGROUNDED_POLICIES}")
        self.ungrounded_policy = ungrounded_policy or _ungrounded_policy_from_env()
        self.cache = cache or LLMCache()
        self.retriever = retriever
        self.json_parser = JSONResponseParser()
        self.unit_parser = UnitIdentificationParser()
        self.text_processor = TextProcessor()
        # Grounds excerpts quoted from an attached reference document, which the
        # source-text grounding cannot find. Built from the full reference text,
        # before the small/large split below drops it for large references.
        self.reference_grounder = ReferenceGrounder(reference_context)
        # Small reference -> inject whole (cheap, no retrieval). Large reference ->
        # index once and retrieve per unit so we never blow the context window.
        reference_retriever = None
        if reference_context and len(reference_context) > REFERENCE_FULL_INJECT_MAX_CHARS:
            reference_retriever = ReferenceRetriever(reference_context)
            reference_context = None
        self.prompt_builder = PromptBuilder(
            reference_context=reference_context,
            reference_retriever=reference_retriever,
        )
        self.on_value_extracted = on_value_extracted
        self.should_stop = should_stop
        self.on_warning = on_warning
        # Schema evolution tracking: {column_name: {value: [list of documents]}}
        self.suggested_values: Dict[str, Dict[str, list]] = {}
        # Cache for fallback retriever (created on-demand, reused across papers)
        self._cached_fallback_retriever = None
        # Excerpt grounding for hallucination detection
        self.excerpt_grounder = ExcerptGrounder()
        # Stops the run when LLM calls keep failing (see _counted_llm_call).
        # One per PaperProcessor, i.e. per run, shared by its worker threads.
        self._llm_breaker = ConsecutiveFailureBreaker()
        # Active context cache for current document (Gemini only)
        self._active_context_cache = None
        # (system_prompt, document) when a document gets no context cache; see _generate.
        self._uncached_doc_layout = None
        # Figure images for the current document — loaded once (see
        # _load_document_figures), then attached to every per-unit call by
        # _generate() so images and <REQUESTED_COLUMNS> always travel together.
        # Each entry is (label, image_bytes, mime_type); label (e.g. "Figure 4:
        # <caption>") rides as its own text part immediately before the image.
        self._active_figure_images: List[Tuple[str, bytes, str]] = []
        # figure_id -> that figure's manifest dict, for the current document —
        # lets _attach_source_to_excerpts cheaply validate a model-cited
        # figure_refs entry against what was actually shown this run, instead
        # of trusting an arbitrary string back from the model.
        self._active_figures_by_id: Dict[str, Dict[str, Any]] = {}
        self._active_norm_captions_cache = None

    @staticmethod
    def _flatten_extracted(cleaned: Dict[str, Any]) -> Dict[str, str]:
        """Convert extracted {col: {answer, excerpts}} to {col: answer_str} for prompt context."""
        flat: Dict[str, str] = {}
        for col_name, col_val in cleaned.items():
            if col_name.startswith("_"):
                continue
            if isinstance(col_val, dict):
                ans = col_val.get("answer", "")
            else:
                ans = str(col_val)
            if ans:
                flat[col_name] = str(ans)
        return flat

    def _check_stop_requested(self) -> bool:
        """Check if stop was requested. Returns True if should stop."""
        if self.should_stop and self.should_stop():
            return True
        return False

    def _is_gemini_backend(self) -> bool:
        """Check if the LLM backend supports controlled generation."""
        return getattr(self.llm, "_provider", "") == "gemini"

    def _build_response_schema(self, columns):
        """Build (response_schema, key_map) for Gemini controlled generation.

        Returns (None, {}) when controlled generation is disabled or unavailable.
        key_map maps sanitized property names back to original column names and
        is non-empty only when column names required sanitization (e.g. hyphens).
        """
        if not ENABLE_CONTROLLED_GENERATION or not self._is_gemini_backend():
            return None, {}
        schema, key_map = build_extraction_response_schema(columns)
        if schema is not None:
            logger.info(
                "[controlled-gen] ACTIVE — %d columns, %d sanitized key(s): %s",
                len(columns),
                len(key_map),
                list(key_map.items()) if key_map else "none",
            )
        return schema, key_map

    def _unit_identification_response_schema(self):
        """Gemini response_schema for unit identification, or None.

        Controlled generation keeps the response in the unit format, so the
        model cannot answer in the value-extraction format that
        UnitIdentificationParser otherwise detects and retries.
        """
        if not ENABLE_CONTROLLED_GENERATION or not self._is_gemini_backend():
            return None
        return build_unit_identification_response_schema(
            include_passages=not DISABLE_RETRIEVER
        )

    @staticmethod
    def _remap_response_keys(parsed: dict, key_map: dict) -> dict:
        """Restore original column names in a parsed response dict.

        When controlled generation sanitized column names (e.g. "IssueCourt-1"
        → "IssueCourt_1"), the model returns sanitized keys.  This swaps them
        back to the originals before postprocessing, which expects original names.
        """
        if not key_map:
            return parsed
        return {key_map.get(k, k): v for k, v in parsed.items()}

    def _gemini_kwargs(self, thinking_budget: int = 0) -> dict:
        """Build Gemini-specific kwargs (thinking_budget). Returns empty dict for non-Gemini."""
        if not self._is_gemini_backend():
            return {}
        return {"thinking_budget": thinking_budget}

    def _create_document_cache(self, system_prompt: str, paper_text: str):
        """Create a Gemini context cache for a document. Returns cache or None."""
        if not self._is_gemini_backend():
            logger.debug("Context cache skipped: non-Gemini backend")
            return None
        if len(paper_text) < 4096:
            logger.info("Context cache skipped: document too small (%d chars < 4096)", len(paper_text))
            return None
        if not hasattr(self.llm, 'create_context_cache'):
            return None
        # The cache is deleted when the document is done; the TTL only has to outlast
        # its units. 300s did not: a stalled call runs until the request timeout
        # (SCHEMATIQ_GEMINI_TIMEOUT_S, 180s by default) before it is retried, and a
        # document can have 15 units.
        return self.llm.create_context_cache(system_prompt, paper_text, ttl_seconds=1800)

    def _delete_document_cache(self):
        """Clear per-document state: the active context cache and any loaded figure images."""
        if self._active_context_cache and hasattr(self.llm, 'delete_context_cache'):
            self.llm.delete_context_cache(self._active_context_cache)
            self._active_context_cache = None
        self._uncached_doc_layout = None
        self._active_figure_images = []
        self._active_figures_by_id = {}
        self._active_norm_captions_cache = None

    def _ground_and_enforce(
        self, cleaned: Dict[str, Any], source_text: str, context_label: str
    ) -> Dict[str, Any]:
        """Verify every answer's excerpts against source_text and null out any
        answer with zero grounded support, instead of just logging stats.

        The system prompt already requires every non-null answer to carry a
        supporting excerpt "strictly from the provided passages," but nothing
        previously checked that a claimed excerpt is real — a fabricated
        answer (with a fabricated or missing excerpt) sailed through
        unchanged. Tolerates fuzzy/paraphrased matches (grounding_status in
        "exact"/"case_insensitive"/"fuzzy"); only a column whose excerpts are
        ALL "not_found" — or which claims an answer with no excerpts at all —
        gets nulled, since that's unsupported rather than merely paraphrased.
        """
        if not source_text:
            return cleaned
        # ground_all_excerpts only stamps char_start/char_end/grounding_status
        # onto excerpts -- it never deletes an answer -- so it's safe (and
        # gives the frontend real highlighting data instead of nothing) to
        # run it unconditionally, even for units with an attached figure
        # image. Only the null-ENFORCEMENT loop below is skipped for those
        # units: an answer there may legitimately come from reading the
        # image itself (e.g. "what color appears in this figure") rather
        # than the document's text, so a missing/ungrounded excerpt can't
        # be distinguished from "vision-derived" vs "fabricated" and
        # enforcing here would null out correct answers.
        grounding_stats = self.excerpt_grounder.ground_all_excerpts(cleaned, source_text)
        # A value taken from an attached reference document is quoted from the
        # reference, not the source, so its excerpt is "not_found" above. Look
        # such excerpts up in the reference before enforcement treats the
        # answer as unsupported.
        reference_grounder = getattr(self, "reference_grounder", None)
        reference_hits = 0
        if reference_grounder is not None and reference_grounder.active:
            reference_hits = reference_grounder.ground_unmatched(cleaned)
            grounding_stats["not_found"] = grounding_stats.get("not_found", 0) - reference_hits
        if getattr(self, "_active_figure_images", None):
            return cleaned
        if grounding_stats.get("not_found", 0) > 0:
            print(
                f"📍 Excerpt grounding for {context_label}: "
                f"{grounding_stats['exact']} exact, "
                f"{grounding_stats.get('case_insensitive', 0)} case_insensitive, "
                f"{grounding_stats['fuzzy']} fuzzy, "
                f"{reference_hits} reference, "
                f"{grounding_stats['not_found']} not found"
            )

        source_normalized = " ".join(source_text.split())

        for col_name, col_data in cleaned.items():
            if col_name.startswith("_") or not isinstance(col_data, dict):
                continue
            answer = col_data.get("answer")
            if answer in (None, ""):
                continue
            excerpts = col_data.get("excerpts") or []
            statuses = {
                exc.get("grounding_status") for exc in excerpts if isinstance(exc, dict)
            }
            grounded = bool(statuses & {"exact", "case_insensitive", "fuzzy"})
            if not grounded:
                # A figure-typed excerpt (image-derived answer, matched via
                # caption fuzzy-matching rather than an attached image) has
                # no text span to ground and is skipped by ground_all_excerpts
                # entirely -- it's still legitimate support, same category as
                # the attached-figure-image carve-out above.
                grounded = any(
                    isinstance(exc, dict) and exc.get("type") == "figure"
                    for exc in excerpts
                )
            if not grounded:
                # ExcerptGrounder's fuzzy phase re-verifies a word-level match by
                # joining the matched words with single spaces and doing a plain
                # substring search back in source_text — which fails whenever the
                # real span uses different whitespace (a line-wrapped sentence, a
                # markdown table's alignment padding), even though the words
                # matched perfectly. Real extracted PDF/table text hits this
                # constantly, so re-check with whitespace collapsed on both sides
                # before concluding an excerpt is genuinely unsupported.
                grounded = any(
                    " ".join(str(exc.get("text", "")).split()) in source_normalized
                    for exc in excerpts
                    if isinstance(exc, dict) and exc.get("text")
                )
            if not grounded:
                diag = _describe_ungrounded_excerpts(excerpts)
                flag = getattr(self, "ungrounded_policy", DEFAULT_UNGROUNDED_POLICY) == "flag"
                logger.warning(
                    "[%s] %s ungrounded answer for column %r "
                    "(no excerpt found in source text): %r "
                    "[reason=%s n_excerpts=%d n_ellipsis=%d n_quoted=%d]",
                    context_label, "Flagging" if flag else "Nulling", col_name, answer,
                    diag["reason"], diag["n_excerpts"],
                    diag["n_ellipsis"], diag["n_quoted"],
                )
                # Excerpt text is document content, so it stays at DEBUG
                # (CWE-532). Enable with LOG_LEVEL=DEBUG for run analysis.
                logger.debug(
                    "[%s] Ungrounded excerpts for column %r: %r",
                    context_label, col_name, diag["texts"],
                )
                # The excerpts are dropped either way: none of them is in the
                # source, so there is nothing to highlight.
                col_data["excerpts"] = []
                if flag:
                    col_data["_ungrounded"] = True
                else:
                    col_data["answer"] = None

        return cleaned

    def _load_document_figures(self, figures_dir: Optional[Path]) -> None:
        """Load every figure image for the current document into self._active_figure_images.

        Called once per document (alongside _create_document_cache), not once
        per unit/column — I/O happens exactly once. _generate() then attaches
        this same set of images to every per-unit call for this document, so
        an image is never sent to the model except alongside the specific
        <REQUESTED_COLUMNS> it's meant to help fill. No relevance filtering:
        every figure in the manifest is loaded, matching "read all figures
        once" rather than pre-guessing which ones might matter.

        Best-effort and silent: a missing manifest, a disabled flag, a
        non-Gemini backend, or a bad image file all just leave
        self._active_figure_images empty, degrading to today's text-only
        behavior exactly like figure_extraction_service.py degrades to "no
        figures extracted" on its own failures.

        Thread-safe: _active_figure_images and _active_figures_by_id (and
        _active_context_cache) are per-thread attributes (ThreadLocalAttribute),
        so documents processed concurrently on this one PaperProcessor do not
        see each other's figures or cache. Each document must still be handled
        from start to end on a single thread.
        """
        self._active_figure_images = []
        self._active_figures_by_id = {}
        self._active_norm_captions_cache = None
        if not ENABLE_FIGURE_VISION_CONTEXT:
            return
        if not figures_dir:
            logger.debug("Figure image loading skipped: no figures_dir given")
            return
        if not self._is_gemini_backend():
            logger.debug("Figure image loading skipped: non-Gemini backend")
            return

        manifest_path = figures_dir / "manifest.json"
        if not manifest_path.is_file():
            logger.debug("Figure image loading skipped: no manifest at %s", manifest_path)
            return

        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except Exception as e:
            logger.warning("Failed to read figure manifest %s: %s", manifest_path, e)
            return

        images: List[Tuple[str, bytes, str]] = []
        attached_ids: Set[str] = set()
        figures_by_id: Dict[str, Dict[str, Any]] = {}
        for fig in manifest.get("figures", []):
            image_filename = fig.get("image_filename")
            if not image_filename:
                continue
            image_path = figures_dir / image_filename
            try:
                image_bytes = image_path.read_bytes()
            except Exception as e:
                logger.warning("Failed to read figure image %s: %s", image_path, e)
                continue
            mime_type = mimetypes.guess_type(image_filename)[0] or _DEFAULT_FIGURE_MIME_TYPE
            label = _build_figure_label(fig)
            images.append((label, image_bytes, mime_type))
            fig_id = fig.get("figure_id")
            if fig_id:
                attached_ids.add(fig_id)
                # Only a figure whose image was actually attached this run is a
                # valid citation target — matches what the model was actually
                # shown, so _attach_source_to_excerpts can't accept a citation
                # for a figure the model never saw.
                figures_by_id[fig_id] = fig

        if not images:
            return

        self._active_figure_images = images
        self._active_figures_by_id = figures_by_id
        self._active_norm_captions_cache = (
            figures_by_id,
            len(figures_by_id),
            [
                (fid, norm_cap, _PreparedSource(norm_cap))
                for fid, f in figures_by_id.items()
                if (norm_cap := " ".join((f.get("caption") or "").split()))
            ],
        )
        logger.debug(
            "Loaded %d figure image(s) for document context (%s)",
            len(images), manifest_path,
        )

        # Audit trail only — records that this figure's image was shown to the
        # model on this run (which model, when). Not a substitute description:
        # extraction always reads the real image via self._active_figure_images,
        # never this marker.
        now_iso = datetime.now().isoformat()
        model_name = getattr(self.llm, "model", None)
        for fig in manifest.get("figures", []):
            if fig.get("figure_id") in attached_ids:
                fig["vision_model"] = model_name
                fig["vision_extracted_at"] = now_iso
        try:
            manifest_path.write_text(
                json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8",
            )
        except Exception as e:
            logger.warning("Failed to write figure attach audit trail %s: %s", manifest_path, e)

    def _generate(self, prompt, **kwargs) -> str:
        """Generate using context cache if available, otherwise regular generate.

        When context caching is active the LLM backend strips system messages
        (they are baked into the cache).  However, per-unit extraction uses a
        unit-specific system prompt that differs from the cached one.  We
        therefore prepend any system message content to the first user message
        so the unit-level instructions still reach the model.

        Attaches self._active_figure_images (if any were loaded for the
        current document) to this call, unless the caller already specified
        its own images= — so every column-extraction call automatically sees
        the document's figures alongside its <REQUESTED_COLUMNS>.
        """
        if self._active_figure_images:
            kwargs.setdefault("images", self._active_figure_images)
        if self._active_context_cache and hasattr(self.llm, 'generate_with_cache'):
            cache = self._active_context_cache
            cached_prompt = self._inline_system_into_first_user(prompt) if isinstance(prompt, list) else prompt
            try:
                return _counted_llm_call(
                    getattr(self, "_llm_breaker", None),
                    self.llm.generate_with_cache, cached_prompt, cache, **kwargs,
                )
            except Exception as e:
                if not _is_missing_cache_error(e):
                    raise
                # The cache expired, e.g. while a slow call was retried. Go on
                # without it for the rest of this document, through the uncached
                # path below (the document is in _uncached_doc_layout), instead
                # of losing the document's units.
                logger.warning(
                    "Context cache %s is gone; continuing this document without it",
                    getattr(cache, "name", "?"),
                )
                self._active_context_cache = None
                # Best-effort cleanup still runs, so the cache's bookkeeping is
                # released and its storage counted, as _delete_document_cache
                # would have done.
                if hasattr(self.llm, 'delete_context_cache'):
                    self.llm.delete_context_cache(cache)
        layout = getattr(self, "_uncached_doc_layout", None)
        if layout and isinstance(prompt, list):
            # A document too small for a context cache gets the same layout a
            # cached one does: the unit-neutral rules as system instruction,
            # the document, then the per-call prompt (which repeats the rules
            # for this unit and the document). #547 found the second copy helps.
            cache_system_prompt, document_text = layout
            prompt = (
                [{"role": "system", "content": cache_system_prompt},
                 {"role": "user", "content": document_text}]
                + self._inline_system_into_first_user(prompt)
            )
        return _counted_llm_call(
            getattr(self, "_llm_breaker", None), self.llm.generate, prompt, **kwargs,
        )

    @staticmethod
    def _inline_system_into_first_user(prompt: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Move system messages into the first user message (cached-path layout)."""
        system_parts = [m["content"] for m in prompt if m.get("role") == "system"]
        if not system_parts:
            return prompt
        system_text = "\n\n".join(system_parts)
        new_prompt = []
        injected = False
        for m in prompt:
            if m.get("role") == "system":
                continue
            if not injected and m.get("role") == "user":
                new_prompt.append({**m, "content": f"{system_text}\n\n{m['content']}"})
                injected = True
            else:
                new_prompt.append(m)
        return new_prompt

    def _track_unmatched_values(
        self, unmatched: Dict[str, list], document_name: str = None
    ):
        """Track unmatched values for schema evolution suggestions.

        Locked: documents processed in parallel all add to the same dict.
        """
        lock = self.__dict__.setdefault("_suggested_values_lock", threading.Lock())
        with lock:
            for col_name, values in unmatched.items():
                if col_name not in self.suggested_values:
                    self.suggested_values[col_name] = {}
                for value in values:
                    if value not in self.suggested_values[col_name]:
                        self.suggested_values[col_name][value] = []
                    if (
                        document_name
                        and document_name not in self.suggested_values[col_name][value]
                    ):
                        self.suggested_values[col_name][value].append(document_name)

    def get_suggested_values(self, threshold: int = 2) -> Dict[str, Dict[str, Any]]:
        """
        Return values that appear in threshold+ documents.

        Returns:
            Dict mapping column_name to dict of {value: {"count": N, "documents": [...]}}
        """
        result = {}
        for col_name, values in self.suggested_values.items():
            qualified_values = {}
            for value, documents in values.items():
                count = len(documents)
                if count >= threshold:
                    qualified_values[value] = {"count": count, "documents": documents}
            if qualified_values:
                result[col_name] = qualified_values
        return result

    def get_all_suggested_values(self) -> Dict[str, Dict[str, Any]]:
        """Return all suggested values with their document counts (regardless of threshold)."""
        result = {}
        for col_name, values in self.suggested_values.items():
            result[col_name] = {
                value: {"count": len(documents), "documents": documents}
                for value, documents in values.items()
            }
        return result

    def _notify_value_extracted(self, row_name: str, column_name: str, value: Any):
        """Call the on_value_extracted callback if set."""
        print(
            f"🔔 _notify_value_extracted called: row={row_name}, col={column_name}, callback={'set' if self.on_value_extracted else 'NOT SET'}"
        )
        if self.on_value_extracted:
            try:
                self.on_value_extracted(row_name, column_name, value)
            except Exception as e:
                print(f"⚠️  Callback error for {column_name}: {e}")
        else:
            print(
                "⚠️  on_value_extracted callback is NOT SET - cell streaming disabled"
            )

    def _match_excerpt_to_figure_caption(self, excerpt_text: str) -> Optional[str]:
        """Return the figure_id whose caption this text excerpt best fuzzy-matches, or None.

        Catches the common case where the model quotes a figure's caption
        back as a normal text excerpt instead of citing it via figure_refs
        (observed in practice: the model quoted "...POE production..." for
        an answer whose figure caption actually reads "...PGE
        production..." — a text-layer artifact, not a paraphrase, so exact
        matching alone would miss it). Reuses self.excerpt_grounder's
        exact -> case-insensitive -> fuzzy-sliding-window matching (same
        0.6 threshold already established for grounding decisions
        elsewhere) as the candidate gate, called with whichever of
        {excerpt, caption} is longer as the "source text" being searched
        within — a caption can span multiple sub-panels ("a, ... b, ...")
        and be much longer than the quoted fragment.

        Documents can have several figures with similar/overlapping-vocabulary
        captions (e.g. multiple bar charts), where more than one clears the
        0.6 gate. Picking the *first* one to clear it (in manifest/page
        order) previously meant an unrelated excerpt could get attached to
        the wrong figure whenever a less-similar caption happened to appear
        earlier in the document than the true match. Every candidate that
        clears the gate is now scored with a whole-string similarity ratio
        (difflib.SequenceMatcher) and the highest-scoring one wins; ties keep
        the earliest (manifest order), same as before.

        Both strings are whitespace-normalized (collapsed to single spaces)
        before matching. Verified against a real extracted caption: Docling
        renders captions with stray double-spaces (PDF justification
        artifacts, e.g. "Fig.  1 a, Stimulation  by  SEM...") that the model
        doesn't reproduce when quoting them back. ground_excerpt's fuzzy
        phase re-verifies its own word-level match with `" ".join(...)`
        (single-spaced) against the *original* (unnormalized) source_text —
        so without this normalization, a real caption's double-spaces make
        that re-verification's `.find()` fail and the whole match silently
        reports "not_found" even though the excerpt and caption agree word
        for word. Confirmed empirically before writing this.
        """
        figures_by_id = getattr(self, "_active_figures_by_id", None) or {}
        if not figures_by_id:
            return None

        cache_entry = getattr(self, "_active_norm_captions_cache", None)
        if (
            isinstance(cache_entry, tuple)
            and len(cache_entry) == 3
            and cache_entry[0] is figures_by_id
            and cache_entry[1] == len(figures_by_id)
        ):
            prepared_captions = cache_entry[2]
        else:
            prepared_captions = [
                (fid, norm_cap, _PreparedSource(norm_cap))
                for fid, f in figures_by_id.items()
                if (norm_cap := " ".join((f.get("caption") or "").split()))
            ]
            try:
                self._active_norm_captions_cache = (
                    figures_by_id,
                    len(figures_by_id),
                    prepared_captions,
                )
            except AttributeError:
                pass

        if not prepared_captions:
            return None

        norm_excerpt = " ".join(excerpt_text.split())
        prepared_excerpt: Optional[_PreparedSource] = None
        best_figure_id: Optional[str] = None
        best_score = -1.0
        for figure_id, norm_caption, prepared_caption in prepared_captions:
            if len(norm_excerpt) <= len(norm_caption):
                _, _, status = self.excerpt_grounder.ground_excerpt(
                    norm_excerpt,
                    norm_caption,
                    source_lower=prepared_caption.source_lower,
                    _prepared=prepared_caption,
                )
            else:
                if prepared_excerpt is None:
                    prepared_excerpt = _PreparedSource(norm_excerpt)
                _, _, status = self.excerpt_grounder.ground_excerpt(
                    norm_caption,
                    norm_excerpt,
                    source_lower=prepared_excerpt.source_lower,
                    _prepared=prepared_excerpt,
                )
            if status == "not_found":
                continue
            score = difflib.SequenceMatcher(None, norm_excerpt, norm_caption).ratio()
            if score > best_score:
                best_score = score
                best_figure_id = figure_id
        return best_figure_id

    def _attach_source_to_excerpts(
        self, data: Dict[str, Any], source_filename: str
    ) -> Dict[str, Any]:
        """Attach source filename to each excerpt in the extracted data.

        Converts plain excerpt strings to objects with source info:
        {"text": "excerpt text", "source": "filename.txt"} — unless the
        excerpt text itself fuzzy-matches one of this call's figure
        captions (see _match_excerpt_to_figure_caption), in which case it
        becomes a figure-typed excerpt instead, same as an explicit
        figure_refs citation.

        Also consumes each column's `figure_refs` (a list of figure_id
        strings the model cited, from the response schema — see
        schema_builder.build_extraction_response_schema): a cited figure_id
        that matches self._active_figures_by_id (i.e. a figure actually
        attached to this call, not an arbitrary string) becomes its own
        figure-typed excerpt entry, {"type": "figure", "figure_id": ...,
        "source": source_filename, "caption": ..., "image_filename": ...}.
        An unresolvable/hallucinated figure_id is dropped rather than stored
        — same "don't show an unverifiable citation" default as text
        grounding. `figure_refs` itself is consumed here and not carried
        into the stored cell (the resulting figure excerpts are the
        durable record).

        The two routes are NOT run as independent, equally-trusted signals:
        figure_refs is the model's own explicit self-report, so when a
        column has at least one resolved figure_refs entry, the caption-match
        fallback is skipped entirely for that column's text excerpts. The
        fallback exists specifically to cover columns where the model didn't
        cite a figure explicitly at all (see _match_excerpt_to_figure_caption)
        — letting it also run on columns that already have a trustworthy
        explicit citation only risked a second, independently-guessed (and
        possibly wrong) figure competing with or contaminating that citation.
        """
        figures_by_id = getattr(self, "_active_figures_by_id", None) or {}
        for col_name, col_value in data.items():
            if not isinstance(col_value, dict) or "excerpts" not in col_value:
                continue
            excerpts = col_value.get("excerpts", [])

            # Resolve the explicit citation first so we know whether the
            # caption-match fallback should even run for this column.
            figure_refs = col_value.pop("figure_refs", None) or []
            resolved_refs = []
            for figure_id in figure_refs:
                fig = figures_by_id.get(figure_id)
                if not fig:
                    continue
                resolved_refs.append({
                    "type": "figure",
                    "figure_id": figure_id,
                    "source": source_filename,
                    "caption": fig.get("caption"),
                    "image_filename": fig.get("image_filename"),
                })
            allow_caption_fallback = not resolved_refs

            def _wrap(exc, _allow_fallback: bool = allow_caption_fallback):
                if not isinstance(exc, str):
                    return exc
                matched_figure_id = (
                    self._match_excerpt_to_figure_caption(exc)
                    if figures_by_id and _allow_fallback
                    else None
                )
                if matched_figure_id:
                    fig = figures_by_id[matched_figure_id]
                    return {
                        "type": "figure",
                        "figure_id": matched_figure_id,
                        "source": source_filename,
                        "caption": fig.get("caption"),
                        "image_filename": fig.get("image_filename"),
                    }
                return {"text": exc, "source": source_filename}

            col_value["excerpts"] = [_wrap(exc) for exc in excerpts] + resolved_refs

            # Dedup figure-typed entries by figure_id (kept as a safety net;
            # with the fallback now mutually exclusive with figure_refs per
            # column, there's rarely anything left to dedup). Keep text
            # excerpts and first-seen order as-is.
            seen_figure_ids = set()
            deduped = []
            for exc in col_value["excerpts"]:
                if isinstance(exc, dict) and exc.get("type") == "figure":
                    fid = exc.get("figure_id")
                    if fid in seen_figure_ids:
                        continue
                    seen_figure_ids.add(fid)
                deduped.append(exc)
            col_value["excerpts"] = deduped
        return data

    def _should_skip_truncation(self) -> bool:
        """Check if this LLM supports long context and should skip truncation."""
        # Global override: when retriever is disabled, also skip truncation
        if DISABLE_RETRIEVER:
            return True

        # Check for Gemini or other long-context models
        model_name = getattr(self.llm, "model", "").lower()
        provider = getattr(self.llm, "__class__", None)

        # Skip truncation for Gemini models or models with "long" in the name
        if provider and "gemini" in provider.__name__.lower():
            return True
        if "gemini" in model_name or "long" in model_name:
            return True

        # Check if no retriever is used (indicating long context mode)
        if self.retriever is None:
            return True

        return False

    def _create_fallback_retriever(self):
        """Create a default retriever for fallback when in long context mode."""
        try:
            # Use default retriever configuration for fallback
            fallback_config = {
                "type": "embedding",
                "model_name": "all-MiniLM-L6-v2",  # Fast, lightweight model
                "k": 8,  # Default retrieval count
                "passage_words": 128,
                "batch_size": 32,
                "enable_dynamic_k": True,
                "dynamic_k_threshold": 0.65,
                "dynamic_k_minimum": 2,
            }
            return utils.build_retriever(fallback_config)
        except Exception as e:
            print(f"⚠️  Failed to create fallback retriever: {e}")
            return None

    def _batch_column_attempt(
        self,
        columns: List[Column],
        retriever,
        paper_text: str,
        schema: Schema,
        paper_title: str,
        base_k: int = 8,
        already_extracted: Dict[str, str] | None = None,
        system_prompt_override: Optional[str] = None,
        reference_query: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Extract multiple columns in a single LLM call with combined retrieval.

        Args:
            columns: List of columns to extract together (2-4 columns typically)
            retriever: Retriever to use (can be None for snippet fallback)
            paper_text: Full paper text
            schema: Schema containing query
            paper_title: Paper title for logging
            base_k: Base retrieval k, will be scaled by batch size
            already_extracted: Flat {col_name: answer} of values already filled,
                passed as context to prevent hallucinating dependent columns.

        Returns:
            Dict mapping column names to their extracted values
        """
        batch_size = len(columns)
        if batch_size == 0:
            return {}

        # Scale k by batch size (more columns = need more passages), cap at 15
        scaled_k = min(base_k * batch_size, 15)

        # Prepare text based on retriever availability
        if DISABLE_RETRIEVER:
            eff = paper_text
        elif retriever is not None:
            try:
                # Combined retrieval query for all columns in batch
                retrieval_query = self.text_processor.build_retrieval_query(
                    schema, columns
                )
                passages = retriever.query([paper_text], retrieval_query, k=scaled_k)
                if passages:
                    eff = "\n\n--- RELEVANT PASSAGE ---\n\n".join(passages)
                else:
                    eff = paper_text
            except Exception as e:
                print(f"⚠️  Batch retrieval failed: {e}, using full text")
                eff = paper_text
        else:
            # Fallback: combine keywords from all columns for heuristic snippets
            all_keywords = []
            for col in columns:
                all_keywords.extend(self.text_processor.keywords_for_column(col))
            eff = self.text_processor.heuristic_snippets(paper_text, all_keywords)

        # Build LLM call with all columns (using "all" mode for batch)
        msgs = self.prompt_builder.build_val_messages(
            schema.query,
            paper_title,
            eff,
            [col.to_dict() for col in columns],
            mode="all",
            strict=True,  # strict for fallback
            already_extracted=already_extracted,
            reference_query=reference_query,
        )
        if system_prompt_override:
            msgs[0]["content"] = system_prompt_override

        # Skip truncation for long context models
        should_truncate = not self._should_skip_truncation()
        max_ctx = getattr(self.llm, "context_window_size", None) or 8192
        trimmed = utils.fit_prompt(
            msgs,
            truncate=should_truncate,
            max_new=512,
            safety_margins=SAFETY_MARGIN_ALL_MODE,
            context_window_size=max_ctx,
        )
        resp_schema, key_map = self._build_response_schema(columns)
        raw = self._generate(
            trimmed,
            temperature=0,
            response_schema=resp_schema,
            **self._gemini_kwargs(thinking_budget=0),
        )
        # Check stop immediately after LLM call returns
        if self._check_stop_requested():
            print("🛑 Stop requested after batch LLM call, returning empty")
            return {}

        try:
            parsed = self._remap_response_keys(self.json_parser.parse_response(raw), key_map)
            requested = [c.name for c in columns]
            # Build allowed_values dict for postprocessing
            column_allowed_values = {
                c.name: c.allowed_values for c in columns if c.allowed_values
            }
            cleaned, unmatched = self.json_parser.postprocess(
                parsed, requested, column_allowed_values
            )

            # Track unmatched values for schema evolution
            self._track_unmatched_values(unmatched, paper_title)

            debug_dumps.dump_llm_call(
                pass_name="pass3_batch_fallback",
                paper_title=paper_title,
                batch_idx=0,
                columns_requested=requested,
                prompt_msgs=msgs,
                raw_response=raw,
                parsed=parsed,
                cleaned=cleaned,
                already_extracted=already_extracted,
            )

            return cleaned
        except Exception:
            logger.exception(
                "Batch parse failure for columns %s", [c.name for c in columns]
            )
            return {}

    def _retry_missing_columns(
        self,
        cleaned: Dict[str, Any],
        schema: Schema,
        paper_title: str,
        paper_text: str,
        effective_text: str,
        max_new_tokens: int,
        retrieval_k: int = 8,
        row_name: Optional[str] = None,
        system_prompt_override: Optional[str] = None,
        strict_system_prompt_override: Optional[str] = None,
        reference_query: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Shared retry logic for passes 2-4 (reordered → batch fallback → snippet).

        Mutates and returns *cleaned* in-place.

        Columns the LLM explicitly marked as null (confirmed empty) are stored
        in *cleaned* with ``_confirmed_empty=True`` so they are naturally
        excluded from the missing-column list in subsequent passes.

        Args:
            cleaned: Results collected so far (pass-1 output). Updated in-place.
            schema: Full schema with all columns.
            paper_title: Document title for logging.
            paper_text: Full document text (needed for retriever / snippet passes).
            effective_text: The text used in pass 1 (retrieved passages or full doc).
            max_new_tokens: Token budget for LLM calls.
            retrieval_k: Base retrieval k for fallback.
            row_name: Optional row id for streaming callbacks.
            system_prompt_override: If given, used as system prompt for the reordered
                pass instead of the default SYSTEM_PROMPT_VAL_REEXTRACT.
        """
        should_truncate = not self._should_skip_truncation()
        max_ctx = getattr(self.llm, "context_window_size", None) or 8192

        # ── Pass 2: reordered (reversed missing columns), batched ──
        # Batched like pass 1 so controlled generation is always active.
        # A single large uncontrolled call frequently produces malformed JSON,
        # causing all columns to fall through to the expensive pass-3 loop.
        missing = [c for c in schema.columns if c.name not in cleaned]
        if len(missing) >= 2:
            if self._check_stop_requested():
                return cleaned

            from schematiq.value_extraction.utils.schema_builder import (
                _MAX_COLUMNS_FOR_CONTROLLED_GENERATION,
            )
            reordered = list(reversed(missing))
            already_flat = self._flatten_extracted(cleaned)
            p2_batches = list(_chunk_list(reordered, _MAX_COLUMNS_FOR_CONTROLLED_GENERATION))
            print(
                f"↻ Reordered second pass for {len(missing)} missing "
                f"({len(p2_batches)} batch{'es' if len(p2_batches) > 1 else ''}): "
                f"{[c.name for c in missing]}"
            )
            p2_new_fills = 0
            for p2_batch_idx, p2_batch in enumerate(p2_batches):
                if self._check_stop_requested():
                    return cleaned
                reorder_msgs = self.prompt_builder.build_val_messages(
                    schema.query,
                    paper_title,
                    effective_text,
                    [c.to_dict() for c in p2_batch],
                    mode="all",
                    strict=True,
                    already_extracted=already_flat,
                    reference_query=reference_query,
                )
                reorder_msgs[0]["content"] = (
                    system_prompt_override or SYSTEM_PROMPT_VAL_REEXTRACT
                )
                trimmed_re = utils.fit_prompt(
                    reorder_msgs,
                    truncate=should_truncate,
                    max_new=max_new_tokens,
                    safety_margins=SAFETY_MARGIN_ALL_MODE,
                    context_window_size=max_ctx,
                )
                resp_schema_re, key_map_re = self._build_response_schema(p2_batch)
                raw_re = self._generate(
                    trimmed_re,
                    temperature=0,
                    response_schema=resp_schema_re,
                    **self._gemini_kwargs(thinking_budget=0),
                )
                if self._check_stop_requested():
                    return cleaned
                try:
                    parsed_re = self._remap_response_keys(
                        self.json_parser.parse_response(raw_re), key_map_re
                    )
                    reorder_allowed = {
                        c.name: c.allowed_values
                        for c in p2_batch
                        if c.allowed_values
                    }
                    cleaned_re, unmatched_re = self.json_parser.postprocess(
                        parsed_re,
                        [c.name for c in p2_batch],
                        reorder_allowed,
                    )
                    self._track_unmatched_values(unmatched_re, paper_title)
                    cleaned_re = self._attach_source_to_excerpts(
                        cleaned_re, paper_title
                    )

                    debug_dumps.dump_llm_call(
                        pass_name="pass2_reordered",
                        paper_title=paper_title,
                        batch_idx=p2_batch_idx,
                        columns_requested=[c.name for c in p2_batch],
                        prompt_msgs=reorder_msgs,
                        raw_response=raw_re,
                        parsed=parsed_re,
                        cleaned=cleaned_re,
                        already_extracted=already_flat,
                    )

                    for col_name, col_val in cleaned_re.items():
                        if col_name not in cleaned:
                            cleaned[col_name] = col_val
                            p2_new_fills += 1
                            if row_name:
                                self._notify_value_extracted(
                                    row_name, col_name, col_val
                                )
                except Exception:
                    logger.exception("Reordered pass batch %s parse failure", p2_batch_idx)

            if p2_new_fills:
                logger.info(
                    "[%s] Reordered pass filled %d more columns",
                    paper_title, p2_new_fills,
                )

        # ── Pass 3: batch fallback with retriever (expanded k) ──
        # Columns the LLM explicitly marked as null (confirmed empty) are
        # already in `cleaned`, so they naturally won't appear here.
        missing = [c for c in schema.columns if c.name not in cleaned]
        if missing:
            if self._check_stop_requested():
                return cleaned

            print(
                f"↻ Fallback per-column for {len(missing)} missing: "
                f"{[c.name for c in missing]}"
            )

            if DISABLE_RETRIEVER:
                fallback_retriever = None
            else:
                fallback_retriever = self.retriever
                if self.retriever is None:
                    if self._cached_fallback_retriever is None:
                        print("📡 Creating fallback retriever (will be cached)")
                        self._cached_fallback_retriever = (
                            self._create_fallback_retriever()
                        )
                    fallback_retriever = self._cached_fallback_retriever

            expanded_k = self.text_processor.expand_k(retrieval_k)
            still_missing = []

            already_flat = self._flatten_extracted(cleaned)
            if fallback_retriever is not None:
                for batch in _chunk_list(missing, FALLBACK_BATCH_SIZE):
                    if self._check_stop_requested():
                        return cleaned
                    print(
                        f"  📦 Batch fallback ({len(batch)} columns): "
                        f"{[c.name for c in batch]}"
                    )
                    batch_results = self._batch_column_attempt(
                        batch,
                        retriever=fallback_retriever,
                        paper_text=paper_text,
                        schema=schema,
                        paper_title=paper_title,
                        base_k=expanded_k,
                        already_extracted=already_flat,
                        system_prompt_override=strict_system_prompt_override,
                        reference_query=reference_query,
                    )
                    for col in batch:
                        col_res = batch_results.get(col.name)
                        if col_res:
                            col_res = self._attach_source_to_excerpts(
                                {col.name: col_res}, paper_title
                            ).get(col.name, col_res)
                            cleaned[col.name] = col_res
                            if row_name:
                                self._notify_value_extracted(
                                    row_name, col.name, col_res
                                )
                        else:
                            still_missing.append(col)
            else:
                still_missing = missing

            # ── Pass 4: snippet fallback ──
            if still_missing:
                if self._check_stop_requested():
                    return cleaned
                print(
                    f"  📦 Snippet fallback for {len(still_missing)} remaining: "
                    f"{[c.name for c in still_missing]}"
                )
                already_flat = self._flatten_extracted(cleaned)
                for batch in _chunk_list(still_missing, FALLBACK_BATCH_SIZE):
                    if self._check_stop_requested():
                        return cleaned
                    batch_results = self._batch_column_attempt(
                        batch,
                        retriever=None,
                        paper_text=paper_text,
                        schema=schema,
                        paper_title=paper_title,
                        base_k=expanded_k,
                        already_extracted=already_flat,
                        system_prompt_override=strict_system_prompt_override,
                        reference_query=reference_query,
                    )
                    for col in batch:
                        col_res = batch_results.get(col.name)
                        if col_res:
                            col_res = self._attach_source_to_excerpts(
                                {col.name: col_res}, paper_title
                            ).get(col.name, col_res)
                            cleaned[col.name] = col_res
                            if row_name:
                                self._notify_value_extracted(
                                    row_name, col.name, col_res
                                )

        return cleaned

    def extract_values_for_paper(
        self,
        paper_title: str,
        paper_text: str,
        schema: Schema,
        max_new_tokens: int,
        mode: str = "all",
        retrieval_k: int = 8,
        row_name: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Extract values from a single paper for the given schema.

        Args:
            row_name: If provided, used for streaming callbacks to identify the row.

        Note: Document preprocessing is handled by the retriever when configured,
        avoiding redundant preprocessing overhead.
        """
        LLMCallTracker.get_instance().set_stage("value_extraction")
        if mode == "one":
            mode = "one_by_one"

        if DISABLE_RETRIEVER:
            print(
                f"🚫 Retriever disabled → sending full document ({len(paper_text)} chars) for {paper_title}"
            )

        def _retrieve_effective_text(columns_for_query=None, k=None) -> str:
            if DISABLE_RETRIEVER or self.retriever is None:
                return paper_text
            try:
                retrieval_query = self.text_processor.build_retrieval_query(
                    schema, columns_for_query
                )
                passages = self.retriever.query(
                    [paper_text], retrieval_query, k=(k or retrieval_k)
                )
                if passages:
                    print(
                        f"📖 Retrieved {len(passages)} relevant passages for {paper_title}"
                    )
                    return "\n\n--- RELEVANT PASSAGE ---\n\n".join(passages)
                else:
                    print(
                        f"⚠️  No relevant passages found for {paper_title}, using full text"
                    )
                    return paper_text
            except Exception as e:
                print(f"⚠️  Retrieval failed for {paper_title}: {e}, using full text")
                return paper_text

        def _single_column_attempt(
            col: Column,
            strict: bool,
            k_override: int | None,
            use_snippets: bool = False,
        ) -> Dict[str, Any]:
            # prepare text
            if DISABLE_RETRIEVER:
                eff = paper_text
            elif self.retriever is not None:
                eff = _retrieve_effective_text([col], k=k_override)
            else:
                if use_snippets:
                    keywords = self.text_processor.keywords_for_column(col)
                    eff = self.text_processor.heuristic_snippets(paper_text, keywords)
                else:
                    eff = paper_text

            # Check cache first
            cache_key = self.cache.get_cache_key(eff, col.name, "one_by_one", strict)
            cached_result = self.cache.get(cache_key)
            if cached_result is not None:
                return cached_result

            msgs = self.prompt_builder.build_val_messages(
                schema.query,
                paper_title,
                eff,
                [col.to_dict()],
                mode="one_by_one",
                strict=strict,
            )
            # Skip truncation for long context models
            should_truncate = not self._should_skip_truncation()
            max_ctx = getattr(self.llm, "context_window_size", None) or 8192
            trimmed = utils.fit_prompt(
                msgs,
                truncate=should_truncate,
                max_new=max_new_tokens,
                safety_margins=SAFETY_MARGIN_SINGLE_MODE,
                context_window_size=max_ctx,
            )
            resp_schema, key_map = self._build_response_schema([col])
            raw = self._generate(
                trimmed,
                temperature=0,
                response_schema=resp_schema,
                **self._gemini_kwargs(thinking_budget=0),
            )
            # Check stop immediately after LLM call returns
            if self._check_stop_requested():
                print(
                    "🛑 Stop requested after single-column LLM call, returning empty"
                )
                return {}
            try:
                parsed = self._remap_response_keys(self.json_parser.parse_response(raw), key_map)
                # Build allowed_values dict for postprocessing
                column_allowed_values = (
                    {col.name: col.allowed_values} if col.allowed_values else {}
                )
                cleaned, unmatched = self.json_parser.postprocess(
                    parsed, [col.name], column_allowed_values
                )
                result = cleaned.get(col.name, {})

                # Track unmatched values for schema evolution
                self._track_unmatched_values(unmatched, paper_title)

                # Cache the result
                self.cache.put(cache_key, result)
                return result
            except Exception:
                logger.exception("Parse failure for column %s in %s", col.name, paper_title)
                return {}

        if mode == "all":
            from schematiq.value_extraction.utils.schema_builder import (
                _MAX_COLUMNS_FOR_CONTROLLED_GENERATION,
            )

            cleaned: Dict[str, Any] = {}
            eff = _retrieve_effective_text(list(schema.columns))
            should_truncate = not self._should_skip_truncation()
            max_ctx = getattr(self.llm, "context_window_size", None) or 8192

            all_columns = list(schema.columns)
            col_batches = list(
                _chunk_list(all_columns, _MAX_COLUMNS_FOR_CONTROLLED_GENERATION)
            )
            if len(col_batches) > 1:
                logger.info(
                    "[extract_values_for_paper] %d columns → %d batches of ≤%d for %r",
                    len(all_columns),
                    len(col_batches),
                    _MAX_COLUMNS_FOR_CONTROLLED_GENERATION,
                    paper_title,
                )

            for batch_idx, col_batch in enumerate(col_batches):
                if self._check_stop_requested():
                    print(
                        "🛑 Stop requested during all-mode batches, returning partial results"
                    )
                    return cleaned

                msgs = self.prompt_builder.build_val_messages(
                    schema.query,
                    paper_title,
                    eff,
                    [c.to_dict() for c in col_batch],
                    mode="all",
                    strict=False,
                )
                trimmed = utils.fit_prompt(
                    msgs,
                    truncate=should_truncate,
                    max_new=max_new_tokens,
                    safety_margins=SAFETY_MARGIN_ALL_MODE,
                    context_window_size=max_ctx,
                )
                resp_schema, key_map = self._build_response_schema(col_batch)
                raw = self._generate(
                    trimmed,
                    temperature=0,
                    response_schema=resp_schema,
                    **self._gemini_kwargs(thinking_budget=0),
                )
                if self._check_stop_requested():
                    print(
                        "🛑 Stop requested after all-mode LLM call, returning partial results"
                    )
                    return cleaned
                try:
                    parsed = self._remap_response_keys(
                        self.json_parser.parse_response(raw), key_map
                    )
                except Exception:
                    logger.exception(
                        "Parse failure for %s (batch %s/%s)",
                        paper_title, batch_idx + 1, len(col_batches),
                    )
                    parsed = {}

                requested = [c.name for c in col_batch]
                column_allowed_values = {
                    c.name: c.allowed_values
                    for c in col_batch
                    if c.allowed_values
                }
                batch_cleaned, unmatched = self.json_parser.postprocess(
                    parsed, requested, column_allowed_values
                )
                self._track_unmatched_values(unmatched, paper_title)
                batch_cleaned = self._attach_source_to_excerpts(
                    batch_cleaned, paper_title
                )

                debug_dumps.dump_llm_call(
                    pass_name="pass1_paper",
                    paper_title=paper_title,
                    batch_idx=batch_idx,
                    columns_requested=requested,
                    prompt_msgs=msgs,
                    raw_response=raw,
                    parsed=parsed,
                    cleaned=batch_cleaned,
                )

                cleaned.update(batch_cleaned)

                if row_name:
                    for col_name, col_value in batch_cleaned.items():
                        self._notify_value_extracted(row_name, col_name, col_value)

            # Passes 2-4: reordered → batch fallback → snippet fallback
            self._retry_missing_columns(
                cleaned,
                schema=schema,
                paper_title=paper_title,
                paper_text=paper_text,
                effective_text=eff,
                max_new_tokens=max_new_tokens,
                retrieval_k=retrieval_k,
                row_name=row_name,
            )

            # Excerpt grounding: verify excerpts against source text, and null
            # out any answer that isn't actually supported by one.
            cleaned = self._ground_and_enforce(cleaned, paper_text, paper_title)

            return cleaned

        # mode == "one_by_one" with optimized fallback logic
        row: Dict[str, Any] = {}
        print(
            f"🔍 Processing {len(schema.columns)} columns one-by-one: {[c.name for c in schema.columns]}"
        )
        for col in schema.columns:
            # Check for stop request before each column extraction
            if self._check_stop_requested():
                print(
                    "🛑 Stop requested during column extraction, returning partial results"
                )
                return row

            col_value = None
            print(f"  → Extracting column: {col.name}")

            # Attempt 1: normal rules, per-column retrieval
            first = _single_column_attempt(
                col, strict=False, k_override=None, use_snippets=False
            )

            if first and first.get("answer", "").strip():
                col_value = first
            elif not DISABLE_RETRIEVER and self.retriever is not None:
                # Check for stop before attempt 2
                if self._check_stop_requested():
                    print(
                        "🛑 Stop requested before fallback attempt, returning partial results"
                    )
                    return row
                # Attempt 2: Only try expanded retrieval if we have a retriever and got empty result
                expanded_k = self.text_processor.expand_k(retrieval_k)
                second = _single_column_attempt(
                    col, strict=True, k_override=expanded_k, use_snippets=False
                )
                if second and second.get("answer", "").strip():
                    col_value = second

            # Attempt 3: Only if previous attempts truly failed and we have substantial text
            if col_value is None and len(paper_text) > MIN_DOCUMENT_SIZE_FOR_SNIPPETS:
                # Check for stop before attempt 3
                if self._check_stop_requested():
                    print(
                        "🛑 Stop requested before snippet attempt, returning partial results"
                    )
                    return row
                third = _single_column_attempt(
                    col, strict=True, k_override=None, use_snippets=True
                )
                if third and third.get("answer", "").strip():
                    col_value = third

            # Store value and notify callback
            if col_value:
                # Attach source filename to excerpts
                col_value = self._attach_source_to_excerpts(
                    {col.name: col_value}, paper_title
                ).get(col.name, col_value)
                row[col.name] = col_value
                print(
                    f"    ✓ Found value for {col.name}: {str(col_value.get('answer', ''))[:50]}..."
                )
                if row_name:
                    self._notify_value_extracted(row_name, col.name, col_value)
            else:
                print(f"    ✗ No value found for {col.name}")

        return row

    def process_single_paper(
        self,
        doc_path: Path,
        schema: Schema,
        max_new_tokens: int,
        mode: str,
        retrieval_k: int,
        processed_papers: Set[str],
    ) -> tuple[str, str, Dict[str, Any] | None]:
        """
        Process a single paper and return (row_name, paper_title, extracted_data).
        Returns None for extracted_data if paper should be skipped or fails.
        """
        from .row_manager import RowDataManager

        row_manager = RowDataManager()

        paper_title = doc_path.stem
        row_name = row_manager.extract_row_name_from_filename(doc_path.name)

        # Skip if already processed
        if paper_title in processed_papers:
            return row_name, paper_title, None

        try:
            paper_text = doc_path.read_text(encoding="utf-8", errors="ignore")
            print(f"🔍 Extracting values for {paper_title} (row: {row_name})...")

            # Extract values for this paper (pass row_name for streaming callbacks)
            paper_data = self.extract_values_for_paper(
                paper_title,
                paper_text,
                schema,
                max_new_tokens,
                mode,
                retrieval_k,
                row_name=row_name,
            )

            return row_name, paper_title, paper_data

        except Exception:
            logger.exception("Error processing %s", paper_title)
            return row_name, paper_title, None

    # ================================================================
    # Observation Unit Methods
    # ================================================================

    def _emit_warning(self, paper_title: str, warning_type: str, message: str):
        """Emit a warning via the on_warning callback if set."""
        print(f"⚠️  [{paper_title}] {warning_type}: {message}")
        if self.on_warning:
            try:
                self.on_warning(paper_title, warning_type, message)
            except Exception as e:
                print(f"⚠️  Warning callback error: {e}")

    def _deduplicate_units(
        self, units: List[Dict[str, Any]], sim_threshold: Optional[float] = None
    ) -> List[Dict[str, Any]]:
        """Deduplicate units using name containment and semantic similarity.

        A pair merges when one name is contained in the other (as a substring
        or as a set of words), or when their embeddings are similar enough.
        Names whose numbers differ never merge. Embeddings are used only for
        mostly Latin-script names unless a model is configured: the default
        model is English-only, and two different Hebrew names scored 0.86
        with it (one row lost).

        The model and threshold come from ``self.unit_dedup_model`` and
        ``self.unit_dedup_threshold`` (see DEFAULT_UNIT_DEDUP_THRESHOLD); an
        explicit ``sim_threshold`` overrides the threshold. The defaults are
        all-MiniLM-L6-v2 at 0.85, slightly below schema column dedup (0.9)
        since unit names are shorter and more varied.

        Greedy merge: iterate in order, merge into first matching cluster.
        Keeps the highest-confidence representative, combines relevant_passages.
        """
        if len(units) <= 1:
            return units

        conf_priority = {"high": 0, "known": 1, "medium": 2, "low": 3}
        model_name = getattr(self, "unit_dedup_model", None)
        if sim_threshold is None:
            sim_threshold = getattr(self, "unit_dedup_threshold", DEFAULT_UNIT_DEDUP_THRESHOLD)

        names = [u.get("unit_name", "") for u in units]
        use_embeddings = [model_name is not None or is_mostly_latin(n) for n in names]
        # Computed on first use, so a document that needs none never loads the model.
        embeddings: Dict[int, Any] = {}

        def embedding(idx: int):
            if idx not in embeddings:
                embeddings[idx] = _embed(names[idx], model_name)
            return embeddings[idx]

        # Index of a merged unit -> (seed index, reason, cosine or None).
        merge_reasons: Dict[int, Tuple[int, str, Optional[float]]] = {}

        # Greedy clustering
        clusters: List[List[int]] = []  # each cluster is a list of indices
        assigned = set()

        for i in range(len(units)):
            if i in assigned:
                continue
            cluster = [i]
            assigned.add(i)

            for j in range(i + 1, len(units)):
                if j in assigned:
                    continue

                # Both names carry numbers and the numbers differ ("Fig. 1" /
                # "Fig. 7", "Patient 1" / "Patient 12", "Case 2020-123" /
                # "Case 2020-124"): never merge. Names that differ only by a
                # number embed too close together for any similarity
                # threshold, and the substring check below would merge
                # "Patient 1" into "Patient 12". Same rule as Schema.merge.
                if _numbers_conflict(names[i], names[j]):
                    continue

                reason, sim = None, None

                # Substring containment (case-insensitive)
                name_i = names[i].lower().strip()
                name_j = names[j].lower().strip()
                if (name_i in name_j or name_j in name_i) and min(
                    len(name_i), len(name_j)
                ) > 2:
                    reason = "substring"
                # Word containment: same check by words, in any order
                elif names_contained(names[i], names[j]):
                    reason = "words"
                # Semantic similarity, only where the model can read the script
                elif use_embeddings[i] and use_embeddings[j]:
                    sim = st_util.cos_sim(embedding(i), embedding(j)).item()
                    if sim >= sim_threshold:
                        reason = "embedding"

                if reason:
                    cluster.append(j)
                    assigned.add(j)
                    merge_reasons[j] = (i, reason, sim)

            clusters.append(cluster)

        # Merge clusters: keep highest-confidence representative, combine passages
        deduped = []
        for cluster in clusters:
            # Sort by confidence (best first)
            cluster.sort(
                key=lambda idx: conf_priority.get(
                    units[idx].get("confidence", "medium"), 2
                )
            )
            representative = dict(units[cluster[0]])  # copy best

            # Combine relevant_passages from all cluster members
            if len(cluster) > 1:
                all_passages = []
                for idx in cluster:
                    all_passages.extend(units[idx].get("relevant_passages", []))
                # Deduplicate passages by identity
                seen = set()
                unique_passages = []
                for p in all_passages:
                    p_id = id(p) if not isinstance(p, str) else p[:200]
                    if p_id not in seen:
                        seen.add(p_id)
                        unique_passages.append(p)
                representative["relevant_passages"] = unique_passages

                # INFO, not DEBUG: a wrong merge silently drops a unit's row,
                # so every merged pair and its reason must be in the run log.
                for idx in cluster:
                    if idx not in merge_reasons:
                        continue
                    seed, reason, score = merge_reasons[idx]
                    logger.info(
                        "Merged unit %r into %r -> kept %r (by %s%s)",
                        names[idx], names[seed], representative["unit_name"], reason,
                        "" if score is None else (
                            f", cosine={score:.3f} >= {sim_threshold:.2f}, "
                            f"model={model_name or 'default'}"
                        ),
                    )

            deduped.append(representative)

        return deduped

    def _resolve_max_units(self, observation_unit: Optional[ObservationUnit]) -> int:
        """Resolve effective per-document observation-unit cap."""
        return _resolve_max_units(self, observation_unit)

    def _attempt_unit_identification(
        self,
        paper_title: str,
        paper_text: str,
        observation_unit: ObservationUnit,
        schema: Schema,
        is_retry: bool = False,
        previous_error: Optional[str] = None,
        previous_format: Optional[str] = None,
        max_units: Optional[int] = None,
    ):
        """Single attempt at unit identification.

        Args:
            paper_title: Title/name of the paper
            paper_text: Full text of the paper
            observation_unit: Definition of what constitutes a single observation unit
            schema: Schema containing query and columns
            is_retry: Whether this is a retry attempt
            previous_error: Error message from previous attempt (for retry prompt)
            previous_format: Detected format from previous attempt (for retry prompt)

        Returns:
            UnitParseResult from the parser
        """
        if self._check_stop_requested():
            from .unit_parser import UnitParseResult

            return UnitParseResult(success=False, error="Stop requested")

        # Build the prompt for unit identification
        example_names_str = (
            ", ".join(observation_unit.example_names or []) or "None provided"
        )

        # Format the system prompt with unit definition and query context
        system_prompt_template = build_unit_identification_system_prompt(
            max_units=max_units
        )
        system_prompt = system_prompt_template.format(
            unit_name=observation_unit.name,
            unit_definition=observation_unit.definition,
            example_names=example_names_str,
            query=schema.query,
        )

        user_content = USER_PROMPT_TMPL_UNIT_IDENTIFICATION.format(
            unit_name=observation_unit.name,
            unit_definition=observation_unit.definition,
            example_names=example_names_str,
            document_text=paper_text,
            query=schema.query,
        )

        # Add retry instructions if this is a retry
        if is_retry and previous_error:
            retry_addition = create_retry_prompt_addition(
                previous_error, previous_format or "unknown"
            )
            user_content = retry_addition + user_content

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ]

        # Fit to context window, using task-specific token budget
        max_ctx = getattr(self.llm, "context_window_size", None) or 8192
        task_tokens = self.llm.max_tokens_for_task("unit_identification")
        trimmed = utils.fit_prompt(
            messages, truncate=True, max_new=task_tokens, context_window_size=max_ctx
        )

        gen_kwargs = self._gemini_kwargs(thinking_budget=1024)
        unit_schema = self._unit_identification_response_schema()
        if unit_schema is not None:
            gen_kwargs["response_schema"] = unit_schema
        raw_response = self._generate(
            trimmed, max_output_tokens=task_tokens, **gen_kwargs
        )

        # Log raw response for diagnostics. Kept to a single line: multi-line
        # records interleave with concurrent output in aggregated logs, which
        # shreds the JSON and makes it unreadable exactly when it is needed.
        preview = " ".join(raw_response[:500].split()) if raw_response else "(empty)"
        logger.info("[%s] Unit identification raw response: %s", paper_title, preview)

        # Check for stop request
        if self._check_stop_requested():
            from .unit_parser import UnitParseResult

            return UnitParseResult(success=False, error="Stop requested")

        # Parse using dedicated unit parser
        result = self.unit_parser.parse_response(raw_response)

        # Log parse result for diagnostics
        if result.success:
            unit_names = (
                [u.get("unit_name", "?") for u in result.units] if result.units else []
            )
            logger.info(
                f"[{paper_title}] Unit identification result: {len(unit_names)} units found: {unit_names}"
            )
        else:
            logger.warning(
                f"[{paper_title}] Unit identification parse failed: {result.error} (format: {result.detected_format})"
            )

        return result

    def identify_observation_units(
        self,
        paper_title: str,
        paper_text: str,
        observation_unit: ObservationUnit,
        schema: Schema,
        max_retries: int = 2,
    ) -> UnitIdentificationResult:
        """
        Identify all observation units within a document with retry logic.

        Args:
            paper_title: Title/name of the paper
            paper_text: Full text of the paper
            observation_unit: Definition of what constitutes a single observation unit
            schema: Schema containing query and columns
            max_retries: Maximum retry attempts on format errors (default: 2)

        Returns:
            UnitIdentificationResult:
            - units: list of dicts, each containing unit_name, relevant_passages, confidence
            - skip_reason: when *units* is empty, a human-readable explanation (often the LLM's
              ``notes`` field); ``None`` when units is non-empty.
        """
        max_units = _resolve_max_units(self, observation_unit)
        last_error = None
        last_format = None

        for attempt in range(max_retries + 1):
            if self._check_stop_requested():
                return UnitIdentificationResult(units=[], skip_reason="Stop requested")

            try:
                is_retry = attempt > 0
                if is_retry:
                    logger.info(
                        f"Retry {attempt}/{max_retries} for unit identification in {paper_title}"
                    )
                    print(
                        f"🔄 Retry {attempt}/{max_retries} for unit identification in {paper_title} (previous error: {last_error})"
                    )

                result = self._attempt_unit_identification(
                    paper_title,
                    paper_text,
                    observation_unit,
                    schema,
                    is_retry=is_retry,
                    previous_error=last_error,
                    previous_format=last_format,
                    max_units=max_units,
                )

                if result.success:
                    # Log any warnings from successful parse
                    for warning in result.warnings:
                        logger.info(
                            f"Unit identification warning for {paper_title}: {warning}"
                        )

                    if not result.units:
                        # Empty is valid - no units of this type in document
                        logger.info(
                            f"No observation units of type '{observation_unit.name}' found in {paper_title}"
                        )
                        notes = (result.notes or "").strip()
                        reason = notes if notes else NO_UNITS_FOUND
                        return UnitIdentificationResult(units=[], skip_reason=reason)

                    # Ensure relevant_passages aren't empty - use full text as fallback
                    for unit in result.units:
                        if not unit.get("relevant_passages"):
                            unit["relevant_passages"] = [paper_text]

                    raw_count = len(result.units)

                    # --- Layer 2a: Confidence filtering ---
                    units = [
                        u
                        for u in result.units
                        if u.get("confidence", "medium") != "low"
                    ]
                    dropped_low = raw_count - len(units)
                    if dropped_low > 0:
                        logger.info(
                            f"[{paper_title}] Confidence filter: {raw_count} → {len(units)} "
                            f"(dropped {dropped_low} low-confidence units)"
                        )

                    # --- Layer 2b: Semantic deduplication ---
                    pre_dedup = len(units)
                    units = self._deduplicate_units(units)
                    if len(units) < pre_dedup:
                        logger.info(
                            f"[{paper_title}] Semantic dedup: {pre_dedup} → {len(units)} units"
                        )

                    # --- Layer 2c: Hard cap ---
                    if len(units) > max_units:
                        total_found = len(units)
                        logger.warning(
                            f"[{paper_title}] Unit hard cap: {total_found} → {max_units} "
                            f"(keeping top {max_units} by confidence)"
                        )
                        # Sort by confidence priority: high > medium > known > low
                        conf_order = {"high": 0, "known": 1, "medium": 2, "low": 3}
                        units.sort(
                            key=lambda u: conf_order.get(
                                u.get("confidence", "medium"), 2
                            )
                        )
                        dropped_names = [
                            u.get("unit_name", "?") for u in units[max_units:]
                        ]
                        units = units[:max_units]
                        self._emit_warning(
                            paper_title,
                            "unit_cap_reached",
                            f"Found {total_found} observation units in {paper_title}; capped to the top "
                            f"{max_units} by confidence (dropped: {', '.join(dropped_names)}).",
                        )

                    logger.info(
                        f"[{paper_title}] Unit identification: {raw_count} raw → "
                        f"{raw_count - dropped_low} after confidence → {len(units)} final"
                    )
                    debug_dumps.dump_unit_split(paper_title, paper_text, units)
                    if not units:
                        notes = (result.notes or "").strip()
                        reason = (
                            notes
                            if notes
                            else (
                                "All candidate observation units were filtered out "
                                "(low confidence and/or deduplication)."
                            )
                        )
                        return UnitIdentificationResult(units=[], skip_reason=reason)
                    return UnitIdentificationResult(units=units)

                # Parse failed - record error for retry
                last_error = result.error
                last_format = result.detected_format

                if result.error == "Stop requested":
                    return UnitIdentificationResult(units=[], skip_reason="Stop requested")

                if result.detected_format == "value_extraction":
                    logger.warning(
                        f"LLM confused unit ID with value extraction for {paper_title}"
                    )
                else:
                    logger.warning(
                        f"Unit parse failed for {paper_title}: {result.error}"
                    )

            except Exception as e:
                if should_abort_run(e):
                    raise
                last_error = str(e)
                last_format = "exception"
                logger.warning(
                    f"Exception in unit identification attempt {attempt + 1} for {paper_title}: {e}"
                )

        # Exhausted retries - emit warning and return empty (skip document)
        self._emit_warning(
            paper_title,
            "unit_identification_failed",
            f"Failed to identify observation units after {max_retries + 1} attempts. "
            f"Last error: {last_error}. Skipping document.",
        )

        fail_reason = (
            f"Unit identification failed after {max_retries + 1} attempts. "
            f"Last error: {last_error}"
        )
        return UnitIdentificationResult(units=[], skip_reason=fail_reason)

    def extract_values_for_unit(
        self,
        unit_name: str,
        relevant_passages: List[str],
        schema: Schema,
        max_new_tokens: int,
        paper_title: str,
        paper_text: Optional[str] = None,
        target_columns: Optional[List[str]] = None,
        already_extracted: Optional[Dict[str, Any]] = None,
        feedback: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Extract values for a single observation unit using its relevant passages.

        Has the same 4 retry passes as extract_values_for_paper:
        1. All-at-once (batched by controlled-gen column limit)
        2. Reordered (reversed missing columns)
        3. Batch fallback with retriever
        4. Snippet fallback

        Args:
            paper_text: Full document text, needed for fallback retrieval passes.
                Falls back to the joined relevant_passages if not provided.
            target_columns: When provided (only_empty re-extraction), restricts
                extraction to exactly these column names for this unit — the
                model is never asked for cells that are already filled. ``None``
                keeps the previous behavior (extract every schema column). An
                empty list means every target cell for this unit is already
                filled, so the LLM is skipped entirely.
            already_extracted: Flat ``{col_name: answer}`` of this unit's
                already-filled columns, passed as context to the prompt to
                prevent hallucinating dependent columns when the extracted set
                is narrowed. Ignored when ``target_columns`` is ``None``.
            feedback: Optional note that a prior answer for this unit was
                judged wrong by a user, passed straight through to every
                ``build_val_messages`` call this method makes. ``None``
                leaves prompts unchanged.
        """
        from schematiq.value_extraction.utils.schema_builder import (
            _MAX_COLUMNS_FOR_CONTROLLED_GENERATION,
            align_extraction_keys_to_schema,
        )
        from dataclasses import replace as _dc_replace

        columns = list(schema.columns)
        # Per-unit narrowing for only_empty: extract just this unit's empty
        # columns and let passes 2-4 see the same narrowed schema, so the
        # already-filled columns are never re-requested. The merge-time guard
        # remains the correctness backstop: even a wrong target set can only
        # under-extract, never overwrite a filled cell.
        effective_schema = schema
        if target_columns is not None:
            wanted = set(target_columns)
            columns = [c for c in schema.columns if c.name in wanted]
            if not columns:
                logger.info(
                    "[extract_values_for_unit] unit %r: no empty target columns, "
                    "skipping LLM",
                    unit_name,
                )
                return align_extraction_keys_to_schema(
                    {}, [c.name for c in schema.columns]
                )
            effective_schema = _dc_replace(schema, columns=columns)
        eff = "\n\n--- RELEVANT PASSAGE ---\n\n".join(relevant_passages)
        system_prompt = build_val_with_unit_prompt(unit_name)

        should_truncate = not self._should_skip_truncation()
        max_ctx = getattr(self.llm, "context_window_size", None) or 8192
        task_tokens = self.llm.max_tokens_for_task("value_extraction")
        effective_max = (
            min(max_new_tokens, task_tokens) if max_new_tokens else task_tokens
        )

        all_cleaned: Dict[str, Any] = {}
        # Diagnostics collected per batch so a fully-empty unit can be explained
        # from the logs without re-running. Each entry records the batch's
        # finish reason, why it was empty (if it was), and the full raw response.
        batch_diags: List[Dict[str, Any]] = []

        batches = list(
            _chunk_list(columns, _MAX_COLUMNS_FOR_CONTROLLED_GENERATION)
        )
        if len(batches) > 1:
            logger.info(
                "[extract_values_for_unit] %d columns → %d batches of ≤%d for unit %r",
                len(columns),
                len(batches),
                _MAX_COLUMNS_FOR_CONTROLLED_GENERATION,
                unit_name,
            )

        for batch_idx, col_batch in enumerate(batches):
            if self._check_stop_requested():
                return all_cleaned

            msgs = self.prompt_builder.build_val_messages(
                schema.query,
                f"{paper_title} - {unit_name}",
                eff,
                [c.to_dict() for c in col_batch],
                mode="all",
                strict=False,
                already_extracted=already_extracted,
                reference_query=unit_name,
                feedback=feedback,
            )
            msgs[0]["content"] = system_prompt

            trimmed = utils.fit_prompt(
                msgs,
                truncate=should_truncate,
                max_new=effective_max,
                safety_margins=SAFETY_MARGIN_ALL_MODE,
                context_window_size=max_ctx,
            )

            resp_schema, key_map = self._build_response_schema(col_batch)
            raw = self._generate(
                trimmed,
                max_output_tokens=effective_max,
                temperature=0,
                response_schema=resp_schema,
                **self._gemini_kwargs(thinking_budget=0),
            )

            # Snapshot backend diagnostics for this call before the next one
            # overwrites them. Also flag the sentinel strings the Gemini backend
            # returns for no-candidate / empty-content / safety cases, which
            # otherwise reach the JSON parser as ordinary (unparseable) text.
            call_diag = dict(getattr(self.llm, "last_call_diag", {}) or {})
            empty_signals = getattr(type(self.llm), "EMPTY_SIGNAL_RESPONSES", frozenset())
            is_empty_signal = isinstance(raw, str) and raw.strip() in empty_signals
            batch_diags.append({
                "batch_idx": batch_idx,
                "columns_requested": [c.name for c in col_batch],
                "finish_reason": call_diag.get("finish_reason"),
                "empty_reason": call_diag.get("empty_reason"),
                "truncated": call_diag.get("truncated"),
                "response_chars": call_diag.get("response_chars"),
                "is_empty_signal": is_empty_signal,
                "raw_response": raw,
            })

            if self._check_stop_requested():
                return all_cleaned

            try:
                parsed = self._remap_response_keys(
                    self.json_parser.parse_response(raw), key_map
                )
                requested = [c.name for c in col_batch]
                column_allowed_values = {
                    c.name: c.allowed_values
                    for c in col_batch
                    if c.allowed_values
                }
                cleaned, unmatched = self.json_parser.postprocess(
                    parsed, requested, column_allowed_values
                )
                self._track_unmatched_values(unmatched, paper_title)
                cleaned = self._attach_source_to_excerpts(cleaned, paper_title)

                debug_dumps.dump_llm_call(
                    pass_name="pass1_unit",
                    paper_title=f"{paper_title} - {unit_name}",
                    batch_idx=batch_idx,
                    columns_requested=requested,
                    prompt_msgs=msgs,
                    raw_response=raw,
                    parsed=parsed,
                    cleaned=cleaned,
                )

                all_cleaned.update(cleaned)

            except Exception as e:
                if batch_diags and batch_diags[-1]["batch_idx"] == batch_idx:
                    batch_diags[-1]["parse_error"] = repr(e)
                logger.warning(
                    "[%s] Error extracting values for unit '%s' (batch %d/%d): %s\n"
                    "Raw response was:\n%s",
                    paper_title,
                    unit_name,
                    batch_idx + 1,
                    len(batches),
                    e,
                    raw,
                )

        # Passes 2-4: reordered → batch fallback → snippet fallback.
        # Retry against the (possibly narrowed) effective_schema so already-filled
        # columns excluded above are not re-requested as "missing", while preserving
        # unit-scoped system prompts so retries never leak values from other units.
        fallback_text = paper_text or eff
        self._retry_missing_columns(
            all_cleaned,
            schema=effective_schema,
            paper_title=f"{paper_title} - {unit_name}",
            paper_text=fallback_text,
            effective_text=eff,
            max_new_tokens=effective_max,
            system_prompt_override=build_val_with_unit_retry_prompt(
                unit_name, strict=False
            ),
            strict_system_prompt_override=build_val_with_unit_retry_prompt(
                unit_name, strict=True
            ),
            reference_query=unit_name,
        )

        # When the unit came back completely empty after all passes, log the
        # full per-batch picture so we can see WHY every column blanked. This
        # is the anomaly path only, so it stays quiet in normal operation.
        final_filled, _ = _count_filled_columns(all_cleaned)
        if final_filled == 0:
            debug_dumps.log_empty_unit_diagnostics(paper_title, unit_name, batch_diags)

        # Excerpt grounding: verify excerpts against source text, and null out
        # any answer that isn't actually supported by one — this is the path
        # extract_values_for_paper_with_units() actually uses, so this can't
        # just be the log-only check extract_values_for_paper() has.
        # (_ground_and_enforce wraps excerpt_grounder.ground_all_excerpts and
        # additionally enforces/nulls, skipping enforcement when figure images
        # are attached so vision-derived answers aren't nulled for lacking a
        # text excerpt.)
        all_cleaned = self._ground_and_enforce(
            all_cleaned, fallback_text, f"{paper_title} - {unit_name}"
        )

        # Map extracted keys onto the schema's column names. This only renames
        # keys; it does not add columns, so the row holds only the columns
        # extracted this run. The merge guard leaves every other column's
        # existing table value untouched.
        return align_extraction_keys_to_schema(
            all_cleaned, [c.name for c in schema.columns]
        )

    def extract_values_for_paper_with_units(
        self,
        paper_title: str,
        paper_text: str,
        schema: Schema,
        max_new_tokens: int,
        mode: str = "all",
        retrieval_k: int = 8,
        on_unit_extracted: Optional[Callable[[str, Dict[str, Any]], None]] = None,
        known_units: Optional[List[str]] = None,
        unit_targets: Optional[Dict[str, Dict[str, Any]]] = None,
        figures_dir: Optional[Path] = None,
        feedback: Optional[str] = None,
    ) -> ExtractionResult:
        """
        Extract values from a paper, potentially producing multiple rows
        if the observation unit is sub-document-level.

        Args:
            paper_title: Title of the paper
            paper_text: Full paper text
            schema: Schema with observation_unit and columns
            max_new_tokens: Max tokens for extraction
            mode: Extraction mode ("all" or "one_by_one")
            retrieval_k: Number of passages to retrieve
            on_unit_extracted: Callback called when each unit is extracted
            known_units: Optional list of unit names to use instead of LLM discovery.
                When provided, skips the identify_observation_units LLM call and uses
                these names directly with the full paper text as relevant passages.
            figures_dir: Optional directory holding this paper's figure-extraction
                manifest.json + images (documents/figures/{paper.stem}/, see
                figure_extraction_service.py). When given (and the backend is
                Gemini), every figure's image is attached to every per-unit
                extraction call for this document — see _load_document_figures.
            feedback: Optional note that a prior answer was judged wrong by a
                user, passed straight through to every unit's
                ``extract_values_for_unit`` call. ``None`` leaves prompts
                unchanged.

        Returns:
            ExtractionResult: ``skip_reason`` is set only when *rows* is empty because no
            usable observation units were produced (often includes the LLM ``notes`` field)
            or because units failed and none produced a row. Units that fail while others
            produce rows are named in an ``unit_extraction_failed`` warning instead.

        Note: Document preprocessing is handled by the retriever when configured,
        avoiding redundant preprocessing overhead.
        """
        LLMCallTracker.get_instance().set_stage("value_extraction")
        observation_unit = schema.observation_unit

        # Observation unit is required
        if not observation_unit:
            raise ValueError("observation_unit required in schema for value extraction")

        self._uncached_doc_layout = None
        self._active_context_cache = None
        try:

            # Load this document's figure images before identification too — a unit
            # whose only textual footprint is a figure/caption (e.g. something only
            # labeled in a diagram) would otherwise never be found, since
            # identify_observation_units searches paper_text alone. Per-unit
            # extraction calls below reuse this same load via _generate().
            self._load_document_figures(figures_dir)

            if known_units is not None:
                if not known_units:
                    print(f"  ⚠️ No known units listed for {paper_title}, skipping document")
                    return ExtractionResult(rows=[], skip_reason=NO_KNOWN_UNITS)
                # Skip LLM discovery — use provided unit names directly
                units = [
                    {
                        "unit_name": name,
                        "relevant_passages": [paper_text],
                        "confidence": "known",
                    }
                    for name in known_units
                ]
                print(f"📋 Using {len(units)} known units for {paper_title}: {known_units}")
            else:
                # Identify observation units in the document via LLM
                print(
                    f"🔍 Identifying observation units ({observation_unit.name}) in {paper_title}..."
                )
                ident_result = self.identify_observation_units(
                    paper_title, paper_text, observation_unit, schema
                )
                units = ident_result.units
                ident_skip_reason = ident_result.skip_reason

            if not units:
                # A stop during identification also ends here with no units.
                # Flag it so the caller re-runs the document instead of
                # reporting it as skipped.
                if self._check_stop_requested():
                    return ExtractionResult(
                        rows=[], skip_reason=ident_skip_reason, stopped=True,
                    )
                print("  ⚠️ No units found, skipping document")
                if known_units is not None:
                    return ExtractionResult(rows=[], skip_reason=KNOWN_UNITS_EMPTY)
                return ExtractionResult(rows=[], skip_reason=ident_skip_reason)

            print(
                f"  📊 Found {len(units)} observation units: {[u['unit_name'] for u in units]}"
            )

            # Create context cache for this document (Gemini only, reused across units).
            # The cache is shared by all units, so it keeps the full extraction rules
            # but names no unit; each call carries the prompt for its own unit.
            cache_system_prompt = build_val_with_unit_prompt(None)
            self._uncached_doc_layout = None
            self._active_context_cache = self._create_document_cache(cache_system_prompt, paper_text)

            if self._is_gemini_backend():
                # Used when there is no cache, and as the fallback if the cache
                # expires mid-document (see _generate).
                self._uncached_doc_layout = (cache_system_prompt, paper_text)
            if self._active_context_cache:
                print(f"  📦 Created context cache for {paper_title}")
            elif self._is_gemini_backend():
                logger.info(
                    "[%s] No context cache; sending the cached-path layout inline "
                    "(document twice)", paper_title,
                )
            if self._active_figure_images:
                print(f"  🖼️ Attached {len(self._active_figure_images)} figure image(s) for {paper_title}")

            # Extract values for each unit
            import time as time_module

            results = []
            failed_units = []
            last_error = None
            stopped_early = False
            for i, unit in enumerate(units, 1):
                if self._check_stop_requested():
                    print("🛑 Stop requested during unit extraction")
                    stopped_early = True
                    break

                unit_name = unit.get("unit_name", f"Unit {i}")
                relevant_passages = unit.get("relevant_passages", [paper_text])
                confidence = unit.get("confidence", "medium")

                # When DISABLE_RETRIEVER is on, always use the full document text
                # instead of the (possibly truncated) relevant_passages from unit identification.
                # This ensures the LLM has the full context of the CURRENT document and
                # doesn't hallucinate from other documents if the cache was somehow contaminated.
                if DISABLE_RETRIEVER:
                    relevant_passages = [paper_text]
                else:
                    # Ensure we have at least some text for the unit
                    if not relevant_passages:
                        relevant_passages = [paper_text]

                print(
                    f"  → Extracting values for unit {i}/{len(units)}: {unit_name} (confidence: {confidence})"
                )
                unit_start = time_module.time()

                # Per-unit only_empty plan (keyed by unit name). Absent unit ->
                # target_columns=None -> full extraction (unchanged behavior).
                unit_plan = unit_targets.get(unit_name) if unit_targets else None
                unit_target_columns = unit_plan.get("targets") if unit_plan else None
                unit_already_extracted = unit_plan.get("filled") if unit_plan else None

                # Extract values for this specific unit. An LLM failure that
                # survived the backend's retries (timeout, outage) skips only
                # this unit, so the document's other units are still written.
                try:
                    unit_values = self.extract_values_for_unit(
                        unit_name=unit_name,
                        relevant_passages=relevant_passages,
                        schema=schema,
                        max_new_tokens=max_new_tokens,
                        paper_title=paper_title,
                        paper_text=paper_text,
                        target_columns=unit_target_columns,
                        already_extracted=unit_already_extracted,
                        feedback=feedback,
                    )
                except Exception as e:
                    if should_abort_run(e):
                        raise
                    logger.exception(
                        "[%s] Extraction failed for unit %s, skipping it", paper_title, unit_name
                    )
                    print(f"  ⚠️ Extraction failed for unit {unit_name}, skipping it: {e}")
                    failed_units.append(unit_name)
                    last_error = e
                    continue

                unit_elapsed = time_module.time() - unit_start

                if unit_values:
                    # Add metadata fields
                    unit_values["_unit_name"] = unit_name
                    unit_values["_source_document"] = paper_title
                    unit_values["_parent_document"] = paper_title
                    unit_values["_observation_unit"] = observation_unit.name
                    unit_values["_unit_confidence"] = confidence

                    results.append(unit_values)

                    # Callback for streaming
                    if on_unit_extracted:
                        on_unit_extracted(unit_name, unit_values)

                    filled, empty = _count_filled_columns(unit_values)
                    logger.info(
                        "[%s] Extracted unit %s: %d filled, %d empty of %d columns (%.1fs)",
                        paper_title, unit_name, filled, empty, filled + empty, unit_elapsed,
                    )
                    if filled == 0:
                        # The row reaches the table with every cell blank. Columns
                        # the model returned as explicit null are recorded as
                        # confirmed-empty and skipped by the retry passes, so this
                        # is not visible anywhere else.
                        logger.warning(
                            "[%s] Unit %s produced a fully empty row: %d columns, none filled",
                            paper_title, unit_name, empty,
                        )
                else:
                    logger.warning(
                        "[%s] No values extracted for unit %s, row dropped (%.1fs)",
                        paper_title, unit_name, unit_elapsed,
                    )

            # A stop during the last unit returns that unit's values cut short
            # (extract_values_for_unit stops between column batches) and the
            # loop never sees it. Treat it as a partial document.
            if not stopped_early and self._check_stop_requested():
                stopped_early = True

            self.cache.log_stats()
            if failed_units and not results:
                # No rows at all, so without a reason this document would look like
                # a success with nothing to extract and miss the skip report. Also
                # covers failures mixed with units that came back empty.
                reason = (
                    f"Extraction failed for {len(failed_units)} of {len(units)} units, "
                    f"no rows produced. Last error: {last_error}"
                )
                print(f"  ⚠️ {paper_title}: {reason}")
                return ExtractionResult(rows=[], skip_reason=reason, stopped=stopped_early)
            if failed_units:
                self._emit_warning(
                    paper_title,
                    "unit_extraction_failed",
                    f"Extraction failed for {len(failed_units)} of {len(units)} units, "
                    f"which are missing from the output: {', '.join(failed_units)}. "
                    f"Last error: {last_error}",
                )
            print(
                f"  ✅ Completed {paper_title}: {len(results)} rows from {len(units)} units"
            )
            return ExtractionResult(rows=results, stopped=stopped_early)
        finally:
            self._delete_document_cache()
