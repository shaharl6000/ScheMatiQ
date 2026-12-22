"""Extract captioned figures/tables from PDFs via Docling.

Docling (docling-project/docling) is a Python library, so unlike the prior
PDFFigures 2.0-based implementation (a JVM tool invoked as a subprocess) it
runs in-process via a cached DocumentConverter. It detects every picture/
table on the page, whether captioned or not; this module filters down to
only those with a resolvable caption, matching the old PDFFigures2 behavior
(a captionless embedded image, e.g. a signature block, legitimately yields
zero results, which is not a failure).

Conversion runs in a separate worker process (see app/core/figure_worker.py).
Docling's native PDF parser can hit an access violation on some PDFs, which
silently killed the whole backend mid-run. In the worker, a crash only loses
that one attempt: the worker is replaced and the PDF retried once, then the
PDF degrades to "no figures". A hung conversion is killed after
FIGURE_EXTRACTION_TIMEOUT_SECONDS. The worker stays alive between PDFs so the
Docling models load once, not per document.

Called from document_preprocessor.preprocess_uploaded_file() for every
uploaded PDF. Never raises: a missing/broken model install, a crashed
conversion, or a malformed PDF all degrade to "no figures extracted" without
touching the existing text-extraction path.
"""

from __future__ import annotations

import json
import logging
import mimetypes
import multiprocessing
import os
import re
import shutil
import tempfile
import threading
import time
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from concurrent.futures.process import BrokenProcessPool
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Literal, Optional, Tuple

from app.core.config import (
    DOCLING_ARTIFACTS_PATH,
    ENABLE_FIGURE_CAPTION_VERIFICATION,
    ENABLE_FIGURE_EXTRACTION,
    FIGURE_CAPTION_VERIFICATION_MODEL,
    FIGURE_WORKER_IDLE_TIMEOUT_SECONDS,
    FIGURE_WORKER_MAX_JOBS,
)
from app.models.figures import ExtractedFigure, FigureExtractionManifest

if TYPE_CHECKING:
    from docling.document_converter import DocumentConverter
    from docling_core.types.doc import BoundingBox

logger = logging.getLogger(__name__)

# Lazily resolved inside _build_figure_records() so importing this module in the
# parent uvicorn process (which delegates Docling to a spawn worker) never pulls
# docling / docling_core / torch (~320MB) into parent RAM. Exposed at module
# scope so unit tests can monkeypatch PictureItem / TableItem directly.
PictureItem: Any = None
TableItem: Any = None

# Run Docling in a crash-isolated worker process. Off only for tests that
# inject a fake in-process converter.
ISOLATE_FIGURE_EXTRACTION = os.environ.get("ISOLATE_FIGURE_EXTRACTION", "1") != "0"
_WORKER_TIMEOUT_SECONDS = float(os.environ.get("FIGURE_EXTRACTION_TIMEOUT_SECONDS", "600"))
_WORKER_IDLE_TIMEOUT_SECONDS = FIGURE_WORKER_IDLE_TIMEOUT_SECONDS
_WORKER_MAX_JOBS = FIGURE_WORKER_MAX_JOBS
# A native crash is intermittent on the same PDF, so one retry often succeeds.
_WORKER_ATTEMPTS = 2

# scale=1 ~ 72 DPI; the old PDFFigures2 pipeline rendered at 150 DPI (~2.08x).
_IMAGES_SCALE = 2.0


@dataclass
class _FigureBuildResult:
    figures: List[ExtractedFigure]
    tmp_dir: Path
    status: Literal["ok", "failed"]
    error: Optional[str] = None


# ---------------------------------------------------------------------------
# DocumentConverter resolution (lazy singleton — construction loads ML model
# weights, so it's built at most once per process, mirroring the old
# _get_jar_path()'s "resolve once" pattern).
# ---------------------------------------------------------------------------

_converter_lock = threading.Lock()
_doc_converter: Optional[DocumentConverter] = None
_converter_resolved = False


def _build_converter() -> DocumentConverter:
    from docling.datamodel.backend_options import ThreadedDoclingParseBackendOptions
    from docling.datamodel.base_models import InputFormat
    from docling.datamodel.pipeline_options import PdfPipelineOptions
    from docling.document_converter import DocumentConverter, PdfFormatOption

    pipeline_options = PdfPipelineOptions()
    pipeline_options.images_scale = _IMAGES_SCALE
    pipeline_options.generate_picture_images = True
    # Needed so document.pages[n].image is populated — _merge_adjacent_pictures()
    # crops arbitrary (merged) regions from the full page bitmap, which
    # per-picture images (generate_picture_images) alone can't provide.
    pipeline_options.generate_page_images = True
    # OCR is a significant fraction of Docling's per-document conversion time
    # (RapidOCR runs on every page by default) and we don't consume its
    # output: _build_figure_records() reads captions via caption_text(),
    # which resolves the PDF's native text layer, not OCR text. Skipping it
    # only matters for a caption that exists solely as a scanned image with
    # no text layer — an edge case we're accepting to keep conversion fast.
    pipeline_options.do_ocr = False
    if DOCLING_ARTIFACTS_PATH:
        pipeline_options.artifacts_path = DOCLING_ARTIFACTS_PATH
    # docling_parse 7.x decodes pages on several native threads by default, and
    # that path intermittently hits an access violation (a race: the same PDF
    # crashed in ~3 of 6 runs, killing the process). One parser thread gave 0
    # crashes in 10 runs with identical figures/text and no slowdown, since the
    # layout model, not parsing, dominates conversion time.
    backend_options = ThreadedDoclingParseBackendOptions(
        parser_threads=1,
        include_bitmap_images=pipeline_options.generate_picture_images,
        render_pages=pipeline_options.generate_page_images,
        render_scale=pipeline_options.images_scale,
    )
    return DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(
                pipeline_options=pipeline_options, backend_options=backend_options
            )
        }
    )


def _get_doc_converter() -> Optional[DocumentConverter]:
    """Build (once per process) and cache the Docling DocumentConverter.

    A construction failure (missing/corrupt model weights, etc.) is cached
    too — the feature no-ops for the rest of the process's lifetime, matching
    the old "missing jar" degrade-and-move-on behavior.
    """
    global _doc_converter, _converter_resolved
    if _converter_resolved:
        return _doc_converter
    with _converter_lock:
        if _converter_resolved:
            return _doc_converter
        try:
            _doc_converter = _build_converter()
        except Exception as e:
            logger.warning("Docling converter unavailable; figure extraction disabled: %s", e)
            _doc_converter = None
        _converter_resolved = True
        return _doc_converter


def warm_up_converter() -> None:
    """Load Docling's layout/table models ahead of the first upload.

    DocumentConverter() itself is cheap; the model weights load when the PDF
    pipeline is first initialized, which otherwise happens inside the first
    upload's request. Called once from the app's startup hook (in a background
    thread) so that cost is paid before any user is waiting. Never raises.

    With ISOLATE_FIGURE_EXTRACTION the models are loaded in the worker process,
    which is where conversion runs; the parent never loads them.
    """
    if not ENABLE_FIGURE_EXTRACTION:
        return
    if ISOLATE_FIGURE_EXTRACTION:
        _warm_up_worker()
    else:
        load_converter_models()


def load_converter_models() -> bool:
    """Build the converter and initialize its PDF pipeline in this process.
    Returns whether the models loaded. Never raises."""
    from docling.datamodel.base_models import InputFormat

    started = time.monotonic()
    converter = _get_doc_converter()
    if converter is None:
        return False
    try:
        converter.initialize_pipeline(InputFormat.PDF)
    except Exception as e:
        logger.warning("Docling warm-up failed; models will load on first upload: %s", e)
        return False
    logger.info("Docling models loaded in %.1fs", time.monotonic() - started)
    return True


# ---------------------------------------------------------------------------
# Docling document -> ExtractedFigure records (pure aside from image I/O —
# unit-testable against a fake document object exposing iterate_items())
# ---------------------------------------------------------------------------

# Max gap (PDF points) between two picture bboxes for them to be treated as
# panels of the same figure. Docling's layout model sometimes detects a
# multi-panel figure (e.g. panel A + panel B) as two separate PictureItems
# instead of one region, and its caption-clustering links the caption to only
# one of them; _merge_adjacent_pictures() re-attaches the other panel(s) by
# proximity. 20pt comfortably covers the ~12pt gaps seen between real panels
# while staying well short of the spacing between genuinely distinct figures.
_PANEL_MERGE_GAP_PT = 20.0


def _panel_gap(a: BoundingBox, b: BoundingBox) -> Optional[float]:
    """Gap between two bboxes if they read as stacked/adjacent panels of one
    figure (overlapping on one axis, offset along the other). None if neither
    axis overlaps — not a plausible panel-stacking relationship."""
    if a.overlaps_horizontally(b):
        if a.b >= b.t:
            return a.b - b.t
        if b.b >= a.t:
            return b.b - a.t
        return 0.0  # also overlap vertically -> touching/overlapping
    if a.overlaps_vertically(b):
        if a.r <= b.l:
            return b.l - a.r
        if b.r <= a.l:
            return a.l - b.r
        return 0.0
    return None


def _merge_adjacent_pictures(candidates: list) -> dict:
    """For each captioned PictureItem candidate, absorb nearby uncaptioned
    PictureItem candidates on the same page (see _PANEL_MERGE_GAP_PT) into a
    merged bbox, growing iteratively so a 3+-panel figure with only one
    captioned panel still merges fully. Each uncaptioned candidate is
    absorbed by at most one figure.

    Returns {id(candidate): merged_bbox} only for candidates that actually
    absorbed >=1 neighbor — callers should fall back to the candidate's own
    element.get_image() otherwise, matching pre-merge behavior exactly.
    """
    merge_bbox: dict = {}
    consumed: set = set()

    pictures = [c for c in candidates if c["label"] == "Figure"]
    pages = {c["page_no"] for c in pictures}
    if not pages:
        return merge_bbox

    from docling_core.types.doc import BoundingBox

    for page_no in pages:
        page_pics = [c for c in pictures if c["page_no"] == page_no]
        captioned = [c for c in page_pics if c["caption"]]
        uncaptioned = [c for c in page_pics if not c["caption"]]

        for cap_c in captioned:
            merged_boxes = [cap_c["bbox"]]
            grew = True
            while grew:
                grew = False
                current_union = BoundingBox.enclosing_bbox(merged_boxes)
                for unc_c in uncaptioned:
                    if id(unc_c) in consumed:
                        continue
                    gap = _panel_gap(current_union, unc_c["bbox"])
                    if gap is not None and gap <= _PANEL_MERGE_GAP_PT:
                        merged_boxes.append(unc_c["bbox"])
                        consumed.add(id(unc_c))
                        grew = True
                        break  # bbox grew; re-scan from the updated union
            if len(merged_boxes) > 1:
                merge_bbox[id(cap_c)] = BoundingBox.enclosing_bbox(merged_boxes)

    return merge_bbox


# Docling's layout model sometimes labels a figure caption as body text or a
# section header ("Figure 1. AGO1 Is a Nucleo-Cytosolic Shuttling Protein";
# Genetics' "Figure 3.—Nuclear export of..."), so the picture gets no caption
# and is dropped, or reads a sequence alignment as a captionless table. A
# paragraph that opens like a caption is linked to the nearest captionless
# picture/table on its page; the vision check still verifies the pair.
_CAPTION_START = re.compile(r"\s*(?:FIG(?:URE)?|Fig(?:ure)?)\.?\s*(\d{1,2})[A-Za-z]?\s*(?:[.:|—–]|-(?!\d))")
# How far (PDF points) a recovered caption may sit from its picture: Cell
# Press puts captions in the next column, ~50pt from the figure's edge.
_CAPTION_MAX_GAP_PT = 150.0
# Smaller pictures are journal logos and icons, not figures.
_MIN_RECOVERED_AREA_PT2 = 2500.0
# PyMuPDF documents are not safe to use from several threads at once; uploads
# convert PDFs on worker threads when figure extraction runs in-process. Text
# conversion uses PyMuPDF on those threads too, so both hold the backend's one
# PyMuPDF lock.
from app.services.pymupdf_lock import PYMUPDF_LOCK as _PYMUPDF_LOCK  # noqa: E402


def _caption_number(text: Optional[str]) -> Optional[int]:
    m = _CAPTION_START.match(text or "")
    return int(m.group(1)) if m else None


def _vertical_span(box: BoundingBox) -> Tuple[float, float]:
    return min(box.t, box.b), max(box.t, box.b)


def _box_gap(a: BoundingBox, b: BoundingBox) -> float:
    """Distance between two boxes in the same coordinate origin (0 if they overlap)."""
    a_lo, a_hi = _vertical_span(a)
    b_lo, b_hi = _vertical_span(b)
    dx = max(0.0, b.l - a.r, a.l - b.r)
    dy = max(0.0, b_lo - a_hi, a_lo - b_hi)
    return (dx * dx + dy * dy) ** 0.5


def _box_area(box: BoundingBox) -> float:
    lo, hi = _vertical_span(box)
    return max(0.0, box.r - box.l) * (hi - lo)


def _pair_by_distance(captions: list, boxes: list) -> List[Tuple[int, int]]:
    """Greedy nearest pairing of caption candidates with boxes on the same
    page, each used once, within _CAPTION_MAX_GAP_PT. Returns index pairs."""
    options = sorted(
        (_box_gap(cap["bbox"], box["bbox"]), ci, bi)
        for ci, cap in enumerate(captions)
        for bi, box in enumerate(boxes)
        if cap["page_no"] == box["page_no"]
    )
    used_c, used_b, pairs = set(), set(), []
    for gap, ci, bi in options:
        if gap > _CAPTION_MAX_GAP_PT:
            break
        if ci in used_c or bi in used_b:
            continue
        used_c.add(ci)
        used_b.add(bi)
        pairs.append((ci, bi))
    return pairs


def _recover_captions(candidates: list, caption_texts: list) -> list:
    """Give captionless pictures/tables the caption paragraph Docling did not
    link to them (see _CAPTION_START). Mutates candidates; returns the caption
    paragraphs still unclaimed."""
    # Keyed by (page, number), not number alone: the same figure number on
    # another page is a different caption (a List of Figures line, "Figure 3
    # (continued)", a supplement that restarts numbering), and a captionless
    # picture is dropped, so filtering it out document-wide loses the figure.
    linked = {
        (c["page_no"], n) for c in candidates
        if c["caption"] and (n := _caption_number(c["caption"])) is not None
    }
    orphans, seen = [], set()
    for t in caption_texts:
        key = (t["page_no"], _caption_number(t["text"]))
        if key not in linked and key not in seen:
            seen.add(key)
            orphans.append(t)
    captionless = [
        c for c in candidates
        if not c["caption"] and _box_area(c["bbox"]) >= _MIN_RECOVERED_AREA_PT2
    ]
    claimed = set()
    for ci, bi in _pair_by_distance(orphans, captionless):
        captionless[bi]["caption"] = orphans[ci]["text"]
        captionless[bi]["label"] = "Figure"
        claimed.add(ci)
    return [t for i, t in enumerate(orphans) if i not in claimed]


def _read_pdf_layout(pdf_path: Path, page_heights: Dict[int, float]) -> Tuple[list, list]:
    """Caption paragraphs and embedded-image boxes on each page, read with
    PyMuPDF, in Docling's bottom-left coordinates. Docling's layout model
    sometimes drops a caption paragraph entirely (Genetics' side captions,
    "Figure 1.—Ribosomal RNA-processing defects..."), and sometimes finds no
    region for an embedded image (AID's sequence-alignment figure). Both
    lists are empty if PyMuPDF is unavailable or the PDF can't be read."""
    try:
        import pymupdf
        from docling_core.types.doc import BoundingBox, CoordOrigin
    except ImportError:
        return [], []
    captions, images = [], []
    try:
        with _PYMUPDF_LOCK:
            with pymupdf.open(str(pdf_path)) as doc:
                for page_no, height in page_heights.items():
                    if not 1 <= page_no <= doc.page_count:
                        continue
                    page = doc[page_no - 1]
                    for x0, y0, x1, y1, text, *_ in page.get_text("blocks"):
                        if _caption_number(text) is not None:
                            text = " ".join(text.replace("-\n", "").split())
                            box = BoundingBox(l=x0, t=y0, r=x1, b=y1, coord_origin=CoordOrigin.TOPLEFT)
                            captions.append({"text": text, "page_no": page_no,
                                             "bbox": box.to_bottom_left_origin(page_height=height)})
                    for info in page.get_image_info():
                        x0, y0, x1, y1 = info["bbox"]
                        box = BoundingBox(l=x0, t=y0, r=x1, b=y1, coord_origin=CoordOrigin.TOPLEFT)
                        images.append({"page_no": page_no,
                                       "bbox": box.to_bottom_left_origin(page_height=height)})
    except Exception:
        return [], []
    return captions, images


def _figures_from_embedded_images(orphans: list, images: list, candidates: list) -> list:
    """Pair caption paragraphs no Docling region claimed with embedded images
    Docling found no region for, on the same page."""
    unclaimed = [
        img for img in images
        if _box_area(img["bbox"]) >= _MIN_RECOVERED_AREA_PT2
        and not any(c["page_no"] == img["page_no"] and _box_gap(c["bbox"], img["bbox"]) == 0
                    for c in candidates)
    ]
    return [
        {"element": None, "label": "Figure", "page_no": unclaimed[bi]["page_no"],
         "bbox": unclaimed[bi]["bbox"], "caption": orphans[ci]["text"]}
        for ci, bi in _pair_by_distance(orphans, unclaimed)
    ]


def _crop_page_region(document, page_no: int, bbox: BoundingBox):
    """Crop an arbitrary bbox from document.pages[page_no]'s full-page image
    (requires PdfPipelineOptions.generate_page_images=True). Mirrors the
    transform docling_core's DocItem.get_image() uses internally, just with a
    caller-supplied bbox instead of the item's own provenance bbox."""
    page = document.pages.get(page_no)
    if page is None or page.size is None or page.image is None:
        return None
    page_image = page.image.pil_image
    if not page_image:
        return None
    crop_bbox = bbox.to_top_left_origin(page_height=page.size.height).scale_to_size(
        old_size=page.size, new_size=page.image.size
    )
    return page_image.crop(crop_bbox.as_tuple())


def _build_figure_records(
    document, tmp_dir: Path, *, source_document: str, pdf_path: Optional[Path] = None
) -> List[ExtractedFigure]:
    """Walk a converted Docling document, saving one PNG per captioned
    figure/table into tmp_dir and returning their ExtractedFigure records.

    Captionless pictures/tables are skipped (`if not caption`) to match
    PDFFigures2's old "captioned only" behavior — this is the single toggle
    point if that decision changes later. A figure/table missing provenance
    (page number) or whose image can't be read/saved is also skipped rather
    than emitted with a fabricated/absent required field; none of these are
    expected in practice for items reaching iterate_items(), so they're
    defensive rather than routine paths.

    Before filtering, a captioned PictureItem with an adjacent uncaptioned
    PictureItem on the same page (see _merge_adjacent_pictures) has its crop
    region expanded to cover both — Docling sometimes splits one multi-panel
    figure into separate regions and only associates the caption with one.

    A captionless picture/table first gets a nearby caption paragraph Docling
    failed to link (_recover_captions); with pdf_path, a caption paragraph no
    region claims gets an embedded image Docling missed.
    """
    picture_cls, table_cls = PictureItem, TableItem
    if picture_cls is None or table_cls is None:
        from docling_core.types.doc import (
            PictureItem as _DoclingPictureItem,
            TableItem as _DoclingTableItem,
        )
        if picture_cls is None:
            picture_cls = _DoclingPictureItem
        if table_cls is None:
            table_cls = _DoclingTableItem

    candidates = []
    caption_texts = []
    for element, _level in document.iterate_items():
        if isinstance(element, picture_cls):
            label: Literal["Figure", "Table"] = "Figure"
        elif isinstance(element, table_cls):
            label = "Table"
        else:
            text = getattr(element, "text", None)
            if getattr(element, "prov", None) and _caption_number(text) is not None:
                caption_texts.append({
                    "text": text, "page_no": element.prov[0].page_no, "bbox": element.prov[0].bbox,
                })
            continue

        if not element.prov:
            continue

        try:
            caption = element.caption_text(document) or None
        except Exception:
            caption = None

        candidates.append({
            "element": element,
            "label": label,
            "page_no": element.prov[0].page_no,
            "bbox": element.prov[0].bbox,
            "caption": caption,
        })

    images = []
    if pdf_path is not None:
        page_heights = {n: p.size.height for n, p in document.pages.items() if p.size is not None}
        pdf_captions, images = _read_pdf_layout(pdf_path, page_heights)
        # Docling's paragraphs first: _recover_captions keeps the first per page and number.
        caption_texts += pdf_captions
    orphans = _recover_captions(candidates, caption_texts)
    merge_bbox = _merge_adjacent_pictures(candidates)
    if orphans and images:
        candidates.extend(_figures_from_embedded_images(orphans, images, candidates))

    figures: List[ExtractedFigure] = []
    seq = 0
    for c in candidates:
        if not c["caption"]:
            continue

        element = c["element"]
        merged = merge_bbox.get(id(c))
        if element is None:
            merged = c["bbox"]
        try:
            img = _crop_page_region(document, c["page_no"], merged) if merged is not None \
                else element.get_image(document)
        except Exception:
            img = None
        if img is None:
            continue

        seq += 1
        image_filename = f"fig{seq:03d}.png"
        try:
            img.save(tmp_dir / image_filename, "PNG")
        except Exception:
            seq -= 1
            continue

        figures.append(ExtractedFigure(
            figure_id=f"fig{seq:03d}",  # doc_stem prefix added by persist_figures()
            source_document=source_document,
            figure_label=c["label"],
            page_no=c["page_no"],
            image_filename=image_filename,
            caption=c["caption"],
            origin_name=getattr(element, "self_ref", None),
        ))
    return figures


# ---------------------------------------------------------------------------
# Vision-based caption<->image verification.
#
# Docling links each caption to a picture during its own layout/reading-order
# analysis, before this module ever sees the document -- that linking
# decision is occasionally wrong (a real caption gets attached to the wrong
# nearby picture on the page). caption_text() just resolves whatever Docling
# already decided; nothing upstream validates it against the image's actual
# content. Verified against a real session: one figure's saved image was a
# bar chart while its manifest caption described an unrelated SDS-PAGE gel.
#
# Two-phase, best-effort (never raises -- a failure at either phase leaves
# the affected figure(s)' captions exactly as Docling assigned them):
#   Phase A verifies each (image, caption) pair independently.
#   Phase B, only when >=2 mismatches were found in the same document, makes
#   one more call giving the model every orphaned image + every orphaned
#   (wrong) caption together, since a Docling mis-link often means a caption
#   belongs to a *different* orphaned image, not simply nowhere.
# ---------------------------------------------------------------------------

_VERIFY_CAPTION_RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "matches": {"type": "BOOLEAN"},
        "description": {"type": "STRING"},
    },
    "required": ["matches", "description"],
}

_REMATCH_RESPONSE_SCHEMA = {
    "type": "ARRAY",
    "items": {
        "type": "OBJECT",
        "properties": {
            "image": {"type": "STRING"},
            "matched_caption": {"type": "STRING"},
        },
        "required": ["image", "matched_caption"],
    },
}


def _media_type_for(filename: str) -> str:
    return mimetypes.guess_type(filename)[0] or "image/png"


def _get_genai_client():
    """Lazy import + construct, mirroring reference_fill_service.py's pattern.
    Raises if the API key is unavailable -- callers catch this as part of
    their best-effort contract."""
    from google import genai
    from app.services.chat.deps import get_gemini_api_key
    from schematiq.core.llm_backends import gemini_http_options

    return genai.Client(api_key=get_gemini_api_key(), http_options=gemini_http_options())


def _verify_figure_caption(
    image_bytes: bytes, mime_type: str, caption: str
) -> Tuple[bool, Optional[str]]:
    """One Gemini call: does this caption actually describe this image?

    Best-effort: any failure (missing API key, network error, malformed
    response) returns (True, None) so the caller keeps Docling's original
    caption unchanged rather than treating an infrastructure hiccup as a
    verified mismatch.
    """
    try:
        from google.genai import types

        client = _get_genai_client()
        prompt = (
            "An automated PDF pipeline extracted this image from a scientific "
            "paper and linked it to the following caption. Judge whether the "
            "caption actually describes this image's visual content -- ignore "
            "whether it's well-written, only whether it matches what's shown.\n\n"
            f"Caption:\n{caption}"
        )
        response = client.models.generate_content(
            model=FIGURE_CAPTION_VERIFICATION_MODEL,
            contents=[
                types.Part.from_bytes(data=image_bytes, mime_type=mime_type),
                prompt,
            ],
            config=types.GenerateContentConfig(
                temperature=0,
                response_mime_type="application/json",
                response_schema=_VERIFY_CAPTION_RESPONSE_SCHEMA,
            ),
        )
        data = json.loads(response.text)
        return bool(data.get("matches")), (data.get("description") or None)
    except Exception as e:
        logger.warning("Figure caption verification failed; keeping Docling's caption: %s", e)
        return True, None


def _rematch_orphaned_figures(
    orphaned: List[Tuple[ExtractedFigure, bytes, str]],
) -> Dict[str, Optional[str]]:
    """One Gemini call: given N images whose Docling-assigned captions were
    each independently rejected by _verify_figure_caption, find the best 1:1
    re-pairing among this orphaned pool -- a rejected caption often belongs to
    a *different* orphaned image, not to no image at all.

    Returns {figure_id: recovered_caption_or_None}. Best-effort: any failure
    maps every figure to None (same outcome as if Phase B were skipped).
    """
    fallback = {fig.figure_id: None for fig, _, _ in orphaned}
    try:
        from google.genai import types

        client = _get_genai_client()
        image_labels = [f"Image {chr(65 + i)}" for i in range(len(orphaned))]
        caption_labels = [f"Caption {i + 1}" for i in range(len(orphaned))]
        captions_block = "\n\n".join(
            f"{caption_labels[i]}: {fig.caption}"
            for i, (fig, _, _) in enumerate(orphaned)
        )
        prompt = (
            "Each image below was extracted from a scientific paper, but automatic "
            "caption linking got every one of these pairings wrong -- none of these "
            "images match the caption they were originally assigned. Here are all "
            "the mis-linked captions, unordered:\n\n"
            f"{captions_block}\n\n"
            "For each image (in the order shown), determine which caption (if any) "
            "actually describes it. A caption may belong to none of these images "
            "(its real image may not have been extracted at all) -- don't force a "
            "match in that case, and never assign the same caption to two images.\n\n"
            "Respond with one entry per image, in order. Set matched_caption to the "
            "exact caption label (e.g. \"Caption 2\") if you found a real match, or "
            "to an empty string if none of the captions match."
        )
        contents: list = []
        for label, (_fig, image_bytes, mime_type) in zip(image_labels, orphaned):
            contents.append(f"{label}:")
            contents.append(types.Part.from_bytes(data=image_bytes, mime_type=mime_type))
        contents.append(prompt)

        response = client.models.generate_content(
            model=FIGURE_CAPTION_VERIFICATION_MODEL,
            contents=contents,
            config=types.GenerateContentConfig(
                temperature=0,
                response_mime_type="application/json",
                response_schema=_REMATCH_RESPONSE_SCHEMA,
            ),
        )
        data = json.loads(response.text)
        chosen_by_image = {
            entry.get("image"): (entry.get("matched_caption") or None)
            for entry in data
            if isinstance(entry, dict)
        }
        caption_text_by_label = {
            caption_labels[i]: fig.caption for i, (fig, _, _) in enumerate(orphaned)
        }

        result: Dict[str, Optional[str]] = dict(fallback)
        used_labels: set = set()
        for label, (fig, _, _) in zip(image_labels, orphaned):
            chosen_label = chosen_by_image.get(label)
            if chosen_label and chosen_label in caption_text_by_label and chosen_label not in used_labels:
                result[fig.figure_id] = caption_text_by_label[chosen_label]
                used_labels.add(chosen_label)
        return result
    except Exception as e:
        logger.warning("Figure caption re-matching failed; dropping rejected captions: %s", e)
        return fallback


def _verify_and_rematch_captions(
    figures: List[ExtractedFigure], tmp_dir: Path
) -> List[ExtractedFigure]:
    """Best-effort vision pass over every captioned figure in one document.
    Mutates and returns `figures` in place. Never raises."""
    if not ENABLE_FIGURE_CAPTION_VERIFICATION or not figures:
        return figures

    orphaned: List[Tuple[ExtractedFigure, bytes, str]] = []
    for fig in figures:
        if not fig.caption:
            continue
        try:
            image_bytes = (tmp_dir / fig.image_filename).read_bytes()
        except OSError:
            continue
        mime_type = _media_type_for(fig.image_filename)
        matches, description = _verify_figure_caption(image_bytes, mime_type, fig.caption)
        if description is not None:
            fig.vision_description = description
            fig.vision_model = FIGURE_CAPTION_VERIFICATION_MODEL
            fig.vision_extracted_at = datetime.now()
        if not matches:
            orphaned.append((fig, image_bytes, mime_type))

    if len(orphaned) >= 2:
        rematch = _rematch_orphaned_figures(orphaned)
        for fig, _, _ in orphaned:
            fig.caption = rematch.get(fig.figure_id)
    else:
        for fig, _, _ in orphaned:
            fig.caption = None

    return figures


# ---------------------------------------------------------------------------
# Extraction + persistence
# ---------------------------------------------------------------------------

_STALE_STAGING_AGE_SECONDS = 3600  # sweep .extract_* dirs abandoned by a crashed/killed prior run


def cleanup_staging_dir(tmp_dir: Path) -> None:
    """Remove a .extract_* staging dir, then prune its documents_dir/figures/
    parent too if that leaves it empty.

    extract_figures() always creates that parent (staging_root.mkdir(...))
    before it knows whether anything will end up being extracted, so on a
    no-figures or failed-conversion outcome it would otherwise survive as a
    stray empty directory inside documents/ forever. Never raises.
    """
    shutil.rmtree(tmp_dir, ignore_errors=True)
    try:
        tmp_dir.parent.rmdir()  # no-op (fails silently) unless truly empty
    except OSError:
        pass


def _sweep_stale_staging_dirs(staging_root: Path) -> None:
    """Best-effort cleanup of .extract_* dirs left behind by a process that died
    mid-extraction (e.g. a server restart between conversion finishing and
    persist_figures() moving its output). Never raises."""
    try:
        now = time.time()
        for entry in staging_root.iterdir():
            if not entry.is_dir() or not entry.name.startswith(".extract_"):
                continue
            try:
                if now - entry.stat().st_mtime > _STALE_STAGING_AGE_SECONDS:
                    shutil.rmtree(entry, ignore_errors=True)
            except OSError:
                pass
    except OSError:
        pass


# ---------------------------------------------------------------------------
# Crash-isolated worker process
# ---------------------------------------------------------------------------

# _pool_lock serializes conversions (held for a whole PDF). _pool_state_lock
# only guards creating/dropping _pool, _shutting_down, and the idle timer, so
# shutdown or idle expiry can kill the worker without waiting on _pool_lock.
# Lock ordering is always _pool_lock -> _pool_state_lock (never the reverse).
_pool_lock = threading.Lock()
_pool_state_lock = threading.Lock()
_pool: Optional[ProcessPoolExecutor] = None
_shutting_down = False
_idle_timer: Optional[threading.Timer] = None
_idle_timer_gen: int = 0
_worker_active_jobs: int = 0
_worker_completed_jobs: int = 0


def _terminate_pool(pool: Optional[ProcessPoolExecutor]) -> None:
    """Kill worker processes and tear down a detached ProcessPoolExecutor."""
    if pool is None:
        return
    for proc in list((getattr(pool, "_processes", None) or {}).values()):
        try:
            proc.kill()
        except Exception:
            pass
    try:
        pool.shutdown(wait=False, cancel_futures=True)
    except Exception:
        pass


def _cancel_idle_timer_locked() -> None:
    global _idle_timer, _idle_timer_gen
    _idle_timer_gen += 1
    if _idle_timer is not None:
        _idle_timer.cancel()
        _idle_timer = None


def _on_worker_idle(expected_gen: int) -> None:
    """Shut down the Docling worker after inactivity to release its ~1.5GB RAM."""
    global _pool, _idle_timer, _worker_completed_jobs
    with _pool_state_lock:
        if expected_gen != _idle_timer_gen or _worker_active_jobs > 0 or _pool is None:
            return
        pool, _pool = _pool, None
        _idle_timer = None
        _worker_completed_jobs = 0
    logger.info(
        "Docling worker idle for %.0fs; shutting down to free memory",
        _WORKER_IDLE_TIMEOUT_SECONDS,
    )
    _terminate_pool(pool)


def _schedule_idle_timer_locked() -> None:
    global _idle_timer, _idle_timer_gen
    _cancel_idle_timer_locked()
    if (
        _pool is None
        or _shutting_down
        or _worker_active_jobs > 0
        or _WORKER_IDLE_TIMEOUT_SECONDS <= 0
    ):
        return
    gen = _idle_timer_gen
    timer = threading.Timer(_WORKER_IDLE_TIMEOUT_SECONDS, _on_worker_idle, args=(gen,))
    timer.daemon = True
    _idle_timer = timer
    timer.start()


def _get_pool() -> ProcessPoolExecutor:
    with _pool_state_lock:
        if _shutting_down:
            raise RuntimeError("figure extraction worker is shut down")
        return _create_pool_locked()


def _create_pool_locked() -> ProcessPoolExecutor:
    global _pool
    if _pool is None:
        from app.core.figure_worker import init_worker

        crash_log = None
        log_dir = os.environ.get("BACKEND_LOG_DIR")
        if log_dir is None and not os.environ.get("RAILWAY_ENVIRONMENT"):
            log_dir = str(Path(__file__).resolve().parents[2] / "logs")
        if log_dir:
            Path(log_dir).mkdir(parents=True, exist_ok=True)
            crash_log = str(Path(log_dir) / "figure_worker_crash.log")
        _pool = ProcessPoolExecutor(
            max_workers=1,
            mp_context=multiprocessing.get_context("spawn"),
            initializer=init_worker,
            initargs=(crash_log,),
        )
    return _pool


def _warm_up_worker() -> None:
    """Start the worker process and load Docling's models in it. Holds
    _pool_lock so a first upload waits for the warm-up instead of its timeout
    counting the model load. Never raises."""
    global _worker_active_jobs
    from app.core.figure_worker import warm_up

    started = time.monotonic()
    with _pool_lock:
        with _pool_state_lock:
            if _shutting_down:
                return
            _worker_active_jobs += 1
            _cancel_idle_timer_locked()
        try:
            loaded = _get_pool().submit(warm_up).result(timeout=_WORKER_TIMEOUT_SECONDS)
        except Exception as e:
            if not _shutting_down:  # killed by shutdown_worker: expected
                logger.warning("Docling worker warm-up failed; models will load on first upload: %s", e)
            _discard_pool()
            return
        finally:
            with _pool_state_lock:
                _worker_active_jobs = max(0, _worker_active_jobs - 1)
                _schedule_idle_timer_locked()
    if loaded:
        logger.info("Docling worker ready in %.1fs", time.monotonic() - started)
    else:
        logger.warning("Docling worker started but its models did not load; see the worker's log")


def shutdown_worker() -> None:
    """Kill the worker process at app shutdown. Also unblocks a warm-up still
    waiting on it, whose thread would otherwise hold up interpreter exit, and
    stops a warm-up that has not started yet from spawning a new worker.
    Never raises."""
    global _shutting_down
    with _pool_state_lock:
        _shutting_down = True
    _discard_pool()


def _discard_pool() -> None:
    """Kill the worker (crashed or hung) so the next call starts a fresh one."""
    global _pool, _worker_completed_jobs
    with _pool_state_lock:
        _cancel_idle_timer_locked()
        _worker_completed_jobs = 0
        pool, _pool = _pool, None
    _terminate_pool(pool)


def _convert_isolated(pdf_path: Path, tmp_dir: Path, source_document: str) -> List[ExtractedFigure]:
    """Run Docling for one PDF in the worker process. Raises on failure.

    Serialized by _pool_lock so the timeout measures this PDF only, and so
    at most one Docling instance (~1.5GB) is resident at a time. The worker is
    shut down after _WORKER_IDLE_TIMEOUT_SECONDS of inactivity and recycled
    after _WORKER_MAX_JOBS conversions to bound native/PyTorch RSS growth.
    """
    global _worker_active_jobs, _worker_completed_jobs, _pool
    from app.core.figure_worker import convert_pdf_figures

    last_error: Optional[BaseException] = None
    with _pool_lock:
        with _pool_state_lock:
            _worker_active_jobs += 1
            _cancel_idle_timer_locked()
        pool_to_recycle: Optional[ProcessPoolExecutor] = None
        completed_ok = False
        try:
            for attempt in range(1, _WORKER_ATTEMPTS + 1):
                future = _get_pool().submit(
                    convert_pdf_figures, str(pdf_path), str(tmp_dir), source_document
                )
                try:
                    records = future.result(timeout=_WORKER_TIMEOUT_SECONDS)
                    completed_ok = True
                    return [ExtractedFigure.model_validate(r) for r in records]
                except BrokenProcessPool as e:
                    logger.warning(
                        "Docling worker crashed on %s (attempt %d/%d); restarting worker",
                        pdf_path.name, attempt, _WORKER_ATTEMPTS,
                    )
                    _discard_pool()
                    last_error = e
                except FutureTimeoutError as e:
                    logger.warning(
                        "Docling timed out after %.0fs on %s; killing worker, skipping figures",
                        _WORKER_TIMEOUT_SECONDS, pdf_path.name,
                    )
                    _discard_pool()
                    raise RuntimeError(
                        f"figure extraction timed out after {_WORKER_TIMEOUT_SECONDS:.0f}s"
                    ) from e
            raise RuntimeError(
                f"Docling worker crashed {_WORKER_ATTEMPTS} times on this PDF"
            ) from last_error
        finally:
            with _pool_state_lock:
                _worker_active_jobs = max(0, _worker_active_jobs - 1)
                if completed_ok:
                    _worker_completed_jobs += 1
                if (
                    _WORKER_MAX_JOBS > 0
                    and _worker_completed_jobs >= _WORKER_MAX_JOBS
                    and _pool is not None
                ):
                    _cancel_idle_timer_locked()
                    _worker_completed_jobs = 0
                    pool_to_recycle, _pool = _pool, None
                else:
                    _schedule_idle_timer_locked()
            if pool_to_recycle is not None:
                logger.info(
                    "Recycling Docling worker after %d conversions to bound memory",
                    _WORKER_MAX_JOBS,
                )
                _terminate_pool(pool_to_recycle)


def extract_figures(pdf_path: Path, documents_dir: Path, *, source_document: str) -> Optional[_FigureBuildResult]:
    """Run Docling on pdf_path (still on disk) into a staging dir under
    documents_dir/figures/.

    The staging dir lives inside documents_dir/figures/ (not the OS temp dir) so
    that if the process is killed between conversion finishing and
    persist_figures() renaming it into place, whatever Docling already found
    is sitting right there in the project, not lost under a system temp
    directory nobody looks at.

    Never raises. Returns None when extraction is disabled or the converter is
    unavailable (no staging dir is created in that case). Otherwise always
    returns a result whose tmp_dir the caller (persist_figures) is responsible
    for consuming (renaming into place) or cleaning up.
    """
    if not ENABLE_FIGURE_EXTRACTION:
        return None
    if ISOLATE_FIGURE_EXTRACTION:
        converter = None  # built inside the worker process
    else:
        converter = _get_doc_converter()
        if converter is None:
            return None

    staging_root = documents_dir / "figures"
    staging_root.mkdir(parents=True, exist_ok=True)
    _sweep_stale_staging_dirs(staging_root)
    tmp_dir = Path(tempfile.mkdtemp(prefix=".extract_", dir=str(staging_root)))

    try:
        if ISOLATE_FIGURE_EXTRACTION:
            figures = _convert_isolated(pdf_path, tmp_dir, source_document)
        else:
            conv_res = converter.convert(str(pdf_path))
            figures = _build_figure_records(
                conv_res.document, tmp_dir, source_document=source_document, pdf_path=pdf_path
            )
    except Exception as e:
        logger.warning("Figure extraction failed for %s: %s", pdf_path.name, e)
        return _FigureBuildResult([], tmp_dir, status="failed", error=str(e))

    try:
        # Best-effort on its own: a bug/failure here must not discard an
        # otherwise-successful extraction (_verify_and_rematch_captions
        # already catches per-call API failures; this is only a last-resort
        # guard against a bug in the orchestration itself).
        figures = _verify_and_rematch_captions(figures, tmp_dir)
    except Exception:
        logger.warning(
            "Caption verification failed for %s; keeping unverified captions",
            pdf_path.name,
            exc_info=True,
        )

    return _FigureBuildResult(figures, tmp_dir, status="ok", error=None)


def persist_figures(
    build_result: Optional[_FigureBuildResult],
    documents_dir: Path,
    doc_stem: str,
    *,
    source_document: str,
) -> Optional[Path]:
    """Finalize build_result's staging dir into documents_dir/figures/{doc_stem}/.

    Writes manifest.json into the staging dir, strips any scratch files not
    named in the manifest so only the wanted images + manifest.json remain,
    then does a single atomic rename of the staging dir into place — there is
    no window where a partially-moved folder can exist.

    Never raises. No-op (no directory created) when build_result is None or has
    no figures. Always cleans up build_result.tmp_dir (a no-op after a
    successful rename, since the dir no longer exists at that path).
    """
    if build_result is None:
        return None
    try:
        if not build_result.figures:
            return None

        for fig in build_result.figures:
            fig.figure_id = f"{doc_stem}_{fig.figure_id}"

        wanted = {fig.image_filename for fig in build_result.figures if fig.image_filename}

        manifest = FigureExtractionManifest(
            source_document=source_document,
            figure_count=len(build_result.figures),
            figures=build_result.figures,
            status=build_result.status,
            error=build_result.error,
        )
        (build_result.tmp_dir / "manifest.json").write_text(
            manifest.model_dump_json(indent=2), encoding="utf-8",
        )

        for f in build_result.tmp_dir.iterdir():
            if f.is_file() and f.name not in wanted and f.name != "manifest.json":
                f.unlink()

        target_dir = documents_dir / "figures" / doc_stem
        if target_dir.exists():
            shutil.rmtree(target_dir, ignore_errors=True)
        os.rename(build_result.tmp_dir, target_dir)  # atomic: same filesystem (both under documents_dir/figures/)
        return target_dir
    except Exception:
        logger.warning(
            "Could not save extracted figures for %s", source_document, exc_info=True
        )
        return None
    finally:
        cleanup_staging_dir(build_result.tmp_dir)
