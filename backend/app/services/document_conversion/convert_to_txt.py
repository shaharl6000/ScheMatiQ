"""Multi-format document to plain-text conversion.

Converts DOCX, DOC, RTF, XLSX, and PDF files to UTF-8 text.

- DOCX: python-docx first, LibreOffice headless fallback
- DOC / RTF: LibreOffice headless
- XLSX: every sheet as CSV under a '## Sheet:' header, capped in size
- PDF: pdfplumber first (in PyMuPDF's line order), OCR fallback (pdf2image + tesseract)

Vendored from Legal_Schema_Generator; adapted for use as a library inside
the ScheMatiQ backend (no CLI entry point, no process-wide signal handlers,
structured logging instead of print()).
"""

from __future__ import annotations

import collections
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unicodedata
from pathlib import Path
from typing import Optional, Tuple

import pdfplumber
import pytesseract
from docx import Document
from pdf2image import convert_from_path
from pdfplumber.utils import DEFAULT_X_TOLERANCE, cluster_objects, dedupe_chars, extract_text

logger = logging.getLogger(__name__)

LIBREOFFICE_EXTENSIONS = {".rtf", ".docx", ".doc"}
PDF_EXTENSION = ".pdf"
SUPPORTED_EXTENSIONS = LIBREOFFICE_EXTENSIONS | {PDF_EXTENSION}


# ---------------------------------------------------------------------------
# LibreOffice helpers
# ---------------------------------------------------------------------------

def get_libreoffice_path() -> str:
    """Return the LibreOffice soffice executable path.

    Raises FileNotFoundError when LibreOffice is not installed.
    """
    candidates = {
        "darwin": "/Applications/LibreOffice.app/Contents/MacOS/soffice",
        "linux": "/usr/bin/soffice",
        "win32": r"C:\Program Files\LibreOffice\program\soffice.exe",
    }
    default_path = candidates.get(sys.platform, "/usr/bin/soffice")
    if os.path.exists(default_path):
        return default_path

    found = shutil.which("soffice")
    if found:
        return found

    raise FileNotFoundError(
        "LibreOffice not found. Install it or add soffice to PATH."
    )


def _run_libreoffice(
    input_path: Path,
    output_dir: Path,
    soffice_path: str,
    *,
    profile_dir: Optional[Path] = None,
    max_retries: int = 3,
) -> Tuple[bool, str]:
    """Run LibreOffice headless to convert *input_path* to text.

    Each call uses its own user-profile directory (under *profile_dir*, or a
    fresh tempdir) so concurrent invocations don't collide.
    """
    cleanup_profile = False
    if profile_dir is None:
        profile_dir = Path(tempfile.mkdtemp(prefix="lo_profile_"))
        cleanup_profile = True

    cmd = [
        soffice_path,
        "--headless",
        f"-env:UserInstallation=file://{profile_dir}",
        "--convert-to", "txt:Text",
        "--outdir", str(output_dir),
        str(input_path),
    ]

    last_error = ""
    try:
        for attempt in range(max_retries):
            try:
                result = subprocess.run(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    timeout=120,
                )
                expected = output_dir / (input_path.stem + ".txt")
                if result.returncode == 0 and expected.exists():
                    return True, f"Converted: {expected}"

                last_error = (result.stderr.decode() if result.stderr else "Unknown error")
            except subprocess.TimeoutExpired:
                last_error = "Conversion timed out after 120 s"
            except Exception as e:
                last_error = str(e)

            if attempt < max_retries - 1:
                time.sleep(2 * (attempt + 1))
    finally:
        if cleanup_profile:
            shutil.rmtree(profile_dir, ignore_errors=True)

    return False, f"LibreOffice conversion failed after {max_retries} attempts: {last_error}"


# ---------------------------------------------------------------------------
# DOCX
# ---------------------------------------------------------------------------

def convert_docx_to_txt(input_path: Path, output_dir: Path) -> Tuple[bool, str]:
    """Extract text from a DOCX using python-docx (paragraphs + tables)."""
    output_path = output_dir / (input_path.stem + ".txt")
    try:
        doc = Document(input_path)
        parts: list[str] = [p.text for p in doc.paragraphs]
        for table in doc.tables:
            for row in table.rows:
                for cell in row.cells:
                    t = cell.text.strip()
                    if t:
                        parts.append(t)
        if not parts:
            return False, "No text extracted from DOCX"
        output_path.write_text("\n".join(parts), encoding="utf-8")
        return True, f"Converted: {output_path}"
    except Exception as e:
        return False, f"DOCX extraction failed: {e}"


# ---------------------------------------------------------------------------
# XLSX
# ---------------------------------------------------------------------------

# A supplementary workbook can hold whole proteomics datasets (tens of millions
# of characters), far past what a model reads with a paper. Each sheet keeps its
# first rows up to XLSX_SHEET_MAX_CHARS, and the workbook stops at XLSX_MAX_CHARS;
# what is left out is noted in the text.
XLSX_SHEET_MAX_CHARS = int(os.environ.get("XLSX_SHEET_MAX_CHARS", "30000"))
XLSX_MAX_CHARS = int(os.environ.get("XLSX_MAX_CHARS", "300000"))


def _cell_text(value) -> str:
    if value is None:
        return ""
    return str(value).strip()


def _sheet_to_csv(sheet, max_chars: int) -> str:
    """The sheet's non-empty rows as CSV, cut after the row that passes max_chars.

    Streams the rows, so a huge sheet is only read up to the cut. Columns empty
    in every row kept are dropped (sheets are often padded with empty columns).
    """
    import csv
    import io

    kept: list[list[str]] = []
    size = 0
    read = 0
    cut = False
    for row in sheet.iter_rows(values_only=True):
        read += 1
        cells = [_cell_text(v) for v in row]
        if not any(cells):
            continue
        if size >= max_chars:
            cut = True
            break
        kept.append(cells)
        size += sum(len(c) + 1 for c in cells)
    if not kept:
        return ""

    width = max(len(r) for r in kept)
    used = [j for j in range(width) if any(j < len(r) and r[j] for r in kept)]
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    for r in kept:
        writer.writerow([r[j] if j < len(r) else "" for j in used])
    if cut:
        # max_row comes from the sheet's stated dimensions and counts empty rows.
        left = (sheet.max_row or 0) - read + 1
        buf.write(f"[... about {left} more rows not included]\n" if left > 0 else "[... more rows not included]\n")
    return buf.getvalue()


def convert_xlsx_to_txt(input_path: Path, output_dir: Path) -> Tuple[bool, str]:
    """Write every sheet of a workbook as CSV under a '## Sheet: name' header.

    Cells are written as stored (no header row inferred: supplementary tables
    often open with title rows), formulas as their last computed value.
    """
    from openpyxl import load_workbook

    output_path = output_dir / (input_path.stem + ".txt")
    try:
        workbook = load_workbook(input_path, read_only=True, data_only=True)
    except Exception as e:
        return False, f"XLSX extraction failed: {e}"
    try:
        parts: list[str] = []
        total = 0
        sheets = workbook.worksheets
        for n, sheet in enumerate(sheets):
            if total >= XLSX_MAX_CHARS:
                omitted = [s.title for s in sheets[n:]]
                parts.append(f"[... {len(omitted)} more sheets not included: {', '.join(omitted)}]")
                break
            rows = _sheet_to_csv(sheet, min(XLSX_SHEET_MAX_CHARS, XLSX_MAX_CHARS - total))
            if not rows:
                continue
            part = f"## Sheet: {sheet.title}\n{rows}"
            parts.append(part.rstrip())
            total += len(part)
        if not parts:
            return False, "No cells in workbook"
        output_path.write_text("\n\n".join(parts) + "\n", encoding="utf-8")
        return True, f"Converted: {output_path}"
    except Exception as e:
        return False, f"XLSX extraction failed: {e}"
    finally:
        # read_only keeps the file open; on Windows the upload could not be deleted after.
        workbook.close()


# ---------------------------------------------------------------------------
# PDF (pdfplumber → OCR fallback)
# ---------------------------------------------------------------------------

_CHARS_PER_PAGE_THRESHOLD = 200

# pdfplumber's default extract_text() reads a page in one top-to-bottom sweep
# across the full page width. On a two-column layout this interleaves the two
# columns word-by-word/line-by-line instead of reading one column fully
# before the other, scrambling sentences that span the interleaving.
# _detect_column_gutter/_extract_page_text_column_aware below detect a
# genuine column gutter (a consistent vertical gap in word positions, not
# just normal ragged-right word spacing) and, only when confident, read the
# left column fully then the right column fully instead.

_MIN_WORDS_FOR_COLUMN_DETECTION = 40
_LINE_CLUSTER_TOLERANCE_PT = 3
_MIN_RAW_GAP_PT = 12  # per-line candidate gap threshold (normal word spacing is ~2-3pt)
_MIN_FINAL_GUTTER_WIDTH_PT = 8  # width required after intersecting the gap across lines
_GUTTER_ZONE_FRACTION = (0.30, 0.70)  # gutter midpoint must fall in the page's middle band
_MIN_GAP_HEIGHT_FRACTION = 0.55  # gap's vertical span / page height
# lines-with-the-gap / lines-within-that-vertical-span. Calibrated against a
# corpus of real research-paper PDFs (not guessed): a genuine two-column page
# -- body prose beside a References-list-style column, or any page with
# short/ragged lines that don't all reach the gutter -- was found with real
# ratios as low as 0.203, and every low-ratio candidate found across the
# corpus was a real two-column page, never a false positive. This metric
# doesn't actually discriminate tables from text (see
# _MIN_AVG_WORDS_PER_LINE_PER_SIDE below for that); false positives are
# guarded against by _MIN_LINES_WITH_GAP, _MIN_GAP_HEIGHT_FRACTION,
# _MIN_SIDE_WORD_FRACTION, and the full-width-straddle veto instead.
_MIN_GAP_LINE_FRACTION = 0.15
_MIN_LINES_WITH_GAP = 8
_MIN_SIDE_WORD_FRACTION = 0.15  # each side must hold a real share of the page's words
# guards against two-column numeric tables (~1 word/line/side). Calibrated
# against the same real-paper corpus: genuine two-column text pages never
# dropped below ~2.4 words/line/side even on their sparsest (References-list)
# column, comfortably above a numeric table's ~1.
_MIN_AVG_WORDS_PER_LINE_PER_SIDE = 2

# ---------------------------------------------------------------------------
# Missing-literal-space-glyph word tolerance
# ---------------------------------------------------------------------------
# Many PDF producers place words via pure glyph positioning with no literal
# space character in the content stream at all. pdfplumber then decides word
# boundaries purely from the geometric gap between adjacent characters vs.
# x_tolerance (default 3pt, absolute); when such a PDF's true inter-word gap
# is smaller than that, words are silently glued together
# ("wordsgluedlikethis"), which breaks anything downstream that needs the
# real source text (e.g. matching an excerpt back to its source for citation
# grounding).
#
# Measured on 80 real papers (268 such pages), gaps scale with the font, so
# they are measured in em (gap / font size): within a word the gap is at most
# ~0.04 em, between words at least ~0.16 em, and almost nothing falls in
# between, whatever the font size. Word gaps of 1.6-2.8pt (a 6-10pt font)
# are below the absolute 3pt default, which glued 317 of 448 papers. So a
# page with no space glyphs splits words at 0.10 em; a page that has them
# keeps pdfplumber's default unchanged.
_MIN_CHARS_FOR_GAP_ANALYSIS = 200  # mirror _CHARS_PER_PAGE_THRESHOLD -- too little text, no reliable signal
# Real glued pages aren't uniformly glued -- parenthetical citations,
# accession-number lists, etc. keep literal spaces even on an otherwise-glued
# page (~1.4-1.7% of characters measured on one), while normal English prose
# is ~15-17% spaces.
_MAX_SPACE_CHAR_FRACTION = 0.05
_WORD_GAP_EM = 0.10


def _detect_column_gutter(
    page: "pdfplumber.page.Page",
    x_tolerance: float = DEFAULT_X_TOLERANCE,
    x_tolerance_ratio: Optional[float] = None,
) -> Optional[Tuple[float, float]]:
    """Return (gutter_x0, gutter_x1) if *page* has a confident two-column
    layout, else None. A pure function of page geometry -- no I/O.
    """
    if getattr(page, "rotation", 0) not in (0, None):
        return None  # rotated pages: x/top axes don't map to visual columns reliably
    if not page.width or not page.height:
        return None  # degenerate/malformed page geometry -- nothing safe to measure

    words = [w for w in page.extract_words(x_tolerance=x_tolerance, x_tolerance_ratio=x_tolerance_ratio)
             if w.get("upright", True)]
    if len(words) < _MIN_WORDS_FOR_COLUMN_DETECTION:
        return None

    lines = cluster_objects(words, "top", _LINE_CLUSTER_TOLERANCE_PT)
    lines = [sorted(line, key=lambda w: w["x0"]) for line in lines]
    line_spans = [(min(w["top"] for w in line), max(w["bottom"] for w in line), line) for line in lines]

    # Per-line candidate gaps wide enough, and roughly centered, to plausibly
    # be a column gutter rather than ordinary word spacing.
    candidates = []  # (x0, x1, top, bottom)
    for top, bottom, line in line_spans:
        for a, b in zip(line, line[1:]):
            gap = b["x0"] - a["x1"]
            if gap < _MIN_RAW_GAP_PT:
                continue
            mid_frac = ((a["x1"] + b["x0"]) / 2) / page.width
            if _GUTTER_ZONE_FRACTION[0] <= mid_frac <= _GUTTER_ZONE_FRACTION[1]:
                candidates.append((a["x1"], b["x0"], top, bottom))

    if not candidates:
        return None

    # Merge candidates whose x-ranges mutually intersect, tracking the running
    # intersection -- this is what narrows ragged-edge per-line gaps down to
    # the one true, tight gutter shared across most lines.
    candidates.sort(key=lambda c: c[0])
    groups: list[dict] = []
    for c in candidates:
        merged = False
        for g in groups:
            new_x0, new_x1 = max(g["x0"], c[0]), min(g["x1"], c[1])
            if new_x1 - new_x0 >= _MIN_FINAL_GUTTER_WIDTH_PT:
                g.update(x0=new_x0, x1=new_x1, top=min(g["top"], c[2]),
                         bottom=max(g["bottom"], c[3]), count=g["count"] + 1)
                merged = True
                break
        if not merged:
            groups.append({"x0": c[0], "x1": c[1], "top": c[2], "bottom": c[3], "count": 1})

    if not groups:
        return None
    best = max(groups, key=lambda g: g["count"])

    if best["x1"] - best["x0"] < _MIN_FINAL_GUTTER_WIDTH_PT:
        return None
    if best["count"] < _MIN_LINES_WITH_GAP:
        return None
    if (best["bottom"] - best["top"]) / page.height < _MIN_GAP_HEIGHT_FRACTION:
        return None

    lines_in_span = [ls for ls in line_spans
                      if ls[0] >= best["top"] - 1 and ls[1] <= best["bottom"] + 1]
    if not lines_in_span or best["count"] / len(lines_in_span) < _MIN_GAP_LINE_FRACTION:
        return None

    mid = (best["x0"] + best["x1"]) / 2

    def _in_span(w: dict) -> bool:
        return w["top"] >= best["top"] - 1 and w["bottom"] <= best["bottom"] + 1

    left_words = [w for w in words if w["x1"] <= mid and _in_span(w)]
    right_words = [w for w in words if w["x0"] >= mid and _in_span(w)]
    total = len(left_words) + len(right_words)
    if total == 0:
        return None
    if (len(left_words) / total < _MIN_SIDE_WORD_FRACTION
            or len(right_words) / total < _MIN_SIDE_WORD_FRACTION):
        return None

    # Guard against two-column numeric tables (a wide gap but few words per
    # line on each side).
    n_lines = max(1, best["count"])
    if (len(left_words) / n_lines < _MIN_AVG_WORDS_PER_LINE_PER_SIDE
            or len(right_words) / n_lines < _MIN_AVG_WORDS_PER_LINE_PER_SIDE):
        return None

    # _MIN_GAP_LINE_FRACTION tolerates some lines within the gutter's
    # vertical span not having the gap -- but a line that's genuinely
    # full-width (a caption, table row, or equation spanning the whole
    # page) has a word straddling `mid` itself. within_bbox only keeps
    # objects FULLY inside a bbox, so such a word would fall in neither the
    # left nor the right crop and be silently dropped from the output. Bail
    # out to today's plain extract_text() rather than lose text.
    if any(w["x0"] < mid < w["x1"] for w in words if _in_span(w)):
        return None

    return best["x0"], best["x1"]


def _page_lacks_space_glyphs(page: "pdfplumber.page.Page") -> bool:
    """True when *page* has substantial text but essentially no literal
    space glyphs, so its word boundaries come from geometry alone."""
    if getattr(page, "rotation", 0) not in (0, None):
        return False  # rotated pages: same axis-reliability caveat as _detect_column_gutter
    text_chars = [c for c in (getattr(page, "chars", None) or []) if c.get("upright", True)]
    if len(text_chars) < _MIN_CHARS_FOR_GAP_ANALYSIS:
        return False
    space_count = sum(1 for c in text_chars if c["text"].isspace())
    return space_count / len(text_chars) <= _MAX_SPACE_CHAR_FRACTION


def _word_tolerance(page: "pdfplumber.page.Page") -> dict:
    """pdfplumber word-splitting arguments for *page*: 0.10 em on a page
    with no space glyphs, pdfplumber's default otherwise."""
    try:
        if _page_lacks_space_glyphs(page):
            return {"x_tolerance": DEFAULT_X_TOLERANCE, "x_tolerance_ratio": _WORD_GAP_EM}
    except Exception:
        logger.debug("Space-glyph check failed, using pdfplumber's default", exc_info=True)
    return {"x_tolerance": DEFAULT_X_TOLERANCE, "x_tolerance_ratio": None}


def _extract_page_text_column_aware(page: "pdfplumber.page.Page") -> str:
    """Extract a page's text, reading a confidently-detected two-column page
    column-major (full left column, then full right column) instead of
    pdfplumber's default row-major sweep. Single-column pages -- and any page
    where no confident column gutter is found -- are extracted exactly as
    `page.extract_text()` would today.

    Column detection and splitting run on arbitrary, uncontrolled real-world
    PDFs (malformed fonts/encodings, degenerate geometry); any unexpected
    failure there falls back to today's plain extraction rather than
    failing the whole document's conversion.
    """
    try:
        tolerance = _word_tolerance(page)
        gutter = _detect_column_gutter(page, **tolerance)
        if gutter is None:
            return page.extract_text(**tolerance) or ""

        mid = (gutter[0] + gutter[1]) / 2
        # The page box need not start at (0, 0) (seen: (9, -9, 603, 774));
        # a crop reaching outside it raises, which used to silently drop the
        # page to the plain fallback below.
        x0, top, x1, bottom = page.bbox
        left = page.within_bbox((x0, top, mid, bottom)).extract_text(**tolerance) or ""
        right = page.within_bbox((mid, top, x1, bottom)).extract_text(**tolerance) or ""

        # Cheap RTL accommodation: if most words on the page are RTL-directed,
        # the visually-first column is the right one.
        words = page.extract_words(**tolerance)
        if words and sum(1 for w in words if w.get("direction") == "rtl") / len(words) > 0.5:
            left, right = right, left

        return "\n\n".join(t for t in (left, right) if t)
    except Exception:
        # Silent-but-observable: falling back here is always safe (today's
        # exact behavior), but silently swallowing every exception with no
        # trace at all would let a real regression in the detection logic
        # run at effectively 100% failure rate, forever, with no signal
        # that the column-aware path is even being exercised.
        logger.debug("Column-aware extraction failed, falling back to plain extract_text()", exc_info=True)
        try:
            return page.extract_text(**_word_tolerance(page)) or ""
        except Exception:
            return page.extract_text() or ""


# ---------------------------------------------------------------------------
# Reading order from the PDF's own text lines
# ---------------------------------------------------------------------------
# The gutter search above needs one vertical gap through most of the page, so
# it misses the columns of any page with a full-width title, figure or table:
# of 4,636 pages in a 415-paper corpus, 71% were read straight across both
# columns ("Php4 acts as a neg- oxidative DNA damage"). PyMuPDF groups a
# page's text into blocks and lines in the order the PDF draws them, which
# for typeset papers is column by column. Its characters are not used,
# though: it decodes fonts without a Unicode map silently wrong ("importin
# a/b" for α/β, control characters for Greek), where pdfminer with the
# glyph-name fallbacks below reads them right. So PyMuPDF supplies only the
# lines and their order, and each line's text is built from the pdfplumber
# characters inside it. Building text line by line also keeps apart two
# lines that overlap vertically, which pdfplumber's own line grouping merges
# letter by letter ("phosphthorey lUatnediveNrrsfi2tyY").

_ALIGN_WINDOW = 12  # characters per run used to align the two libraries' coordinates
_MIN_ALIGNED_RUNS = 3
_MAX_ALIGN_SPREAD_PT = 1.5
# Upright characters no PyMuPDF line covers. Above this share the lines do not
# describe the page, and the page is read the old way.
_MAX_UNPLACED_FRACTION = 0.02
_LINE_SLACK_PT = 1.0
# A line this long with no space glyph is split at 0.10 em (_WORD_GAP_EM);
# a shorter one ("p-S74-Cdc6", "N1") may well be a single word.
_MIN_CHARS_FOR_LINE_GAP_ANALYSIS = 15

try:
    import pymupdf
except ImportError:  # optional: without it, every page is read the old way
    pymupdf = None

# MuPDF is not thread-safe, not even for separate documents, and conversions
# run in worker threads (asyncio.to_thread), so every PyMuPDF call -- here and
# in pdf_utils -- is made under this lock.
PYMUPDF_LOCK = threading.Lock()


def _open_layout_document(input_path: Path):
    """The PDF opened with PyMuPDF for its line layout, or None."""
    if pymupdf is None:
        return None
    try:
        with PYMUPDF_LOCK:
            return pymupdf.open(input_path)
    except Exception:
        logger.debug("PyMuPDF could not open %s; using the gutter search only", input_path.name, exc_info=True)
        return None


def _layout_page_count(layout_doc) -> Optional[int]:
    try:
        with PYMUPDF_LOCK:
            return layout_doc.page_count
    except Exception:
        return None


def _close_layout_document(layout_doc) -> None:
    """Close the PyMuPDF document; never raises (it runs in a finally, where an
    error would hide the conversion's own result or exception)."""
    if layout_doc is None:
        return
    try:
        with PYMUPDF_LOCK:
            layout_doc.close()
    except Exception:
        logger.debug("PyMuPDF could not close a document", exc_info=True)


def _rawdict_chars(blocks) -> list:
    """All characters of a PyMuPDF rawdict's text blocks, spaces included."""
    return [ch for block in blocks if block.get("type") == 0
            for line in block["lines"] for span in line["spans"] for ch in span["chars"]]


def _page_line_layout(layout_doc, index: int) -> Optional[Tuple[list, list, list]]:
    """PyMuPDF's upright text lines on page *index* -- (line bboxes in reading
    order, their non-space characters, and -- when the clip path hides some
    text -- (every character shown, every character hidden)) as plain data,
    or None.

    PyMuPDF leaves out text outside the clip path, as a viewer does;
    pdfplumber keeps it. MDPI embeds each figure as a page of the review
    manuscript clipped to the figure, so every figure page carried that
    page's hidden text too ("Viruses 2023, 15, x FOR PEER REVIEW"), and the
    paper's text came out twice, once glued ("whichservedasaloadingcontrol").
    The characters PyMuPDF finds only with clipping off are those."""
    try:
        with PYMUPDF_LOCK:
            layout_page = layout_doc[index]
            if layout_page.rotation:
                return None
            blocks = layout_page.get_text("rawdict")["blocks"]
            clip_flag = getattr(pymupdf, "TEXT_MEDIABOX_CLIP", 0)
            unclipped = (layout_page.get_text("rawdict", flags=pymupdf.TEXTFLAGS_RAWDICT & ~clip_flag)["blocks"]
                         if clip_flag else None)
    except Exception:
        logger.debug("PyMuPDF could not lay out page %d", index + 1, exc_info=True)
        return None
    lines, layout_chars = [], []
    for block in blocks:
        if block.get("type") != 0:
            continue
        for line in block["lines"]:
            cos, sin = line["dir"]
            if cos <= 0 or abs(sin) > 1e-3:
                continue  # rotated text: left to the leftover pass of _extract_page_text_by_lines
            lines.append(line["bbox"])
            layout_chars.extend(ch for span in line["spans"] for ch in span["chars"] if not ch["c"].isspace())
    clipped = None
    if unclipped:
        shown_chars = _rawdict_chars(blocks)
        shown = collections.Counter((round(ch["bbox"][0], 1), round(ch["bbox"][1], 1), ch["c"]) for ch in shown_chars)
        hidden = []
        for ch in _rawdict_chars(unclipped):
            key = (round(ch["bbox"][0], 1), round(ch["bbox"][1], 1), ch["c"])
            if shown[key]:
                shown[key] -= 1
            else:
                hidden.append(ch)
        if hidden:
            clipped = (shown_chars, hidden)
    return lines, layout_chars, clipped


def _coordinate_offset(chars: list, layout_chars: list) -> Optional[Tuple[float, float]]:
    """(dx, dy) that turns a PyMuPDF position into pdfplumber's, or None.

    The two measure from different page boxes (seen: 9pt apart, either way
    vertically), so the offset is read off character runs both libraries
    decode the same, rather than derived from the boxes. A run that occurs
    more than once (repeated text) votes for each occurrence; only the true
    offset collects a vote from most runs.
    """
    def joined(items, key):
        # A character's text can be longer than one letter ("ﬃ", "(cid:12)").
        owner = [k for k, item in enumerate(items) for _ in item[key]]
        return "".join(item[key] for item in items), owner

    text, text_owner = joined(chars, "text")
    layout_text, layout_owner = joined(layout_chars, "c")
    step = max(_ALIGN_WINDOW, len(layout_text) // 30)
    candidates = []  # one list of (dx, dy) per run
    for i in range(0, len(layout_text) - _ALIGN_WINDOW, step):
        run = layout_text[i:i + _ALIGN_WINDOW]
        b = layout_chars[layout_owner[i]]
        found = []
        j = text.find(run)
        while j >= 0 and len(found) < 50:
            a = chars[text_owner[j]]
            found.append((a["x0"] - b["bbox"][0], (a["top"] + a["bottom"]) / 2 - (b["bbox"][1] + b["bbox"][3]) / 2))
            j = text.find(run, j + 1)
        if found:
            candidates.append(found)
    best, best_votes = None, 0
    for found in candidates:
        for dx, dy in found:
            votes = sum(any(abs(dx - x) <= _MAX_ALIGN_SPREAD_PT and abs(dy - y) <= _MAX_ALIGN_SPREAD_PT for x, y in other)
                        for other in candidates)
            if votes > best_votes:
                best, best_votes = (dx, dy), votes
    if best is None or best_votes < max(_MIN_ALIGNED_RUNS, len(candidates) // 2):
        return None
    return best


def _line_word_tolerance(line_chars: list, page_tolerance: dict) -> dict:
    """Word-splitting arguments for one line: 0.10 em when the line has no
    space glyphs, else the page's.

    The page-level check misses a page whose body text has no space glyphs
    but whose figure labels are full of them (Cdc6, p. 8: 16% spaces on the
    page, 0% in every body and caption line), so its 6-8pt text, with word
    gaps of ~0.25 em but under the 3pt default, came out glued
    ("thecytoplasm.Cytoplasmiclocation"). On 415 papers this rule split 367
    lines and cut no word in two.

    A line with a stray space glyph or two counts too, as a page does
    (_MAX_SPACE_CHAR_FRACTION): MDPI captions put one after "Figure 1." and
    draw the rest word by word ("Figure1. EBOVVP24undergoesnucleocytoplasmic").
    """
    if len(line_chars) >= _MIN_CHARS_FOR_LINE_GAP_ANALYSIS:
        spaces = sum(1 for c in line_chars if c["text"].isspace())
        if spaces / len(line_chars) <= _MAX_SPACE_CHAR_FRACTION:
            return {**page_tolerance, "x_tolerance_ratio": _WORD_GAP_EM}
    return page_tolerance


def _extract_page_text_by_lines(page: "pdfplumber.page.Page", line_layout: Tuple[list, list]) -> Optional[str]:
    """The page's text in PyMuPDF's line order (from _page_line_layout), built
    from pdfplumber's characters; None when the lines cannot be trusted to
    cover the page."""
    if getattr(page, "rotation", 0) not in (0, None):
        return None
    lines, layout_chars = line_layout[:2]
    upright = [c for c in page.chars if c.get("upright", True)]
    visible = [c for c in upright if not c["text"].isspace()]
    if not visible:
        return None
    offset = _coordinate_offset(visible, layout_chars)
    if offset is None:
        return None
    dx, dy = offset
    lines = [(x0 + dx, y0 + dy, x1 + dx, y1 + dy) for x0, y0, x1, y1 in lines]

    by_row: dict = {}
    for k, (_, y0, _, y1) in enumerate(lines):
        for row in range(int(y0 - _LINE_SLACK_PT), int(y1 + _LINE_SLACK_PT) + 1):
            by_row.setdefault(row, []).append(k)
    placed: list[list] = [[] for _ in lines]
    leftover = [c for c in page.chars if not c.get("upright", True)]
    unplaced = 0
    for c in upright:
        cx, cy = (c["x0"] + c["x1"]) / 2, (c["top"] + c["bottom"]) / 2
        candidates = [k for k in by_row.get(int(cy), ())
                      if lines[k][0] - _LINE_SLACK_PT <= cx <= lines[k][2] + _LINE_SLACK_PT
                      and lines[k][1] - _LINE_SLACK_PT <= cy <= lines[k][3] + _LINE_SLACK_PT]
        if candidates:
            placed[min(candidates, key=lambda k: abs((lines[k][1] + lines[k][3]) / 2 - cy))].append(c)
        elif not c["text"].isspace():
            leftover.append(c)
            unplaced += 1
    if unplaced / len(visible) > _MAX_UNPLACED_FRACTION:
        return None

    tolerance = _word_tolerance(page)
    out = []
    for line_chars in placed:
        if line_chars:
            # Figure labels are often drawn twice in place; one line built from
            # both copies interleaves them ("pp--SS7744--CCddcc66"). The
            # tolerance stays under a narrow letter's width ("ll" at 5pt is
            # ~1.1pt apart), so real double letters are kept.
            line_chars = dedupe_chars(line_chars, tolerance=0.5)
            text = extract_text(line_chars, **_line_word_tolerance(line_chars, tolerance)).replace("\n", " ").strip()
            if text:
                out.append(text)
    if leftover:
        # Rotated or unplaced text (a sidebar, a stray label): kept, at the end.
        text = _extract_leftover_text(leftover, tolerance)
        if text:
            out.append(text)
    return "\n".join(out)


def _extract_leftover_text(chars: list, tolerance: dict) -> str:
    """Text of characters no upright line took: stray upright ones, then
    rotated ones in their own reading direction.

    pdfplumber reads all rotated text top to bottom, so a y-axis label turned
    90° counterclockwise, read bottom to top, came out backwards ("losotyC"),
    and doubled where the label is drawn twice in place ("lloossoottyyCC").
    The text matrix gives the direction: its second entry is positive when
    the baseline runs up the page."""
    chars = dedupe_chars(chars, tolerance=0.5)
    groups = (
        ([c for c in chars if c.get("upright", True)], {}),
        ([c for c in chars if not c.get("upright", True) and c.get("matrix", (1, 0))[1] > 0],
         {"char_dir_rotated": "btt", "line_dir_rotated": "ltr"}),
        ([c for c in chars if not c.get("upright", True) and c.get("matrix", (1, 0))[1] <= 0],
         {"char_dir_rotated": "ttb", "line_dir_rotated": "rtl"}),
    )
    texts = (extract_text(group, **tolerance, **directions).strip() for group, directions in groups if group)
    return "\n".join(text for text in texts if text)


_SAME_CHAR_PT = 0.4  # how far apart the two libraries may place one character


def _drop_off_page_chars(page: "pdfplumber.page.Page") -> None:
    """Remove from *page* (in place) the characters whose centre lies outside
    the page box, which no viewer shows: the rest of the manuscript page an
    MDPI figure is cut from runs past the page's edges."""
    x0, top, x1, bottom = page.bbox
    chars = page.chars

    def on_page(c: dict) -> bool:
        cx, cy = (c["x0"] + c["x1"]) / 2, (c["top"] + c["bottom"]) / 2
        return x0 - 1 <= cx <= x1 + 1 and top - 1 <= cy <= bottom + 1

    kept = [c for c in chars if on_page(c)]
    if len(kept) < len(chars):
        chars[:] = kept


def _drop_clipped_chars(page: "pdfplumber.page.Page", line_layout: tuple) -> None:
    """Remove from *page* (in place, as _decode_symbol_font_chars does) the
    upright characters a viewer does not show because the clip path hides
    them: those PyMuPDF finds only with clipping off (_page_line_layout).

    Hidden text can lie right over the shown text (MDPI's manuscript page
    under the paper's own), so each pdfplumber character is matched to one
    PyMuPDF character by position and text, a shown one first."""
    if len(line_layout) < 3 or not line_layout[2]:
        return
    _, layout_chars, (shown_chars, hidden) = line_layout
    chars = page.chars
    visible = [c for c in chars if c.get("upright", True) and not c["text"].isspace()]
    offset = _coordinate_offset(visible, layout_chars) if visible else None
    if offset is None:
        return
    dx, dy = offset

    def by_row(items) -> dict:
        rows: dict = {}
        for ch in items:
            x0, y0, _, y1 = ch["bbox"]
            entry = [x0 + dx, (y0 + y1) / 2 + dy, ch["c"], False]  # last: taken
            rows.setdefault(round(entry[1]), []).append(entry)
        return rows

    shown_rows, hidden_rows = by_row(shown_chars), by_row(hidden)

    def take(rows: dict, c: dict) -> bool:
        cy = (c["top"] + c["bottom"]) / 2
        near = [e for row in (round(cy) - 1, round(cy), round(cy) + 1) for e in rows.get(row, ())
                if not e[3] and abs(e[0] - c["x0"]) <= _SAME_CHAR_PT and abs(e[1] - cy) <= 1.0]
        match = next((e for e in near if e[2] == c["text"]), near[0] if near else None)
        if match is None:
            return False
        match[3] = True
        return True

    kept = []
    for c in chars:
        if not c.get("upright", True) or take(shown_rows, c) or not take(hidden_rows, c):
            kept.append(c)
    if len(kept) < len(chars):
        chars[:] = kept


def _extract_page_text(page: "pdfplumber.page.Page", line_layout: Optional[tuple] = None) -> str:
    """A page's text: in the PDF's own line order when PyMuPDF's layout covers
    the page, otherwise through the gutter search."""
    try:
        _decode_symbol_font_chars(page)
        _attach_floating_accents(page)
    except Exception:
        logger.debug("Symbol font decoding failed", exc_info=True)
    try:
        _drop_off_page_chars(page)
    except Exception:
        logger.debug("Dropping off-page text failed", exc_info=True)
    if line_layout is not None:
        try:
            _drop_clipped_chars(page, line_layout)
        except Exception:
            logger.debug("Dropping clipped text failed", exc_info=True)
        try:
            text = _extract_page_text_by_lines(page, line_layout)
            if text is not None:
                return text
        except Exception:
            logger.debug("Line-order extraction failed, using the gutter search", exc_info=True)
    return _extract_page_text_column_aware(page)


# ---------------------------------------------------------------------------
# Symbol font characters
# ---------------------------------------------------------------------------
# A Symbol / SymbolGreek font with a ToUnicode map often maps its codes into
# the Private Use Area at U+F000 + code (Microsoft's convention), so "10 μm"
# came out as "10 U+F06Dm" and "α-actinin" as "U+F061-Actinin". Read such a
# character by Adobe's Symbol encoding instead. Codes for bracket and arrow
# pieces are left out.
_SYMBOL_ENCODING = {
    **{code: chr(code) for code in range(0x20, 0x7F)},
    0x22: "∀", 0x24: "∃", 0x27: "∋", 0x2A: "∗", 0x2D: "−", 0x40: "≅",
    **dict(zip(range(0x41, 0x5B), "ΑΒΧΔΕΦΓΗΙϑΚΛΜΝΟΠΘΡΣΤΥςΩΞΨΖ")),
    0x5C: "∴", 0x5E: "⊥",
    **dict(zip(range(0x61, 0x7B), "αβχδεφγηιϕκλμνοπθρστυϖωξψζ")),
    0x7E: "∼",
    0xA1: "ϒ", 0xA2: "′", 0xA3: "≤", 0xA4: "⁄", 0xA5: "∞", 0xA6: "ƒ", 0xA7: "♣", 0xA8: "♦", 0xA9: "♥",
    0xAA: "♠", 0xAB: "↔", 0xAC: "←", 0xAD: "↑", 0xAE: "→", 0xAF: "↓", 0xB0: "°", 0xB1: "±", 0xB2: "″",
    0xB3: "≥", 0xB4: "×", 0xB5: "∝", 0xB6: "∂", 0xB7: "•", 0xB8: "÷", 0xB9: "≠", 0xBA: "≡", 0xBB: "≈",
    0xBC: "…", 0xC0: "ℵ", 0xC4: "⊗", 0xC5: "⊕", 0xC6: "∅", 0xC7: "∩", 0xC8: "∪", 0xC9: "⊃", 0xCA: "⊇",
    0xCC: "⊂", 0xCD: "⊆", 0xCE: "∈", 0xCF: "∉", 0xD0: "∠", 0xD1: "∇", 0xD2: "®", 0xD3: "©", 0xD4: "™",
    0xD5: "∏", 0xD6: "√", 0xD7: "⋅", 0xD8: "¬", 0xD9: "∧", 0xDA: "∨", 0xDB: "⇔", 0xDC: "⇐", 0xDD: "⇑",
    0xDE: "⇒", 0xDF: "⇓", 0xE0: "◊", 0xE1: "〈", 0xE2: "®", 0xE3: "©", 0xE4: "™", 0xE5: "∑", 0xF1: "〉",
    0xF2: "∫",
}
_SYMBOL_FONT = re.compile(r"(?:^|\+)Symbol", re.IGNORECASE)
_CALIBRI_FONT = re.compile(r"Calibri(?:-\w+)?$")
# Adobe's Private Use assignments for the Symbol font's sans and serif signs
# and its horizontal arrow extender, drawn as a dash ("heterodimer — namely").
_ADOBE_PRIVATE_USE = {
    "\uf6d9": "©", "\uf6da": "®", "\uf6db": "™",
    "\uf8e7": "—", "\uf8e8": "®", "\uf8e9": "©", "\uf8ea": "™",
}


def _decode_symbol_font_chars(page: "pdfplumber.page.Page") -> None:
    """Replace Private Use Area characters on *page* in place (pdfplumber
    caches the page's chars, so every later read sees them): a Symbol font's,
    and those of the fonts in _UNNAMED_CODE_GLYPHS, whose ToUnicode maps put
    each code at U+E000 + code (U+E061 for α in Math Pi One). Also Adobe's own
    Private Use characters (the copyright sign in "© The Rockefeller
    University Press"), the "ti" ligature of CID-keyed Calibri, which its
    ToUnicode map leaves out, and soft hyphens, which on a page are drawn
    hyphens ("CRM1­dependent")."""
    for c in page.chars:
        text = c["text"]
        fontname = c.get("fontname", "")
        if text == "(cid:415)" and _CALIBRI_FONT.search(fontname):
            c["text"] = "ti"
        if len(text) != 1:
            continue
        if text in _ADOBE_PRIVATE_USE:
            c["text"] = _ADOBE_PRIVATE_USE[text]
        elif text == "\u00ad":
            c["text"] = "-"
        elif 0xF020 <= ord(text) <= 0xF0FF and _SYMBOL_FONT.search(fontname):
            c["text"] = _SYMBOL_ENCODING.get(ord(text) - 0xF000, text)
        elif 0xE020 <= ord(text) <= 0xE0FF:
            c["text"] = _unnamed_code_glyphs(_SUBSET_PREFIX.sub("", fontname)).get(ord(text) - 0xE000, text)


# ---------------------------------------------------------------------------
# Accents drawn over their letter
# ---------------------------------------------------------------------------
# TeX and some Elsevier fonts build an accented letter from two glyphs, the
# accent placed over the letter, so it came out beside it: "ˇZemgulyt_e",
# "Vuka≤sinovi´c", "BP Clonase R◯". The accent is recognised by overlapping
# its letter, which no character of its own does.
_FLOATING_ACCENTS = {
    "`": "̀", "´": "́", "ˆ": "̂", "˜": "̃", "¯": "̄", "˘": "̆",
    "˙": "̇", "¨": "̈", "˚": "̊", "˝": "̋", "ˇ": "̌", "¸": "̧", "˛": "̨",
}
_CM_ROMAN_FONT = re.compile(r"(?:TeX_)?CM_Roman(?:_\w+)?$")
_ENCIRCLED = {"R": "®", "C": "©"}


def _accent_mark(c: dict) -> Optional[str]:
    """The combining mark *c* stands for when it is drawn over a letter."""
    text = c["text"]
    if text in _FLOATING_ACCENTS:
        return _FLOATING_ACCENTS[text]
    font = _SUBSET_PREFIX.sub("", c.get("fontname", ""))
    if text == "≤" and _CMSY_FONT.match(font):
        return "̌"  # AdvP4C4E59's C20 is the caron, cmsy's ≤ elsewhere
    if text == "_" and _CM_ROMAN_FONT.match(font):
        return "̇"  # OT1 has no underscore; 95 is the dot accent
    if text == "◯":
        return "⃝"
    return None


def _attach_floating_accents(page: "pdfplumber.page.Page") -> None:
    """Put each accent drawn over a neighbouring letter on that letter
    ("Ž", "ć", "®"), in place, and drop the accent's own character."""
    chars = page.chars
    attached = set()
    for i, c in enumerate(chars):
        mark = _accent_mark(c)
        width = c["x1"] - c["x0"]
        if mark is None or width <= 0 or not c.get("upright", True):
            continue
        for j in (i + 1, i - 1):
            if not 0 <= j < len(chars) or j in attached:
                continue
            base = chars[j]
            if len(base["text"]) != 1 or not base["text"].isalpha() or not base.get("upright", True):
                continue
            overlap = min(c["x1"], base["x1"]) - max(c["x0"], base["x0"])
            if overlap < 0.5 * min(width, base["x1"] - base["x0"]):
                continue
            if abs(base["bottom"] - c["bottom"]) > max(c["size"], base["size"]):
                continue
            if mark == "⃝":
                if base["text"] not in _ENCIRCLED:
                    continue
                base["text"] = _ENCIRCLED[base["text"]]
            else:
                base["text"] = unicodedata.normalize("NFC", base["text"] + mark)
            attached.add(i)
            break
    if attached:
        chars[:] = [c for k, c in enumerate(chars) if k not in attached]


# ---------------------------------------------------------------------------
# Unreadable text layer
# ---------------------------------------------------------------------------
# Some PDFs (typically older papers, e.g. made by Acrobat Distiller 4) embed
# subset fonts with a private encoding and no ToUnicode map. The page renders
# fine, but its text layer has no recoverable characters: pdfplumber returns
# "(cid:N)" placeholders, mixed with arbitrary punctuation where letters
# should be. Such a page looks full of text to the chars-per-page check, so it
# never reached OCR and the garbage was passed on as the paper's text.
# A normal paper has at most a handful of (cid:N) glyphs (an odd symbol), far
# below this fraction; an unmapped-font paper is mostly (cid:N).
#
# The common case is recoverable without OCR: such fonts name each glyph
# "C<n>" in their /Differences encoding, where n is the character's code in
# Adobe StandardEncoding ("C86" is "V", "C174" the "fi" ligature). pdfminer
# does not know these names and gives up; _install_glyph_name_fallbacks
# teaches it to read them. Whatever stays unreadable goes to OCR.
#
# The same gap loses Greek letters and math symbols in many otherwise
# readable papers: the Linotype Mathematical Pi / Universal Greek fonts used
# by several journals (JBC, MCB, PNAS) name their glyphs "H<n>", so "IκB"
# came out as "I(cid:1)B". _MATH_PI_GLYPHS maps the names seen in this
# corpus. Each entry was read off its context in real papers (H9253 in
# "[γ-32P]ATP", H11006 in "mean ± SD"); the Greek letters run in order from
# H9251 (α), with H9269 the final sigma, and the capitals from H9001 (Α).
# Names whose meaning was not clear from context are left out and stay
# (cid:N). Fonts with no /Encoding carry these names in their embedded font
# program instead, and some map them to Private Use Area characters in their
# ToUnicode map (U+E061 for α); both are read the same way.

_CID_GLYPH = re.compile(r"\(cid:\d+\)")
_MAX_CID_GLYPH_FRACTION = 0.2
_C_NUMBER_GLYPH = re.compile(r"C(\d{2,3})")

_MATH_PI_GLYPHS = {
    # Greek capitals, alphabetical from H9001
    **{f"H{9001 + i}": letter for i, letter in enumerate("ΑΒΓΔΕΖΗΘΙΚΛΜΝΞΟΠΡΣΤΥΦΧΨΩ")},
    # Greek lowercase, alphabetical from H9251
    **{f"H{9251 + i}": letter for i, letter in enumerate("αβγδεζηθικλμνξοπρσςτυφχψω")},
    # The variant phi and epsilon, as the plain letters so that searches for
    # "14-3-3ε" or "φ-x-x-φ" find them.
    "H9278": "φ", "H9280": "ε",
    # Math and typographic symbols
    "H11001": "+", "H11002": "−", "H11003": "×", "H11005": "=", "H11006": "±",
    "H11011": "∼", "H11015": "≈", "H11021": "<", "H11022": ">",
    "H11032": "′", "H11033": "″", "H11034": "°", "H11349": "≤", "H11350": "≥",
    "H11541": "′", "H11545": "+", "H11546": "−", "H11569": "*", "H11601": "∼",
    "H17015": "©", "H18528": "–", "H20841": "|", "H20862": "/", "H23041": "®",
}
# Math names pdfminer's glyph list does not have (MathTime's MTSY / MTMI, TeX's
# cmsy): "5′-CTAG", "pΔR8.9", and NES consensus patterns ("Φ1-X2-3-Φ2").
# Also cmsy's asterisk ("∗∗P < 0.01") and big circle, which the paper draws
# around a letter for "BP Clonase®" (_attach_floating_accents joins them), and
# Frontiers' AdvminionSymbols "equals" (not the glyph list's "equal"): "(n = 3)".
_MATH_GLYPH_NAMES = {
    "prime": "′", "Phi1": "Φ", "Psi1": "Ψ", "Delta1": "Δ",
    "asteriskmath": "∗", "circlecopyrt": "◯", "equals": "=",
}

# TeX's Computer Modern fonts by code, for subsets that carry no glyph names
# and a ToUnicode map with U+FFFD (or nothing) below 32. Seen in PLOS, Cell
# Press and eLife papers: "(∗∗P < 0.01)" and "×10−6" in CM_Maths_Symbols (cmsy),
# "Žemgulytė" and "Cornățeanu" in TeX_CM_Roman (OT1, whose accents
# _attach_floating_accents puts on their letters).
_CMSY_CODES = dict(enumerate("−·×∗÷⋄±∓⊕⊖⊗⊘⊙◯∘•≍≡⊆⊇≤≥⪯⪰∼≈⊂⊃≪≫≺≻"))
_CMMI_CODES = dict(enumerate("ΓΔΘΛΞΠΣΥΦΨΩαβγδϵζηθικλμνξπρστυϕχ"))
_OT1_CODES = {
    **dict(enumerate("ΓΔΘΛΞΠΣΥΦΨΩ")),
    11: "ff", 12: "fi", 13: "fl", 14: "ffi", 15: "ffl", 16: "ı", 17: "ȷ",
    18: "`", 19: "´", 20: "ˇ", 21: "˘", 22: "¯", 23: "˚", 24: "¸",
    25: "ß", 26: "æ", 27: "œ", 28: "ø", 29: "Æ", 30: "Œ", 31: "Ø",
}

# Glyph names that mean something else in one font family; they take
# precedence over every other rule. Read off context in this corpus: MTSY's
# triangle is the deletion Δ ("α-adducinΔ377-371"); AdvTimes' C128 the ff
# ligature ("diﬀerent", not a control character); AdvBMa1's dash and plus in
# "95 (2003) 23–33" and "Tel.: +1-785"; AdvMT_RM's capitals are at their TeX
# (OT1) positions ("NES consensus Φ-x2–3-Φ"); Calibri's glyph 415 is the "ti"
# ligature ("β-actin", "ratio").
_FONT_GLYPH_NAMES = (
    (re.compile(r"MTSY$"), {"triangle": "Δ"}),
    (re.compile(r"AdvTimes(?:-\w+)?$"), {"C128": "ff"}),
    (re.compile(r"AdvBMa1$"), {"C1": "–", "C27": "+"}),
    (re.compile(r"AdvMT_RM$"), {f"C{i}": letter for i, letter in enumerate("ΓΔΘΛΞΠΣΥΦΨΩ")}),
    (_CALIBRI_FONT, {"g415": "ti"}),
    # AdvP4C4E59's C19 is the acute accent, at its TeX text-font (OT1)
    # position, not cmsy's ⊇: "Gómez-Orte", "Vukašinović" (Elsevier).
    (re.compile(r"AdvP4C4E\d+$"), {"C19": "´"}),
    # A SymbolMT subset naming its glyphs by glyph index: the index is the
    # Symbol code minus 29 ("g80" is code 109, μ: "Distance (μm)", EMBO).
    (re.compile(r"SymbolMT$"), {f"g{code - 29}": glyph for code, glyph in _SYMBOL_ENCODING.items() if code > 0x20}),
)


# Elsevier's "Adv" math fonts name their glyphs "C<n>" with n below 32: the
# position in TeX's math symbol font (cmsy), not a character code. Read off
# context in this corpus ("−80 °C", "16000 × g", "***P", "n ≥ 3", "∼2 mg").
# AdvBMa1 also uses small C<n> names but for other glyphs, so it is not matched.
# Elsevier's AdvSymbol names its glyphs by their Symbol code ("C97" is α,
# "C109" μ, "C68" Δ), so StandardEncoding gave "importin a" and "10 mg".
_CMSY_FONT = re.compile(r"Adv(?:P4C4E\d+|P4C9543|MT_SY|MacMthSy)$")
_CMSY_GLYPHS = {0: "−", 1: "·", 2: "×", 3: "∗", 6: "±", 14: "°", 20: "≤", 21: "≥", 24: "∼", 25: "≈"}
_ADV_SYMBOL_FONT = re.compile(r"AdvSymbolb?$")

# Fonts whose codes carry no glyph name at all. The Mathematical Pi One /
# Universal Greek fonts put Greek at the Latin letter's code in a Greek
# keyboard layout, not Symbol's (97 "a" is α, but 117 "u" is θ and 99 "c"
# ψ), and the math signs from 46 up. The layout is these fonts' own: the
# glyph names their embedded copies give each code (117 is H9258, θ). Codes
# were also checked against context ("importin α/β", "100 μg/ml", "−80 °C",
# "3′ portion", "Scale bar = 10 mm", ">90% pure").
_MATH_PI_ONE_LETTER_NAMES = dict(zip(
    (*range(0x41, 0x5B), *range(0x61, 0x7B)),
    "H9001 H9002 H9023 H9004 H9005 H9021 H9003 H9007 H9009 H9014 H9010 H9011 H9012 "
    "H9013 H9015 H9016 H9008 H9017 H9018 H9019 H9052 H9024 H9281 H9022 H9020 H9006 "
    "H9251 H9252 H9274 H9254 H9280 H9278 H9253 H9257 H9259 H9264 H9260 H9261 H9262 "
    "H9263 H9265 H9266 H9277 H9267 H9268 H9270 H9258 H9275 H9272 H9273 H9271 H9256".split(),
))
_GREEK_KEYBOARD_LETTERS = {code: _MATH_PI_GLYPHS[name] for code, name in _MATH_PI_ONE_LETTER_NAMES.items()
                           if name in _MATH_PI_GLYPHS}
# The rest of these fonts' codes pdfminer read as StandardEncoding, without a
# (cid:N) to show for it: "NFkB", "b-catenin", "20 mg/ml" for NF-κB, β-catenin
# and 20 μg/ml. Mathematical Pi Four and Elsevier's AdvGreek use the Greek
# keyboard layout too ("nup188-Δ cells"; "14-3-3β, γ/η, ε, ζ and θ" with u
# for θ); a Symbol font that is not embedded, or embedded without glyph
# names, has Symbol's ("xxLxΦ").
_UNNAMED_CODE_GLYPHS = (
    (re.compile(r"MathematicalPi-One(?:Sl)?$|Universal-GreekwithMathPi"), {
        **_GREEK_KEYBOARD_LETTERS,
        46: ">", 49: "+", 50: "−", 51: "×", 53: "=", 54: "±", 56: "°", 57: "′", 59: "∼",
    }),
    (re.compile(r"MathematicalPi-Four$"), {**_GREEK_KEYBOARD_LETTERS, 50: "−"}),  # "Jak2−/− cells"
    # PNAS's separators: "Wnt/β-catenin", "PNAS | October 24, 2000 | vol. 97"
    (re.compile(r"MathematicalPi-Three$"), {117: "|", 121: "/"}),
    # "NP_003141", "the Ahr·ARNT heterodimer"
    (re.compile(r"Universal-NewswithCommPi$"), {111: "_", 122: "·"}),
    (re.compile(r"AdvGreek\w*$"), {**_GREEK_KEYBOARD_LETTERS, 49: "ε"}),
    (re.compile(r"Symbol(?:MT)?(?:[,-]\w+)?$"), _SYMBOL_ENCODING),
    (re.compile(r"MathematicalPi-Five$"), {122: "∼"}),  # H11601, "∼25% of cells"
    (re.compile(r"AdvTimes(?:-\w+)?$"), {129: "ffi"}),  # "eﬃcient", "traﬃcking"
    # AdvSymbol with no names at all: the same Symbol codes ("S→A", not "SﬁA").
    (_ADV_SYMBOL_FONT, _SYMBOL_ENCODING),
    # Mac Roman ligatures and apostrophe: "speciﬁed", "ﬂow cytometry", "O’Garra"
    (re.compile(r"Bliss-\w+$"), {213: "’", 222: "fi", 223: "fl"}),
    # TeX Computer Modern subsets (see _CMSY_CODES).
    (re.compile(r"(?:TeX_)?CM_Maths_Symbols$"), _CMSY_CODES),
    (re.compile(r"(?:TeX_)?CM_Maths_Italic$"), _CMMI_CODES),
    (re.compile(r"(?:TeX_)?CM_Roman(?:_\w+)?$"), _OT1_CODES),
)


def _shifted_like_unicode_map(code_glyphs: dict, unicode_map) -> dict:
    """*code_glyphs* moved by the offset the font's ToUnicode map shows for
    its lowercase letters. Cell Press's TeX_CM_Roman subsets put every glyph
    one code up ("a" at 98), so OT1's caron came out as a breve ("Z̆emgulytė")."""
    to_unicode = getattr(unicode_map, "cid2unichr", None) or {}
    shifts = collections.Counter(code - ord(text) for code, text in to_unicode.items()
                                 if len(text) == 1 and "a" <= text <= "z")
    shift = shifts.most_common(1)[0][0] if shifts else 0
    return {code + shift: glyph for code, glyph in code_glyphs.items()} if shift else code_glyphs


def _unnamed_code_glyphs(font_name: str) -> dict:
    """The _UNNAMED_CODE_GLYPHS entries for a font name (subset prefix removed)."""
    glyphs = {}
    for font_re, code_glyphs in _UNNAMED_CODE_GLYPHS:
        if font_re.match(font_name):
            glyphs.update(code_glyphs)
    return glyphs
_SUBSET_PREFIX = re.compile(r"^[A-Z]{6}\+")


def _pdf_name(value) -> str:
    """A PDF name object's text; names that are not UTF-8 come as bytes
    (seen: a BaseFont of b"ABCDEE+\\xcb\\xce\\xcc\\xe5")."""
    name = getattr(value, "name", value)
    if isinstance(name, bytes):
        return name.decode("latin-1")
    return name if isinstance(name, str) else ""


def _install_glyph_name_fallbacks() -> None:
    """Make pdfminer read the glyph names it does not know: "C<n>" as
    StandardEncoding character n (or a cmsy or Symbol position, in Elsevier's
    math and Symbol fonts), the Mathematical Pi "H<n>" names and a few other
    math names, the names some font families use for other glyphs, and the
    codes of a few fonts that name no glyphs at all.

    pdfminer skips a /Differences name it does not know, so the code keeps
    its base-encoding character ("#" for 35) or none at all ((cid:N)); these
    names override either. A font with no /Encoding takes the names from its
    embedded font program, as pdfminer does. A font's ToUnicode map stays
    authoritative, except where it maps one of these codes to a Private Use
    Area character, which no reader can display.
    """
    from io import BytesIO

    from pdfminer.encodingdb import EncodingDB
    from pdfminer.pdffont import PDFSimpleFont, PDFType1Font, Type1FontHeaderParser
    from pdfminer.psparser import PSEOF
    from pdfminer.pdftypes import resolve1

    original_init = PDFSimpleFont.__init__
    if getattr(original_init, "_reads_glyph_name_fallbacks", False):
        return
    original_type1_init = PDFType1Font.__init__

    def __init__(self, descriptor, widths, spec):
        original_init(self, descriptor, widths, spec)
        if not (isinstance(self, PDFType1Font) and "Encoding" not in spec and "FontFile" in descriptor):
            # Otherwise type1_init adds them, once the font program is read.
            _add_glyph_fallbacks_safely(self, spec)

    def type1_init(self, rsrcmgr, spec):
        original_type1_init(self, rsrcmgr, spec)
        if "Encoding" not in spec and getattr(self, "fontfile", None) is not None:
            # pdfminer has just replaced the encoding with the font program's.
            _add_glyph_fallbacks_safely(self, spec)

    def _add_glyph_fallbacks_safely(font, spec):
        try:
            _add_glyph_fallbacks(font, spec)
        except Exception:
            # A malformed font is read as pdfminer reads it, never not at all.
            logger.debug("Glyph-name fallbacks skipped for a font", exc_info=True)

    def _font_program_names(fontfile) -> dict:
        data = fontfile.get_data()[: int(resolve1(fontfile["Length1"]))]
        parser = Type1FontHeaderParser(BytesIO(data))
        names = {}
        while True:
            try:
                code, name = parser.nextobject()
            except PSEOF:
                return names
            names[code] = _pdf_name(name)

    def _glyph_names(font, spec) -> dict:
        names = {}
        if "Encoding" not in spec and getattr(font, "fontfile", None) is not None:
            names.update(_font_program_names(font.fontfile))
        encoding = resolve1(spec.get("Encoding"))
        code = 0
        for item in (resolve1(encoding.get("Differences", [])) or []) if isinstance(encoding, dict) else []:
            if isinstance(item, int):
                code = item
                continue
            names[code] = _pdf_name(item)
            code += 1
        return names

    def _glyph_for_name(name: str, c_positions: Optional[dict], font_names: dict) -> Optional[str]:
        if name in font_names:
            return font_names[name]
        match = _C_NUMBER_GLYPH.fullmatch(name) or (c_positions is not None and re.fullmatch(r"C(\d)", name))
        if match and c_positions is not None:
            # A cmsy or Symbol position at any n ("C48" is ′ in cmsy, not
            # "0"); only the cmsy positions read off this corpus are mapped.
            return c_positions.get(int(match[1]))
        # Below 32 the number is not a character code ("C21" decoded to a
        # control character where the page shows "≈"), nor are 127 to 159.
        if match and 32 <= int(match[1]) < 256 and not 127 <= int(match[1]) < 160:
            n = int(match[1])
            return EncodingDB.std2unicode.get(n) or chr(n)
        return _MATH_PI_GLYPHS.get(name) or _MATH_GLYPH_NAMES.get(name)

    def _add_glyph_fallbacks(font, spec):
        # Without /Differences pdfminer hands every font the same shared
        # encoding dict; writing to it would change all later fonts.
        font.cid2unicode = dict(font.cid2unicode)
        font_name = _SUBSET_PREFIX.sub("", _pdf_name(resolve1(spec.get("BaseFont"))))
        c_positions = (_CMSY_GLYPHS if _CMSY_FONT.match(font_name)
                       else _SYMBOL_ENCODING if _ADV_SYMBOL_FONT.match(font_name) else None)
        font_names = {}
        for font_re, names_glyphs in _FONT_GLYPH_NAMES:
            if font_re.search(font_name):
                font_names.update(names_glyphs)
        names = _glyph_names(font, spec)
        glyphs = {}
        for code, name in names.items():
            glyph = _glyph_for_name(name, c_positions, font_names)
            if glyph:
                glyphs[code] = glyph
        # Overrides the base encoding too: these fonts have no Latin letters
        # or digits, so StandardEncoding's "a" at 97 is wrong.
        # A code whose name nothing could read takes it too (TeX's cmsy
        # program names its asterisk "asteriskmath").
        unnamed = _unnamed_code_glyphs(font_name)
        if unnamed and _CM_ROMAN_FONT.match(font_name):
            unnamed = _shifted_like_unicode_map(unnamed, getattr(font, "unicode_map", None))
        glyphs.update({c: g for c, g in unnamed.items()
                       if c not in names or (c not in glyphs and not font.cid2unicode.get(c))})
        font.cid2unicode.update(glyphs)

        unicode_map = getattr(font, "unicode_map", None)
        if unicode_map is not None and glyphs:
            to_unicode = dict(unicode_map.cid2unichr)
            for code, glyph in glyphs.items():
                text = to_unicode.get(code)
                # A Private Use character no reader can display, or U+FFFD:
                # TeX subsets map every code below 32 to it.
                if text and len(text) == 1 and ("" <= text <= "" or text == "�"):
                    to_unicode[code] = glyph
            unicode_map.cid2unichr = to_unicode

    __init__._reads_glyph_name_fallbacks = True
    PDFSimpleFont.__init__ = __init__
    PDFType1Font.__init__ = type1_init


_install_glyph_name_fallbacks()


_UNREADABLE_LINE = re.compile(r"^[ \t]*(?:\(cid:\d+\)[ \t]*)+\n?", re.MULTILINE)


def _drop_unreadable_lines(text: str) -> str:
    """Remove lines made only of (cid:N) glyphs: a badge or logo drawn in a
    font with no Unicode map ("Check for updates" in MDPI papers), with no
    text to recover. Run after looks_garbled, which they would otherwise hide
    from."""
    return _UNREADABLE_LINE.sub("", text)


def looks_garbled(text: str) -> bool:
    """True when much of the extracted text is unmapped (cid:N) glyphs."""
    cid_count = len(_CID_GLYPH.findall(text))
    if not cid_count:
        return False
    other_glyphs = sum(1 for c in _CID_GLYPH.sub("", text) if not c.isspace())
    return cid_count / (cid_count + other_glyphs) >= _MAX_CID_GLYPH_FRACTION


def _ocr_pdf(input_path: Path) -> Tuple[Optional[str], str]:
    """OCR every page. Returns (text, "") or (None, why it failed)."""
    # Page-by-page to avoid loading all images into RAM.
    with tempfile.TemporaryDirectory(prefix="ocr_pages_") as tmpdir:
        try:
            page_images = convert_from_path(
                str(input_path),
                dpi=300,
                output_folder=tmpdir,
                fmt="png",
            )
        except Exception as e:
            return None, f"pdf2image failed: {e}"

        ocr_parts: list[str] = []
        try:
            for img in page_images:
                try:
                    text = pytesseract.image_to_string(img)
                finally:
                    # Let each PIL image be freed before the next page is processed.
                    img.close()
                if text.strip():
                    ocr_parts.append(text)
        except Exception as e:
            return None, f"OCR failed: {e}"

    if not ocr_parts:
        return None, "No text extracted from PDF (tried pdfplumber and OCR)"
    return "\n\n".join(ocr_parts), ""


def convert_pdf_to_txt(input_path: Path, output_dir: Path) -> Tuple[bool, str]:
    """Convert a PDF to text via pdfplumber; fall back to OCR for scanned
    pages or an unreadable text layer."""
    output_path = output_dir / (input_path.stem + ".txt")

    layout_doc = _open_layout_document(input_path)
    try:
        with pdfplumber.open(input_path) as pdf:
            page_count = max(1, len(pdf.pages))
            same_pages = layout_doc is not None and _layout_page_count(layout_doc) == len(pdf.pages)
            text_parts = [
                _extract_page_text(p, _page_line_layout(layout_doc, i) if same_pages else None)
                for i, p in enumerate(pdf.pages)
            ]
    finally:
        _close_layout_document(layout_doc)

    total_chars = sum(len(t) for t in text_parts)
    text = "\n\n".join(t for t in text_parts if t)
    garbled = looks_garbled(text)

    if total_chars / page_count >= _CHARS_PER_PAGE_THRESHOLD and not garbled:
        output_path.write_text(_drop_unreadable_lines(text), encoding="utf-8")
        return True, f"Converted: {output_path}"

    ocr_text, error = _ocr_pdf(input_path)
    if ocr_text is None:
        if not garbled:
            return False, error
        # Keep the document (its figures are still usable) rather than
        # rejecting a paper that was accepted before OCR was tried.
        logger.warning(
            "%s: text layer is unreadable (fonts without a Unicode map) and "
            "OCR failed, keeping the garbled text: %s", input_path.name, error,
        )
        output_path.write_text(text, encoding="utf-8")
        return True, f"Converted: {output_path}"

    output_path.write_text(ocr_text, encoding="utf-8")
    return True, f"Converted (OCR): {output_path}"


# ---------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------

def convert_file(
    input_path: Path,
    output_dir: Path,
    soffice_path: str,
    worker_id: Optional[str] = None,
) -> Tuple[bool, str]:
    """Convert a single file to text based on its extension.

    For DOCX, tries python-docx first and falls back to LibreOffice.
    """
    ext = input_path.suffix.lower()

    if ext == ".docx":
        ok, msg = convert_docx_to_txt(input_path, output_dir)
        if ok:
            return ok, msg
        logger.debug("python-docx failed for %s, falling back to LibreOffice", input_path.name)
        return _run_libreoffice(input_path, output_dir, soffice_path)

    if ext in {".doc", ".rtf"}:
        return _run_libreoffice(input_path, output_dir, soffice_path)

    if ext == PDF_EXTENSION:
        return convert_pdf_to_txt(input_path, output_dir)

    if ext == ".xlsx":
        return convert_xlsx_to_txt(input_path, output_dir)

    return False, f"Unsupported file type: {ext}"
