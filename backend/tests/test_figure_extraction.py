"""Tests for Docling-based figure extraction.

Split by what each layer needs:
- Docling-document -> ExtractedFigure record mapping (_build_figure_records)
  is tested against a fake document object exposing iterate_items() with
  fake PictureItem/TableItem-like elements — no real Docling models loaded,
  fast and offline.
- The commit_document_to_documents_dir() wiring (extract-before-delete,
  persist-after-move, tmp-dir cleanup on failure) is tested via monkeypatched
  extract_figures/persist_figures — no Docling models loaded.
- The real end-to-end conversion is gated behind RUN_DOCLING_MODEL_TESTS=1
  (opt-in, not auto-detected) since Docling being importable does not mean
  its multi-hundred-MB model weights are already downloaded/cached — running
  it unconditionally would make the suite non-deterministically slow/networked.
"""

import json
import os
import shutil
from pathlib import Path

import pytest
from docling_core.types.doc import BoundingBox, CoordOrigin
from docling_core.types.doc.base import Size

from app.models.figures import ExtractedFigure
from app.services import document_preprocessor as dp
from app.services import figure_extraction_service as svc
from app.services.figure_extraction_service import (
    _PANEL_MERGE_GAP_PT,
    _FigureBuildResult,
    _build_figure_records,
    extract_figures,
)


def _bbox(l, t, r, b):
    return BoundingBox(l=l, t=t, r=r, b=b, coord_origin=CoordOrigin.BOTTOMLEFT)

LEGAL_FIXTURES_DIR = Path(__file__).parent / "fixtures" / "legal_corpus"


@pytest.fixture(autouse=True)
def _in_process_conversion(monkeypatch):
    """These tests inject a fake converter into this process, so bypass the
    crash-isolated worker (covered by the real-PDF integration run)."""
    monkeypatch.setattr(svc, "ISOLATE_FIGURE_EXTRACTION", False)

FIGURE_FIXTURES_DIR = Path(__file__).parent / "fixtures" / "figures"


def _docling_models_enabled() -> bool:
    return os.environ.get("RUN_DOCLING_MODEL_TESTS") == "1"


@pytest.fixture
def pending_dir(tmp_path):
    work = tmp_path / "pending_documents"
    work.mkdir()
    return work


# ---------------------------------------------------------------------------
# _build_figure_records(): Docling document -> ExtractedFigure mapping
#
# Fakes stand in for docling_core's PictureItem/TableItem so this exercises
# the real isinstance()-based branching in _build_figure_records() without
# needing a real converted document.
# ---------------------------------------------------------------------------

_next_default_bbox_offset = [0]


class _FakeProv:
    def __init__(self, page_no, bbox=None):
        self.page_no = page_no
        if bbox is not None:
            self.bbox = bbox
        else:
            # Each unspecified bbox gets a unique, far-apart default so
            # unrelated fake items in tests that don't care about merging
            # never accidentally read as adjacent panels of one figure.
            _next_default_bbox_offset[0] += 100_000
            off = _next_default_bbox_offset[0]
            self.bbox = _bbox(0, 100 + off, 50, 0 + off)


class _FakeImage:
    def __init__(self, fail=False):
        self.fail = fail

    def save(self, path, fmt=None):
        if self.fail:
            raise OSError("simulated image save failure")
        Path(path).write_bytes(b"PNGDATA")


class _FakeDoclingItem:
    """Base for the fakes below. NOT shared via subclassing between
    _FakePictureItem/_FakeTableItem — they must be siblings, not parent/child,
    since the real PictureItem/TableItem aren't in an isinstance() relationship
    with each other either, and _build_figure_records() branches on isinstance
    order (Picture checked first)."""

    def __init__(self, *, caption="", image=None, page_no=1, has_prov=True, self_ref=None, bbox=None):
        self.prov = [_FakeProv(page_no, bbox=bbox)] if has_prov else []
        self._caption = caption
        self._image = image if image is not None else _FakeImage()
        self.self_ref = self_ref

    def caption_text(self, doc):
        return self._caption

    def get_image(self, doc):
        return self._image


class _FakePictureItem(_FakeDoclingItem):
    pass


class _FakeTableItem(_FakeDoclingItem):
    pass


class _FakePilImage:
    """Stands in for a rendered page bitmap. .crop() records the box it was
    asked to crop and returns a saveable fake image, mirroring what
    element.get_image() returns elsewhere in these fakes."""

    def __init__(self):
        self.crop_calls = []

    def crop(self, box):
        self.crop_calls.append(box)
        return _FakeImage()


class _FakePageImage:
    def __init__(self, pil_image, size):
        self.pil_image = pil_image
        self.size = size


class _FakePage:
    def __init__(self, size, image):
        self.size = size
        self.image = image


class _FakeDocument:
    def __init__(self, items, pages=None):
        self._items = items
        self.pages = pages or {}

    def iterate_items(self):
        for item in self._items:
            yield item, 0


def _fake_page_with_image(page_size=(600, 800), image_size=(600, 800)):
    """A page whose full-bitmap crop path is exercised (generate_page_images=True
    in production). Returns (page, pil_image) so tests can inspect crop_calls."""
    size = Size(width=page_size[0], height=page_size[1])
    pil_image = _FakePilImage()
    page_image = _FakePageImage(pil_image, Size(width=image_size[0], height=image_size[1]))
    return _FakePage(size, page_image), pil_image


@pytest.fixture
def fake_docling_items(monkeypatch):
    """Point figure_extraction_service's isinstance checks at the fakes above."""
    monkeypatch.setattr(svc, "PictureItem", _FakePictureItem)
    monkeypatch.setattr(svc, "TableItem", _FakeTableItem)


def test_build_figure_records_builds_captioned_figure_and_table(fake_docling_items, tmp_path):
    picture = _FakePictureItem(
        caption="Figure 1: A sample chart.", page_no=2, self_ref="#/pictures/0",
    )
    table = _FakeTableItem(
        caption="Table 1: Results summary.", page_no=3, self_ref="#/tables/0",
    )
    document = _FakeDocument([picture, table])

    figures = _build_figure_records(document, tmp_path, source_document="paper.pdf")

    assert len(figures) == 2
    fig, tbl = figures

    assert fig.figure_id == "fig001"
    assert fig.source_document == "paper.pdf"
    assert fig.figure_label == "Figure"
    assert fig.page_no == 2
    assert fig.caption == "Figure 1: A sample chart."
    assert fig.image_filename == "fig001.png"
    assert fig.origin_name == "#/pictures/0"
    assert (tmp_path / "fig001.png").exists()

    assert tbl.figure_id == "fig002"
    assert tbl.figure_label == "Table"
    assert tbl.page_no == 3
    assert tbl.image_filename == "fig002.png"
    assert (tmp_path / "fig002.png").exists()


def test_build_figure_records_skips_captionless_items(fake_docling_items, tmp_path):
    picture = _FakePictureItem(caption="", page_no=1)
    figures = _build_figure_records(_FakeDocument([picture]), tmp_path, source_document="x.pdf")
    assert figures == []
    assert list(tmp_path.iterdir()) == []  # nothing saved for a skipped item


def test_build_figure_records_skips_items_without_provenance(fake_docling_items, tmp_path):
    picture = _FakePictureItem(caption="Figure 1", has_prov=False)
    figures = _build_figure_records(_FakeDocument([picture]), tmp_path, source_document="x.pdf")
    assert figures == []


def test_build_figure_records_skips_items_whose_image_fails_to_save(fake_docling_items, tmp_path):
    picture = _FakePictureItem(caption="Figure 1", image=_FakeImage(fail=True), page_no=1)
    figures = _build_figure_records(_FakeDocument([picture]), tmp_path, source_document="x.pdf")
    assert figures == []


def test_build_figure_records_ignores_non_figure_items(fake_docling_items, tmp_path):
    figures = _build_figure_records(_FakeDocument([object()]), tmp_path, source_document="x.pdf")
    assert figures == []


def test_build_figure_records_empty_document(fake_docling_items, tmp_path):
    assert _build_figure_records(_FakeDocument([]), tmp_path, source_document="x.pdf") == []


def test_build_figure_records_sequences_ids_only_for_emitted_figures(fake_docling_items, tmp_path):
    """A skipped captionless item must not consume a sequence number — the
    next real figure should still be fig001, not fig002."""
    skipped = _FakePictureItem(caption="", page_no=1)
    kept = _FakePictureItem(caption="Figure 1", page_no=1)
    figures = _build_figure_records(_FakeDocument([skipped, kept]), tmp_path, source_document="x.pdf")
    assert len(figures) == 1
    assert figures[0].figure_id == "fig001"
    assert figures[0].image_filename == "fig001.png"


# ---------------------------------------------------------------------------
# Multi-panel merge: an uncaptioned PictureItem adjacent to a captioned one
# (Docling sometimes detects panel A and panel B of one figure as separate
# regions, associating the caption with only one) gets absorbed into a merged
# crop instead of being silently dropped.
# ---------------------------------------------------------------------------

def test_build_figure_records_merges_adjacent_uncaptioned_panel(fake_docling_items, tmp_path):
    page, pil_image = _fake_page_with_image()
    # panel_a directly above panel_b with a small (< _PANEL_MERGE_GAP_PT) gap,
    # mirroring the real-world case this fix targets.
    panel_a_bbox = _bbox(l=50, t=700, r=300, b=500)
    panel_b_bbox = _bbox(l=50, t=500 - (_PANEL_MERGE_GAP_PT - 1), r=300, b=200)
    panel_a = _FakePictureItem(caption="Fig. 1. Two panels.", page_no=1, bbox=panel_a_bbox)
    panel_b = _FakePictureItem(caption="", page_no=1, bbox=panel_b_bbox)
    document = _FakeDocument([panel_a, panel_b], pages={1: page})

    figures = _build_figure_records(document, tmp_path, source_document="x.pdf")

    assert len(figures) == 1  # panel_b did not become (or stay) its own dropped item
    assert figures[0].caption == "Fig. 1. Two panels."
    assert len(pil_image.crop_calls) == 1  # merged crop came from the page bitmap, not element.get_image()


def test_build_figure_records_does_not_merge_distant_uncaptioned_picture(fake_docling_items, tmp_path):
    page, pil_image = _fake_page_with_image()
    panel_a_bbox = _bbox(l=50, t=700, r=300, b=500)
    far_bbox = _bbox(l=50, t=500 - (_PANEL_MERGE_GAP_PT + 50), r=300, b=100)
    panel_a = _FakePictureItem(caption="Fig. 1.", page_no=1, bbox=panel_a_bbox)
    far = _FakePictureItem(caption="", page_no=1, bbox=far_bbox)
    document = _FakeDocument([panel_a, far], pages={1: page})

    figures = _build_figure_records(document, tmp_path, source_document="x.pdf")

    assert len(figures) == 1
    assert pil_image.crop_calls == []  # no merge -> fell back to element.get_image()


def test_build_figure_records_does_not_double_merge_shared_neighbor(fake_docling_items, tmp_path):
    """An uncaptioned picture between two captioned ones, close enough to both,
    is absorbed by only one — not duplicated into both figures' crops."""
    page, pil_image = _fake_page_with_image()
    top_bbox = _bbox(l=50, t=700, r=300, b=500)
    middle_bbox = _bbox(l=50, t=490, r=300, b=300)
    bottom_bbox = _bbox(l=50, t=290, r=300, b=100)
    top = _FakePictureItem(caption="Fig. 1.", page_no=1, bbox=top_bbox)
    middle = _FakePictureItem(caption="", page_no=1, bbox=middle_bbox)
    bottom = _FakePictureItem(caption="Fig. 2.", page_no=1, bbox=bottom_bbox)
    document = _FakeDocument([top, middle, bottom], pages={1: page})

    figures = _build_figure_records(document, tmp_path, source_document="x.pdf")

    assert len(figures) == 2
    assert len(pil_image.crop_calls) == 1  # exactly one figure absorbed the middle panel


def test_build_figure_records_merges_multi_panel_chain(fake_docling_items, tmp_path):
    """Three stacked panels, only the top one captioned — all three should
    merge via iterative growth, not just the immediate neighbor."""
    page, pil_image = _fake_page_with_image()
    top_bbox = _bbox(l=50, t=700, r=300, b=500)
    middle_bbox = _bbox(l=50, t=490, r=300, b=300)
    bottom_bbox = _bbox(l=50, t=290, r=300, b=100)
    top = _FakePictureItem(caption="Fig. 1.", page_no=1, bbox=top_bbox)
    middle = _FakePictureItem(caption="", page_no=1, bbox=middle_bbox)
    bottom = _FakePictureItem(caption="", page_no=1, bbox=bottom_bbox)
    document = _FakeDocument([top, middle, bottom], pages={1: page})

    figures = _build_figure_records(document, tmp_path, source_document="x.pdf")

    assert len(figures) == 1
    assert len(pil_image.crop_calls) == 1
    merged_box = pil_image.crop_calls[0]
    # union of top_bbox (t=700) and bottom_bbox (b=100) in BOTTOMLEFT coords,
    # converted to top-left-origin pixel coords on an 800pt-tall page:
    # new_t = 800-700=100, new_b = 800-100=700 (page/image are the same size
    # here, so no additional scaling).
    assert merged_box == (50.0, 100.0, 300.0, 700.0)


# ---------------------------------------------------------------------------
# Captions Docling did not link: its layout model labels some captions as body
# text or a section header, drops others, and finds no region for some
# embedded images, so the figure was dropped for having no caption.
# ---------------------------------------------------------------------------

class _FakeTextItem:
    def __init__(self, text, page_no=1, bbox=None):
        self.text = text
        self.prov = [_FakeProv(page_no, bbox=bbox)]


def test_caption_labeled_as_section_header_is_linked(fake_docling_items, tmp_path):
    # AGO1, Cell Press: the caption sits in the next column, ~50pt away.
    picture = _FakePictureItem(caption="", page_no=4, bbox=_bbox(54, 682, 369, 65))
    caption = _FakeTextItem("Figure 1. AGO1 Is a Nucleo-Cytosolic Shuttling Protein",
                            page_no=4, bbox=_bbox(420, 682, 560, 660))
    figures = _build_figure_records(_FakeDocument([picture, caption]), tmp_path, source_document="x.pdf")

    assert [f.caption for f in figures] == ["Figure 1. AGO1 Is a Nucleo-Cytosolic Shuttling Protein"]


def test_alignment_read_as_captionless_table_becomes_a_figure(fake_docling_items, tmp_path):
    table = _FakeTableItem(caption="", page_no=5, bbox=_bbox(366, 737, 510, 617))
    caption = _FakeTextItem("Figure 4.—Sequence alignment identifies a potential NES in Ltv1.",
                            page_no=5, bbox=_bbox(319, 600, 558, 520))
    figures = _build_figure_records(_FakeDocument([table, caption]), tmp_path, source_document="x.pdf")

    assert len(figures) == 1
    assert figures[0].figure_label == "Figure"
    assert figures[0].caption.startswith("Figure 4.—Sequence alignment")


@pytest.mark.parametrize("text, page_no, bbox", [
    ("Figure 2 shows that the mutant stays nuclear.", 1, _bbox(50, 480, 300, 460)),  # body text
    ("Figure 2. Far away.", 1, _bbox(50, 100, 300, 80)),  # beyond the gap
    ("Figure 2. On another page.", 2, _bbox(50, 480, 300, 460)),
])
def test_text_that_is_not_this_pictures_caption_is_not_linked(fake_docling_items, tmp_path, text, page_no, bbox):
    picture = _FakePictureItem(caption="", page_no=1, bbox=_bbox(50, 700, 300, 500))
    caption = _FakeTextItem(text, page_no=page_no, bbox=bbox)
    assert _build_figure_records(_FakeDocument([picture, caption]), tmp_path, source_document="x.pdf") == []


def test_caption_number_already_linked_is_not_reused(fake_docling_items, tmp_path):
    linked = _FakePictureItem(caption="Figure 1. Linked by Docling.", page_no=1, bbox=_bbox(50, 700, 300, 500))
    logo = _FakePictureItem(caption="", page_no=1, bbox=_bbox(350, 700, 550, 500))
    repeat = _FakeTextItem("Figure 1. Linked by Docling.", page_no=1, bbox=_bbox(350, 490, 550, 470))
    figures = _build_figure_records(_FakeDocument([linked, logo, repeat]), tmp_path, source_document="x.pdf")

    assert [f.caption for f in figures] == ["Figure 1. Linked by Docling."]


def test_small_logo_does_not_take_a_caption(fake_docling_items, tmp_path):
    logo = _FakePictureItem(caption="", page_no=1, bbox=_bbox(52, 73, 69, 56))
    caption = _FakeTextItem("Figure 1. A figure Docling missed.", page_no=1, bbox=_bbox(52, 50, 300, 40))
    assert _build_figure_records(_FakeDocument([logo, caption]), tmp_path, source_document="x.pdf") == []


def test_caption_docling_dropped_is_read_from_the_pdf(fake_docling_items, tmp_path, monkeypatch):
    # Ltv1, Genetics: the side caption is missing from Docling's output.
    picture = _FakePictureItem(caption="", page_no=3, bbox=_bbox(58, 738, 354, 461))
    page, _ = _fake_page_with_image()
    pdf_caption = {"text": "Figure 1.—Ribosomal RNA-processing defects", "page_no": 3,
                   "bbox": _bbox(367, 676, 558, 535)}
    monkeypatch.setattr(svc, "_read_pdf_layout", lambda pdf_path, heights: ([pdf_caption], []))

    figures = _build_figure_records(_FakeDocument([picture], pages={3: page}), tmp_path,
                                    source_document="x.pdf", pdf_path=Path("x.pdf"))

    assert [f.caption for f in figures] == ["Figure 1.—Ribosomal RNA-processing defects"]


def test_embedded_image_docling_found_no_region_for(fake_docling_items, tmp_path, monkeypatch):
    # AID: a sequence-alignment image the layout model read as nothing.
    page, pil_image = _fake_page_with_image()
    caption = _FakeTextItem("FIG. 1. AID sequence alignment in various species.",
                            page_no=1, bbox=_bbox(308, 660, 555, 600))
    image = {"page_no": 1, "bbox": _bbox(308, 746, 555, 671)}
    covered = {"page_no": 1, "bbox": _bbox(50, 700, 300, 500)}  # inside a Docling region
    picture = _FakePictureItem(caption="FIG. 2. Already found.", page_no=1, bbox=_bbox(50, 700, 300, 500))
    monkeypatch.setattr(svc, "_read_pdf_layout", lambda pdf_path, heights: ([], [image, covered]))

    figures = _build_figure_records(_FakeDocument([picture, caption], pages={1: page}), tmp_path,
                                    source_document="x.pdf", pdf_path=Path("x.pdf"))

    assert [f.caption for f in figures] == ["FIG. 2. Already found.",
                                            "FIG. 1. AID sequence alignment in various species."]
    assert pil_image.crop_calls == [(308.0, 54.0, 555.0, 129.0)]


# ---------------------------------------------------------------------------
# DocumentConverter singleton: built once per process, cached (incl. failure)
# ---------------------------------------------------------------------------

def test_get_doc_converter_builds_once_and_caches(monkeypatch):
    monkeypatch.setattr(svc, "_converter_resolved", False)
    monkeypatch.setattr(svc, "_doc_converter", None)
    calls = {"n": 0}

    def fake_build():
        calls["n"] += 1
        return "FAKE_CONVERTER"

    monkeypatch.setattr(svc, "_build_converter", fake_build)

    assert svc._get_doc_converter() == "FAKE_CONVERTER"
    assert svc._get_doc_converter() == "FAKE_CONVERTER"
    assert calls["n"] == 1


def test_get_doc_converter_caches_failure(monkeypatch):
    monkeypatch.setattr(svc, "_converter_resolved", False)
    monkeypatch.setattr(svc, "_doc_converter", None)
    calls = {"n": 0}

    def fake_build():
        calls["n"] += 1
        raise RuntimeError("model weights missing")

    monkeypatch.setattr(svc, "_build_converter", fake_build)

    assert svc._get_doc_converter() is None
    assert svc._get_doc_converter() is None
    assert calls["n"] == 1  # not retried once resolution has happened


# ---------------------------------------------------------------------------
# extract_figures(): disabled / unavailable degrades to None, no conversion attempted
# ---------------------------------------------------------------------------

def test_extract_figures_returns_none_when_disabled(monkeypatch, tmp_path):
    monkeypatch.setattr(svc, "ENABLE_FIGURE_EXTRACTION", False)
    pdf = tmp_path / "doc.pdf"
    pdf.write_bytes(b"%PDF-1.4 fake")
    documents_dir = tmp_path / "documents"
    assert extract_figures(pdf, documents_dir, source_document="doc.pdf") is None


def test_extract_figures_returns_none_when_converter_unavailable(monkeypatch, tmp_path):
    monkeypatch.setattr(svc, "ENABLE_FIGURE_EXTRACTION", True)
    monkeypatch.setattr(svc, "_converter_resolved", True)
    monkeypatch.setattr(svc, "_doc_converter", None)
    pdf = tmp_path / "doc.pdf"
    pdf.write_bytes(b"%PDF-1.4 fake")
    documents_dir = tmp_path / "documents"
    assert extract_figures(pdf, documents_dir, source_document="doc.pdf") is None


def test_extract_figures_degrades_on_conversion_exception(monkeypatch, tmp_path):
    monkeypatch.setattr(svc, "ENABLE_FIGURE_EXTRACTION", True)
    monkeypatch.setattr(svc, "_converter_resolved", True)

    class _BoomConverter:
        def convert(self, path):
            raise RuntimeError("malformed PDF")

    monkeypatch.setattr(svc, "_doc_converter", _BoomConverter())
    pdf = tmp_path / "doc.pdf"
    pdf.write_bytes(b"%PDF-1.4 fake")
    documents_dir = tmp_path / "documents"

    result = extract_figures(pdf, documents_dir, source_document="doc.pdf")
    assert result is not None
    assert result.status == "failed"
    assert "malformed PDF" in result.error


# ---------------------------------------------------------------------------
# preprocess_uploaded_file() wiring, via monkeypatched extract/persist
#
# This is the function every upload path actually funnels through — including
# the initial-upload route (add_documents -> _preprocess_and_record ->
# preprocess_uploaded_file directly), which never calls
# commit_document_to_documents_dir() at all. That was a real bug found during
# development: the hook originally lived only in commit_document_to_documents_dir(),
# so fresh uploads silently never got figures (the PDF was already converted
# to .txt and deleted by the time that function ever saw the file).
# ---------------------------------------------------------------------------

def test_preprocess_uploaded_file_extracts_before_convert_and_persists_after(pending_dir, tmp_path, monkeypatch):
    calls = {}

    def fake_extract(pdf_path, documents_dir, *, source_document):
        calls["extract"] = (pdf_path.name, documents_dir, source_document)
        return "SENTINEL_BUILD_RESULT"

    def fake_persist(build_result, documents_dir, doc_stem, *, source_document):
        calls["persist"] = (build_result, documents_dir, doc_stem, source_document)
        return documents_dir / "figures" / doc_stem

    monkeypatch.setattr("app.services.figure_extraction_service.extract_figures", fake_extract)
    monkeypatch.setattr("app.services.figure_extraction_service.persist_figures", fake_persist)

    source = LEGAL_FIXTURES_DIR / "seattle_homeland.pdf"
    if not source.exists():
        pytest.skip(f"Fixture not found: {source}")
    dest = pending_dir / "seattle_homeland.pdf"
    shutil.copy2(source, dest)

    documents_dir = tmp_path / "documents"
    result = dp.preprocess_uploaded_file(
        dest,
        original_filename="seattle_homeland.pdf",
        documents_dir=documents_dir,
        enable_figure_extraction=True,
    )

    assert result.success
    assert calls["extract"] == ("seattle_homeland.pdf", documents_dir, "seattle_homeland.pdf")
    assert calls["persist"] == ("SENTINEL_BUILD_RESULT", documents_dir, result.output_path.stem, "seattle_homeland.pdf")


def test_preprocess_uploaded_file_defaults_figures_dir_to_source_parent(pending_dir, monkeypatch):
    """When no documents_dir is given (defensive fallback — every real caller
    now passes one), figures stage next to the source file instead."""
    calls = {}

    def fake_extract(pdf_path, documents_dir, *, source_document):
        calls["documents_dir"] = documents_dir
        return None  # disabled/unavailable — nothing further to mock

    monkeypatch.setattr("app.services.figure_extraction_service.extract_figures", fake_extract)

    source = LEGAL_FIXTURES_DIR / "seattle_homeland.pdf"
    if not source.exists():
        pytest.skip(f"Fixture not found: {source}")
    dest = pending_dir / "seattle_homeland.pdf"
    shutil.copy2(source, dest)

    dp.preprocess_uploaded_file(
        dest,
        original_filename="seattle_homeland.pdf",
        enable_figure_extraction=True,
    )
    assert calls["documents_dir"] == pending_dir


def test_preprocess_uploaded_file_cleans_up_figure_tmp_dir_when_conversion_fails(pending_dir, tmp_path, monkeypatch):
    fake_tmp = tmp_path / "fake_docling_tmp"
    fake_tmp.mkdir()

    def fake_extract(pdf_path, documents_dir, *, source_document):
        return _FigureBuildResult(figures=[], tmp_dir=fake_tmp, status="ok", error=None)

    def fake_convert_file(*a, **k):
        return False, "forced failure for test"

    monkeypatch.setattr("app.services.figure_extraction_service.extract_figures", fake_extract)
    monkeypatch.setattr(dp, "convert_file", fake_convert_file)

    dest = pending_dir / "whatever.pdf"
    dest.write_bytes(b"%PDF-1.4 fake")
    documents_dir = tmp_path / "documents"

    result = dp.preprocess_uploaded_file(
        dest,
        original_filename="whatever.pdf",
        documents_dir=documents_dir,
        enable_figure_extraction=True,
    )

    assert not result.success
    assert not fake_tmp.exists()  # cleaned up rather than leaked


def test_commit_pdf_forwards_documents_dir_to_preprocess(pending_dir, tmp_path, monkeypatch):
    """commit_document_to_documents_dir() itself no longer calls
    extract_figures/persist_figures directly — it just needs to forward its
    documents_dir through to preprocess_uploaded_file(), which does."""
    captured = {}

    def fake_preprocess(source_path, *, worker_id=None, original_filename=None, documents_dir=None, figure_stem=None, enable_figure_extraction=True):
        captured["documents_dir"] = documents_dir
        captured["figure_stem"] = figure_stem
        return dp.ExtractionResult(
            output_path=source_path,
            display_name=source_path.name,
            method="pdf",
            status="extracted from pdf",
            success=True,
            original_filename=original_filename,
        )

    monkeypatch.setattr(dp, "preprocess_uploaded_file", fake_preprocess)

    dest = pending_dir / "whatever.pdf"
    dest.write_bytes(b"%PDF-1.4 fake")
    documents_dir = tmp_path / "documents"

    dp.commit_document_to_documents_dir(dest, documents_dir)
    assert captured["documents_dir"] == documents_dir
    assert captured["figure_stem"] == "whatever"


def test_commit_same_stem_pdfs_get_distinct_figure_stems(pending_dir, tmp_path, monkeypatch):
    """Two PDFs that share a base name (e.g. uploaded from different source
    folders in separate batches) must not collide when committed into the
    same documents_dir: persist_figures' rmtree-then-rename would otherwise
    let the second document's figures silently destroy the first's, even
    though the .txt files themselves get de-duplicated with a _N suffix.
    Regression test for the figure_stem plumbing in
    commit_document_to_documents_dir/preprocess_uploaded_file."""
    persisted_stems = []

    def fake_extract(pdf_path, documents_dir, *, source_document):
        return _FigureBuildResult(figures=[], tmp_dir=tmp_path / f"tmp_{len(persisted_stems)}", status="ok", error=None)

    def fake_persist(build_result, documents_dir, doc_stem, *, source_document):
        persisted_stems.append(doc_stem)
        return documents_dir / "figures" / doc_stem

    def fake_convert_file(source_path, out_dir, soffice_path, wid):
        (out_dir / f"{source_path.stem}.txt").write_text("hello", encoding="utf-8")
        return True, "converted"

    monkeypatch.setattr("app.services.figure_extraction_service.extract_figures", fake_extract)
    monkeypatch.setattr("app.services.figure_extraction_service.persist_figures", fake_persist)
    monkeypatch.setattr(dp, "convert_file", fake_convert_file)

    documents_dir = tmp_path / "documents"

    first = pending_dir / "report.pdf"
    first.write_bytes(b"%PDF-1.4 fake-1")
    dp.commit_document_to_documents_dir(first, documents_dir, enable_figure_extraction=True)

    second = pending_dir / "report.pdf"
    second.write_bytes(b"%PDF-1.4 fake-2")
    dp.commit_document_to_documents_dir(second, documents_dir, enable_figure_extraction=True)

    assert persisted_stems == ["report", "report_1"]
    # The de-duplicated .txt file matches the figure_stem it was persisted
    # under, so figures and text stay correlated for the second document too.
    assert (documents_dir / "report_1.txt").exists()


def test_commit_non_pdf_never_touches_figure_extraction(pending_dir, tmp_path, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("extract_figures must not be called for non-PDF uploads")

    monkeypatch.setattr("app.services.figure_extraction_service.extract_figures", boom)

    dest = pending_dir / "notes.txt"
    dest.write_text("hello world", encoding="utf-8")
    documents_dir = tmp_path / "documents"

    result = dp.commit_document_to_documents_dir(dest, documents_dir)
    assert result is not None


# ---------------------------------------------------------------------------
# Real end-to-end run (opt-in only: set RUN_DOCLING_MODEL_TESTS=1). Skipped by
# default since Docling being importable doesn't mean its model weights are
# already downloaded — running this unconditionally would make the suite
# non-deterministically slow/networked. See backend/docs/figure-extraction.md.
# ---------------------------------------------------------------------------

@pytest.mark.skipif(not _docling_models_enabled(), reason="set RUN_DOCLING_MODEL_TESTS=1 to run (uses real Docling models)")
def test_figure_extraction_end_to_end_produces_manifest(pending_dir, tmp_path):
    source = FIGURE_FIXTURES_DIR / "sample_with_figure.pdf"
    if not source.exists():
        pytest.skip(f"Fixture not found: {source}")
    dest = pending_dir / "sample_with_figure.pdf"
    shutil.copy2(source, dest)

    documents_dir = tmp_path / "documents"
    result = dp.commit_document_to_documents_dir(dest, documents_dir, enable_figure_extraction=True)
    assert result is not None

    manifest_path = documents_dir / "figures" / result.stem / "manifest.json"
    assert manifest_path.exists()

    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["status"] == "ok"
    assert manifest["figure_count"] >= 1
    assert "Figure 1" in manifest["figures"][0]["caption"]


@pytest.mark.skipif(not _docling_models_enabled(), reason="set RUN_DOCLING_MODEL_TESTS=1 to run (uses real Docling models)")
def test_figure_extraction_captionless_image_yields_zero_figures(pending_dir, tmp_path):
    source = LEGAL_FIXTURES_DIR / "seattle_homeland.pdf"
    if not source.exists():
        pytest.skip(f"Fixture not found: {source}")
    dest = pending_dir / "seattle_homeland.pdf"
    shutil.copy2(source, dest)

    documents_dir = tmp_path / "documents"
    result = dp.commit_document_to_documents_dir(dest, documents_dir, enable_figure_extraction=True)
    assert result is not None
    assert not (documents_dir / "figures" / result.stem).exists()


# ---------------------------------------------------------------------------
# Vision-based caption<->image verification (_verify_and_rematch_captions).
#
# Docling occasionally links a real caption to the wrong picture on the page
# (its own layout decision, made before this module sees the document) --
# these tests cover the best-effort Gemini verification/re-matching pass that
# catches that, mocked at the Gemini-client boundary (_get_genai_client), no
# real API calls or Docling models needed.
# ---------------------------------------------------------------------------

def _make_figure(figure_id, image_filename, caption):
    return ExtractedFigure(
        figure_id=figure_id,
        source_document="paper.pdf",
        figure_label="Figure",
        page_no=1,
        image_filename=image_filename,
        caption=caption,
    )


def _write_fake_image(tmp_dir, filename):
    (tmp_dir / filename).write_bytes(b"fake-png-bytes")


def test_verify_and_rematch_keeps_caption_on_verified_match(tmp_path, monkeypatch):
    fig = _make_figure("fig001", "fig001.png", "Fig. 1 a bar chart of X.")
    _write_fake_image(tmp_path, "fig001.png")

    monkeypatch.setattr(svc, "_verify_figure_caption", lambda *a, **k: (True, "a bar chart of X"))

    def boom(*a, **k):
        raise AssertionError("Phase B must not run when there is nothing to re-match")
    monkeypatch.setattr(svc, "_rematch_orphaned_figures", boom)

    result = svc._verify_and_rematch_captions([fig], tmp_path)

    assert result[0].caption == "Fig. 1 a bar chart of X."
    assert result[0].vision_description == "a bar chart of X"
    assert result[0].vision_model == svc.FIGURE_CAPTION_VERIFICATION_MODEL
    assert result[0].vision_extracted_at is not None


def test_verify_and_rematch_clears_caption_on_lone_mismatch(tmp_path, monkeypatch):
    """Only one figure mismatches in the whole document -- nothing to
    re-pair it against, so Phase B is skipped and the caption is dropped."""
    fig = _make_figure("fig001", "fig001.png", "Fig. 1 SDS-PAGE gel analysis.")
    _write_fake_image(tmp_path, "fig001.png")

    monkeypatch.setattr(svc, "_verify_figure_caption", lambda *a, **k: (False, "a bar chart"))

    def boom(*a, **k):
        raise AssertionError("Phase B must not run for a single mismatch")
    monkeypatch.setattr(svc, "_rematch_orphaned_figures", boom)

    result = svc._verify_and_rematch_captions([fig], tmp_path)

    assert result[0].caption is None
    assert result[0].vision_description == "a bar chart"  # still recorded, even though mismatched


def test_verify_and_rematch_recovers_swapped_captions(tmp_path, monkeypatch):
    """Two figures both fail Phase A (each mismatches its own assigned
    caption); Phase B determines each one's caption actually belongs to the
    *other* figure -- the real "swap" pattern found in a live session."""
    fig_a = _make_figure("fig001", "fig001.png", "Fig. 1 SDS-PAGE gel analysis.")
    fig_b = _make_figure("fig002", "fig002.png", "Fig. 2 a bar chart of X.")
    _write_fake_image(tmp_path, "fig001.png")
    _write_fake_image(tmp_path, "fig002.png")

    monkeypatch.setattr(svc, "_verify_figure_caption", lambda *a, **k: (False, None))

    def fake_rematch(orphaned):
        # orphaned == [(fig_a, bytes, mime), (fig_b, bytes, mime)]
        assert {fig.figure_id for fig, _, _ in orphaned} == {"fig001", "fig002"}
        return {"fig001": fig_b.caption, "fig002": fig_a.caption}
    monkeypatch.setattr(svc, "_rematch_orphaned_figures", fake_rematch)

    result = svc._verify_and_rematch_captions([fig_a, fig_b], tmp_path)

    by_id = {f.figure_id: f for f in result}
    assert by_id["fig001"].caption == "Fig. 2 a bar chart of X."
    assert by_id["fig002"].caption == "Fig. 1 SDS-PAGE gel analysis."


def test_verify_and_rematch_falls_back_to_none_when_no_rematch_found(tmp_path, monkeypatch):
    """Phase B runs (>=2 mismatches) but legitimately can't place either one
    (e.g. their real images were never extracted at all) -- both fall back
    to captionless rather than a forced wrong pairing."""
    fig_a = _make_figure("fig001", "fig001.png", "Fig. 1 unrelated caption A.")
    fig_b = _make_figure("fig002", "fig002.png", "Fig. 2 unrelated caption B.")
    _write_fake_image(tmp_path, "fig001.png")
    _write_fake_image(tmp_path, "fig002.png")

    monkeypatch.setattr(svc, "_verify_figure_caption", lambda *a, **k: (False, None))
    monkeypatch.setattr(svc, "_rematch_orphaned_figures", lambda orphaned: {"fig001": None, "fig002": None})

    result = svc._verify_and_rematch_captions([fig_a, fig_b], tmp_path)

    assert all(f.caption is None for f in result)


def test_verify_figure_caption_api_failure_keeps_original_caption(monkeypatch):
    """A failure constructing the client (missing key, network error, etc.)
    must degrade to (True, None), not raise or report a false mismatch."""
    def boom():
        raise RuntimeError("no API key configured")
    monkeypatch.setattr(svc, "_get_genai_client", boom)

    matches, description = svc._verify_figure_caption(b"bytes", "image/png", "Fig. 1 a gel.")

    assert matches is True
    assert description is None


def test_rematch_orphaned_figures_parses_real_response_shape(monkeypatch):
    """Exercises the actual JSON-parsing/label-resolution logic (not just the
    orchestration around it) against a fake client shaped like the real
    google-genai response, mirroring test_reference_fill_service.py's
    _FakeClient/_FakeModels pattern."""
    fig_a = _make_figure("fig001", "fig001.png", "Fig. 1 SDS-PAGE gel analysis.")
    fig_b = _make_figure("fig002", "fig002.png", "Fig. 2 a bar chart of X.")
    orphaned = [(fig_a, b"bytes-a", "image/png"), (fig_b, b"bytes-b", "image/png")]

    captured = {}

    class _FakeModels:
        def generate_content(self, model, contents, config=None):
            captured["model"] = model
            captured["config"] = config
            payload = json.dumps([
                {"image": "Image A", "matched_caption": "Caption 2"},
                {"image": "Image B", "matched_caption": "Caption 1"},
            ])
            return type("R", (), {"text": payload})()

    class _FakeClient:
        models = _FakeModels()

    monkeypatch.setattr(svc, "_get_genai_client", lambda: _FakeClient())

    result = svc._rematch_orphaned_figures(orphaned)

    assert result == {
        "fig001": "Fig. 2 a bar chart of X.",
        "fig002": "Fig. 1 SDS-PAGE gel analysis.",
    }
    assert captured["model"] == svc.FIGURE_CAPTION_VERIFICATION_MODEL


def test_rematch_orphaned_figures_never_assigns_same_caption_twice(monkeypatch):
    """A malformed/hallucinated response that points two images at the same
    caption label must not duplicate it -- only the first claim wins."""
    fig_a = _make_figure("fig001", "fig001.png", "Fig. 1 caption.")
    fig_b = _make_figure("fig002", "fig002.png", "Fig. 2 caption.")
    orphaned = [(fig_a, b"bytes-a", "image/png"), (fig_b, b"bytes-b", "image/png")]

    class _FakeModels:
        def generate_content(self, model, contents, config=None):
            payload = json.dumps([
                {"image": "Image A", "matched_caption": "Caption 1"},
                {"image": "Image B", "matched_caption": "Caption 1"},
            ])
            return type("R", (), {"text": payload})()

    class _FakeClient:
        models = _FakeModels()

    monkeypatch.setattr(svc, "_get_genai_client", lambda: _FakeClient())

    result = svc._rematch_orphaned_figures(orphaned)

    assert result["fig001"] == "Fig. 1 caption."
    assert result["fig002"] is None


def test_link_document_artifacts_into_view_mirrors_figures(tmp_path):
    """A document's figures/{stem} is mirrored into a derived view dir
    (capped_documents/ or documents_filtered/); absent figures are a no-op and
    the call is idempotent."""
    from app.services.session_documents import link_document_artifacts_into_view

    source = tmp_path / "documents"
    (source / "figures" / "judges").mkdir(parents=True)
    (source / "figures" / "judges" / "fig001.png").write_bytes(b"img")
    view = tmp_path / "capped_documents"
    view.mkdir()

    link_document_artifacts_into_view(source, view, "judges")
    assert (view / "figures" / "judges" / "fig001.png").read_bytes() == b"img"

    # Idempotent: a second call neither raises nor changes anything.
    link_document_artifacts_into_view(source, view, "judges")
    assert (view / "figures" / "judges" / "fig001.png").read_bytes() == b"img"

    # No-op when the document has no figures.
    link_document_artifacts_into_view(source, view, "no_figs")
    assert not (view / "figures" / "no_figs").exists()


def test_remove_document_artifacts_clears_pending_and_committed(tmp_path):
    """Deleting a document removes its figures/{stem} from both pending and
    committed, leaves other documents' figures, and is a no-op when absent."""
    from app.services.session_documents import remove_document_artifacts

    for sub in ("pending_documents", "documents"):
        (tmp_path / sub / "figures" / "judges").mkdir(parents=True)
        (tmp_path / sub / "figures" / "judges" / "f.png").write_bytes(b"x")
    (tmp_path / "documents" / "figures" / "other").mkdir(parents=True)
    (tmp_path / "documents" / "figures" / "other" / "f.png").write_bytes(b"y")

    remove_document_artifacts(tmp_path, "judges")

    assert not (tmp_path / "pending_documents" / "figures" / "judges").exists()
    assert not (tmp_path / "documents" / "figures" / "judges").exists()
    assert (tmp_path / "documents" / "figures" / "other" / "f.png").read_bytes() == b"y"

    remove_document_artifacts(tmp_path, "judges")


def test_read_pdf_layout_reads_a_real_pdf(tmp_path):
    # Not monkeypatched: _read_pdf_layout must import and run PyMuPDF on its own
    # (it once imported a lock that only existed on another branch, so every
    # real PDF lost its figures while the faked tests still passed).
    pymupdf = pytest.importorskip("pymupdf")
    pdf = tmp_path / "paper.pdf"
    doc = pymupdf.open()
    page = doc.new_page(width=612, height=792)
    page.insert_text((72, 100), "Figure 3. A caption Docling dropped.")
    pix = pymupdf.Pixmap(pymupdf.csRGB, pymupdf.IRect(0, 0, 100, 100), False)
    pix.clear_with(200)
    page.insert_image(pymupdf.Rect(72, 200, 272, 400), pixmap=pix)
    doc.save(str(pdf))
    doc.close()

    captions, images = svc._read_pdf_layout(pdf, {1: 792.0})

    assert [c["text"] for c in captions] == ["Figure 3. A caption Docling dropped."]
    assert captions[0]["bbox"].coord_origin == CoordOrigin.BOTTOMLEFT
    assert len(images) == 1
    box = images[0]["bbox"]
    assert (round(box.l), round(box.t), round(box.r), round(box.b)) == (72, 592, 272, 392)


def test_read_pdf_layout_skips_an_unreadable_pdf(tmp_path):
    bad = tmp_path / "bad.pdf"
    bad.write_bytes(b"not a pdf")
    assert svc._read_pdf_layout(bad, {1: 792.0}) == ([], [])


# ---------------------------------------------------------------------------
# _recover_captions(): orphan caption dedup
# ---------------------------------------------------------------------------


def test_recover_captions_ignores_list_of_figures_entry():
    """A List of Figures line for Figure 1 comes first in the document, but
    the real caption on the figure's page must still be recovered."""
    figure = {"element": None, "label": "Table", "page_no": 12,
              "bbox": _bbox(100, 500, 400, 300), "caption": None}
    captions = [
        {"text": "Figure 1. Overview ..... 12", "page_no": 2, "bbox": _bbox(72, 700, 500, 690)},
        {"text": "Figure 1. Overview of the pipeline.", "page_no": 12, "bbox": _bbox(100, 290, 400, 270)},
    ]
    leftover = svc._recover_captions([figure], captions)
    assert figure["caption"] == "Figure 1. Overview of the pipeline."
    assert figure["label"] == "Figure"
    assert [t["page_no"] for t in leftover] == [2]


def test_recover_captions_dedups_same_number_on_same_page():
    figure = {"element": None, "label": "Figure", "page_no": 3,
              "bbox": _bbox(100, 500, 400, 300), "caption": None}
    captions = [
        {"text": "Figure 2. From Docling.", "page_no": 3, "bbox": _bbox(100, 290, 400, 270)},
        {"text": "Figure 2. From PyMuPDF.", "page_no": 3, "bbox": _bbox(100, 290, 400, 270)},
    ]
    assert svc._recover_captions([figure], captions) == []
    assert figure["caption"] == "Figure 2. From Docling."


# ---------------------------------------------------------------------------
# warm_up_converter(): where the models load
# ---------------------------------------------------------------------------


def test_warm_up_isolated_loads_models_in_worker_only(monkeypatch):
    monkeypatch.setattr(svc, "ENABLE_FIGURE_EXTRACTION", True)
    monkeypatch.setattr(svc, "ISOLATE_FIGURE_EXTRACTION", True)
    calls = []
    monkeypatch.setattr(svc, "_warm_up_worker", lambda: calls.append("worker"))
    monkeypatch.setattr(svc, "load_converter_models", lambda: calls.append("parent"))
    svc.warm_up_converter()
    assert calls == ["worker"]


def test_warm_up_in_process_loads_models_in_parent(monkeypatch):
    monkeypatch.setattr(svc, "ENABLE_FIGURE_EXTRACTION", True)
    calls = []
    monkeypatch.setattr(svc, "_warm_up_worker", lambda: calls.append("worker"))
    monkeypatch.setattr(svc, "load_converter_models", lambda: calls.append("parent"))
    svc.warm_up_converter()
    assert calls == ["parent"]


class _FakeFuture:
    def __init__(self, outcome):
        self._outcome = outcome

    def result(self, timeout=None):
        if isinstance(self._outcome, BaseException):
            raise self._outcome
        return self._outcome


class _FakePool:
    def __init__(self, outcome):
        self._outcome = outcome

    def submit(self, fn, *args):
        return _FakeFuture(self._outcome)


def test_warm_up_worker_failure_discards_pool_and_does_not_raise(monkeypatch, caplog):
    from concurrent.futures.process import BrokenProcessPool

    monkeypatch.setattr(svc, "_shutting_down", False)
    monkeypatch.setattr(svc, "_get_pool", lambda: _FakePool(BrokenProcessPool("died")))
    discarded = []
    monkeypatch.setattr(svc, "_discard_pool", lambda: discarded.append(True))
    svc._warm_up_worker()
    assert discarded == [True]
    assert "warm-up failed" in caplog.text


def test_warm_up_worker_reports_models_that_did_not_load(monkeypatch, caplog):
    monkeypatch.setattr(svc, "_shutting_down", False)
    monkeypatch.setattr(svc, "_get_pool", lambda: _FakePool(False))
    svc._warm_up_worker()
    assert "did not load" in caplog.text
    assert "ready" not in caplog.text


def test_shutdown_worker_blocks_new_pool(monkeypatch):
    monkeypatch.setattr(svc, "_shutting_down", False)
    monkeypatch.setattr(svc, "_pool", None)
    svc.shutdown_worker()
    with pytest.raises(RuntimeError):
        svc._get_pool()
    assert svc._pool is None


def _captionless(page_no):
    return {"element": None, "label": "Figure", "page_no": page_no,
            "bbox": _bbox(100, 500, 400, 300), "caption": None}


def _caption_para(text, page_no):
    return {"text": text, "page_no": page_no, "bbox": _bbox(100, 290, 400, 270)}


def test_recover_captions_continued_figure_on_next_page():
    """Docling linked Figure 3 on page 5; the continuation on page 6 must
    still get its own caption instead of being dropped as captionless."""
    linked = {"element": None, "label": "Figure", "page_no": 5,
              "bbox": _bbox(100, 500, 400, 300), "caption": "Figure 3. Export assay."}
    continued = _captionless(6)
    svc._recover_captions([linked, continued], [_caption_para("Figure 3. (continued)", 6)])
    assert continued["caption"] == "Figure 3. (continued)"


def test_recover_captions_supplement_restarts_numbering():
    main = {"element": None, "label": "Figure", "page_no": 2,
            "bbox": _bbox(100, 500, 400, 300), "caption": "Figure 1. Main result."}
    supp = _captionless(20)
    svc._recover_captions([main, supp], [_caption_para("Figure 1. Supplementary blot.", 20)])
    assert supp["caption"] == "Figure 1. Supplementary blot."


def test_recover_captions_skips_copy_of_caption_linked_on_same_page():
    """PyMuPDF re-reads a caption Docling already linked: it must not be
    attached to a second picture on that page."""
    linked = {"element": None, "label": "Figure", "page_no": 4,
              "bbox": _bbox(100, 500, 400, 300), "caption": "Figure 2. Localization."}
    other = {"element": None, "label": "Figure", "page_no": 4,
             "bbox": _bbox(100, 250, 400, 100), "caption": None}
    leftover = svc._recover_captions([linked, other], [_caption_para("Figure 2. Localization.", 4)])
    assert other["caption"] is None
    assert leftover == []


# ---------------------------------------------------------------------------
# Worker lifecycle: idle shutdown, max-jobs recycling, and lazy ML imports
# ---------------------------------------------------------------------------


class _TrackingFakePool:
    def __init__(self, outcome):
        self._outcome = outcome
        self.shutdown_calls = 0
        self.killed_procs = 0

        class _FakeProc:
            def __init__(self, outer):
                self._outer = outer

            def kill(self):
                self._outer.killed_procs += 1

        self._processes = {1: _FakeProc(self)}

    def submit(self, fn, *args):
        return _FakeFuture(self._outcome)

    def shutdown(self, wait=False, cancel_futures=True):
        self.shutdown_calls += 1


def test_figure_worker_idle_shutdown_terminates_pool(monkeypatch, tmp_path):
    """After _WORKER_IDLE_TIMEOUT_SECONDS with no jobs, the worker pool is
    killed so its ~1.5GB Docling model weights return to the OS."""
    import time as _time

    pool = _TrackingFakePool([])
    monkeypatch.setattr(svc, "_shutting_down", False)
    monkeypatch.setattr(svc, "_pool", pool)
    monkeypatch.setattr(svc, "_worker_active_jobs", 0)
    monkeypatch.setattr(svc, "_worker_completed_jobs", 0)
    monkeypatch.setattr(svc, "_WORKER_IDLE_TIMEOUT_SECONDS", 0.05)
    monkeypatch.setattr(svc, "_WORKER_MAX_JOBS", 0)

    try:
        result = svc._convert_isolated(tmp_path / "a.pdf", tmp_path, "a.pdf")
        assert result == []
        assert svc._pool is pool

        deadline = _time.monotonic() + 2.0
        while svc._pool is not None and _time.monotonic() < deadline:
            _time.sleep(0.02)

        assert svc._pool is None
        assert pool.killed_procs == 1
        assert pool.shutdown_calls == 1
    finally:
        with svc._pool_state_lock:
            svc._cancel_idle_timer_locked()


def test_figure_worker_idle_callback_skips_active_or_stale_generation(monkeypatch):
    """An idle timer racing with a new job must not kill an active worker."""
    pool = _TrackingFakePool([])
    monkeypatch.setattr(svc, "_pool", pool)
    monkeypatch.setattr(svc, "_idle_timer_gen", 5)
    monkeypatch.setattr(svc, "_worker_active_jobs", 1)

    svc._on_worker_idle(5)
    assert svc._pool is pool
    assert pool.killed_procs == 0

    monkeypatch.setattr(svc, "_worker_active_jobs", 0)
    svc._on_worker_idle(4)  # stale generation
    assert svc._pool is pool
    assert pool.killed_procs == 0

    svc._on_worker_idle(5)  # matching generation while idle
    assert svc._pool is None
    assert pool.killed_procs == 1


def test_figure_worker_recycles_after_max_jobs(monkeypatch, tmp_path):
    """Worker is recycled after _WORKER_MAX_JOBS conversions to bound RSS creep."""
    pool = _TrackingFakePool([])
    monkeypatch.setattr(svc, "_shutting_down", False)
    monkeypatch.setattr(svc, "_pool", pool)
    monkeypatch.setattr(svc, "_worker_active_jobs", 0)
    monkeypatch.setattr(svc, "_worker_completed_jobs", 0)
    monkeypatch.setattr(svc, "_WORKER_IDLE_TIMEOUT_SECONDS", 0.0)
    monkeypatch.setattr(svc, "_WORKER_MAX_JOBS", 2)

    svc._convert_isolated(tmp_path / "a.pdf", tmp_path, "a.pdf")
    assert svc._pool is pool
    assert pool.killed_procs == 0

    svc._convert_isolated(tmp_path / "b.pdf", tmp_path, "b.pdf")
    assert svc._pool is None
    assert pool.killed_procs == 1
    assert pool.shutdown_calls == 1


def test_figure_extraction_service_defers_heavy_ml_imports():
    """Importing figure_extraction_service in the parent process must not load
    docling, docling_core, or torch."""
    import subprocess
    import sys

    backend_dir = Path(__file__).resolve().parents[1]
    lib_dir = backend_dir.parent / "schematiq-lib"
    code = (
        "import sys; "
        f"sys.path.insert(0, {str(backend_dir)!r}); "
        f"sys.path.insert(0, {str(lib_dir)!r}); "
        "import app.services.figure_extraction_service; "
        "loaded = [m for m in ('docling', 'docling_core', 'torch', 'transformers') if m in sys.modules]; "
        "assert not loaded, f'unexpected heavy imports: {loaded}'"
    )
    proc = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr
