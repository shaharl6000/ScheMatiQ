"""Tests for build_kirli_eval_set.py and evaluate_protein_level.py.

The parts that matter are the ones that decide a label (which of Kirli's categories becomes a negative,
and what is thrown out) and the ones that turn window scores into a protein-level number, because a
mistake in either produces a plausible AUC that means nothing.
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"))

import build_kirli_eval_set as bk          # noqa: E402
import evaluate_protein_level as ep        # noqa: E402


# ------------------------------------------------------------------ the workbook

HEADER = ["UniProtLink", "Protein name", "RanGTP Stimulation", "Enrichment from input",
          "Molar Fraction in CRM1+RanGTP (x10^6)", "Molar Fraction in Input (x10^6)", "Category",
          "Simplified Localization UniProt", "Reported CRM1 interactions", "Mw (kDa)", "FLAGS",
          "Sorting", "id"]

ROWS = [
    # entry,      name,    ran,  enr,  molar, input, category,         loc,         reported, mw, flags
    ["AAA_HUMAN", "cargo", 3400, 2500, 420, 0.04, "Cargo A", "Cytoplasm", "", 38.8, ""],
    ["BBB_HUMAN", "cargo", 600, 10, 60, 0.04, "Cargo A", "Nucleus", "", 20.0, ""],
    ["CCC_HUMAN", "weak", 100, 5, 60, 0.04, "Cargo B", "Both", "", 30.0, ""],
    ["DDD_HUMAN", "nb", 0, 0.001, 0, 50, "Non-binder", "Cytoplasm", "", 25.0, ""],
    ["EEE_HUMAN", "nb", 0, 0.001, 0, 50, "Non-binder", "Nucleus", "", 44.0, ""],
    ["FFF_HUMAN", "nb-tm", 0, 0.001, 0, 50, "Non-binder", "Cytoplasm", "", 55.0, "TM"],
    ["GGG_HUMAN", "nb-lit", 0, 0.001, 0, 50, "Non-binder", "Both", "BioGrid", 18.0, ""],
    ["HHH_HUMAN", "amb", 50, 1, 5, 20, "Ambiguous", "Cytoplasm", "", 60.0, ""],
    ["III_HUMAN", "low", 0, 0, 2, 0, "Low Abundant Cargo", "", "", 12.0, ""],
    ["JJJ_HUMAN", "nup", 900, 900, 900, 10, "NUP", "Nucleus", "", 90.0, ""],
    ["KKK_HUMAN", "cargo-er", 3400, 2500, 420, 0.04, "Cargo A", "Cytoplasm", "", 38.8, "ER"],
]


@pytest.fixture
def workbook(tmp_path):
    from openpyxl import Workbook

    wb = Workbook()
    ws = wb.active
    ws.title = bk.SHEET
    ws.append([None] * len(HEADER))      # the sheet's first row groups the columns
    ws.append(HEADER)
    for r in ROWS:
        ws.append(r + ["A1", 1])
    path = tmp_path / "supp3.xlsx"
    wb.save(path)
    return path


def labelled(workbook, **kw):
    df = bk.read_main_table(workbook)
    return bk.label_and_filter(df, kw.get("use_cargo_b", False), kw.get("keep_flagged", False))


def test_read_main_table_takes_the_second_row_as_the_header(workbook):
    df = bk.read_main_table(workbook)
    assert len(df) == len(ROWS)
    assert list(df["entry_name"])[:2] == ["AAA_HUMAN", "BBB_HUMAN"]
    # Both molar-fraction columns are found by prefix, and told apart by the CRM1+RanGTP one's name.
    assert df.loc[0, "molar_fraction_crm1"] == 420
    assert df.loc[0, "molar_fraction_input"] == 0.04


def test_cargo_a_is_positive_and_non_binder_is_negative(workbook):
    df = labelled(workbook).set_index("entry_name")
    assert df.loc["AAA_HUMAN", "label"] == "1"
    assert df.loc["BBB_HUMAN", "label"] == "1"
    assert df.loc["DDD_HUMAN", "label"] == "0"
    assert df.loc["EEE_HUMAN", "label"] == "0"


def test_ambiguous_and_low_abundant_are_not_negatives(workbook):
    """The whole set rests on this: no evidence is not evidence of absence."""
    df = labelled(workbook).set_index("entry_name")
    for entry in ("HHH_HUMAN", "III_HUMAN"):
        assert df.loc[entry, "label"] == ""
        assert "no evidence either way" in df.loc[entry, "excluded_reason"]


def test_cargo_b_is_excluded_by_default_and_positive_on_request(workbook):
    assert labelled(workbook).set_index("entry_name").loc["CCC_HUMAN", "label"] == ""
    assert labelled(workbook, use_cargo_b=True).set_index("entry_name").loc["CCC_HUMAN", "label"] == "1"


def test_membrane_flagged_proteins_are_dropped_unless_asked_for(workbook):
    """A TM helix reads as NES-like to a sequence model, and a TM protein never meets nuclear CRM1, so
    keeping these would mark the model down for a fact of topology."""
    df = labelled(workbook).set_index("entry_name")
    assert df.loc["FFF_HUMAN", "label"] == "" and "flagged TM" in df.loc["FFF_HUMAN", "excluded_reason"]
    assert df.loc["KKK_HUMAN", "label"] == "" and "flagged ER" in df.loc["KKK_HUMAN", "excluded_reason"]
    kept = labelled(workbook, keep_flagged=True).set_index("entry_name")
    assert kept.loc["FFF_HUMAN", "label"] == "0"
    assert kept.loc["KKK_HUMAN", "label"] == "1"


def test_a_non_binder_contradicted_by_the_literature_is_dropped(workbook):
    df = labelled(workbook).set_index("entry_name")
    assert df.loc["GGG_HUMAN", "label"] == ""
    assert "reported CRM1 interaction" in df.loc["GGG_HUMAN", "excluded_reason"]


def test_transport_machinery_is_neither_class(workbook):
    df = labelled(workbook).set_index("entry_name")
    assert df.loc["JJJ_HUMAN", "label"] == ""
    assert "transport machinery" in df.loc["JJJ_HUMAN", "excluded_reason"]


# ------------------------------------------------------------------ metrics

def test_auc_matches_sklearn_on_random_data():
    rng = np.random.default_rng(0)
    y = rng.integers(0, 2, 400)
    s = rng.normal(size=400) + y * 0.8
    sk = pytest.importorskip("sklearn.metrics")
    assert ep.auc(y, s) == pytest.approx(sk.roc_auc_score(y, s), abs=1e-9)


def test_auc_handles_ties_as_mid_ranks():
    # Every score equal: no information, AUC 0.5 rather than 0 or 1.
    assert ep.auc(np.array([0, 1, 0, 1]), np.array([1.0, 1.0, 1.0, 1.0])) == pytest.approx(0.5)


def test_auc_is_one_for_a_perfect_ranking_and_zero_for_the_reverse():
    y, s = np.array([0, 0, 1, 1]), np.array([1.0, 2.0, 3.0, 4.0])
    assert ep.auc(y, s) == pytest.approx(1.0)
    assert ep.auc(y, -s) == pytest.approx(0.0)


def test_average_precision_matches_sklearn():
    rng = np.random.default_rng(1)
    y = rng.integers(0, 2, 200)
    s = rng.normal(size=200) + y
    sk = pytest.importorskip("sklearn.metrics")
    assert ep.average_precision(y, s) == pytest.approx(sk.average_precision_score(y, s), abs=1e-9)


def test_aggregate_scores_builds_the_four_per_protein_statistics():
    scores = pd.DataFrame({"accession": ["P1"] * 5 + ["P2"] * 3,
                           "score": [1.0, 2.0, 3.0, 4.0, 10.0, 5.0, 5.0, 5.0]})
    agg = ep.aggregate_scores(scores, top_k=2).set_index("accession")
    assert agg.loc["P1", "max"] == 10.0
    assert agg.loc["P1", "n_windows"] == 5
    assert agg.loc["P1", "top5_mean"] == pytest.approx(7.0)        # mean of 10 and 4
    assert agg.loc["P1", "max_minus_median"] == pytest.approx(7.0)  # median is 3
    # A protein whose windows all score the same has no standout segment and no defined z.
    assert agg.loc["P2", "max_minus_median"] == pytest.approx(0.0)
    assert np.isnan(agg.loc["P2", "max_z"])


def test_composition_matrix_is_frequencies_that_sum_to_one():
    m = ep.composition_matrix(pd.Series(["AAAC", "LLLL"]))
    assert m[0, ep.AA.index("A")] == pytest.approx(0.75)
    assert m[0, ep.AA.index("C")] == pytest.approx(0.25)
    assert m[1, ep.AA.index("L")] == pytest.approx(1.0)
    assert m.sum(axis=1) == pytest.approx([1.0, 1.0])


# ------------------------------------------------------------------ windows

def test_emit_windows_covers_every_offset_and_no_more(tmp_path):
    df = pd.DataFrame({"accession": ["P1"], "sequence": ["ACDEFGHIKL"], "y": [1], "seq_len": [10]})
    out = tmp_path / "w.csv"
    ep.emit_windows(df, out, lengths=(4,), stride=1)
    w = pd.read_csv(out)
    assert len(w) == 10 - 4 + 1
    assert list(w["start"]) == list(range(7))
    assert w.loc[0, "peptide"] == "ACDE"
    assert w.loc[6, "peptide"] == "HIKL"      # the last window ends on the last residue


def test_emit_windows_skips_a_protein_shorter_than_the_window(tmp_path):
    df = pd.DataFrame({"accession": ["P1", "P2"], "sequence": ["ACD", "ACDEFGHIKL"],
                       "y": [1, 0], "seq_len": [3, 10]})
    out = tmp_path / "w.csv"
    ep.emit_windows(df, out, lengths=(8,), stride=1)
    w = pd.read_csv(out)
    assert set(w["accession"]) == {"P2"}


def test_load_eval_set_keeps_only_labelled_rows_without_training_overlap(tmp_path):
    path = tmp_path / "eval.csv"
    pd.DataFrame({
        "accession": ["P1", "P2", "P3", "P4"],
        "sequence": ["ACDEFG", "ACDEFG", "ACDEFG", ""],
        "label": ["1", "0", "1", "0"],
        "training_overlap": ["", "", "same accession as a training protein", ""],
    }).to_csv(path, index=False)
    df = ep.load_eval_set(path)
    assert list(df["accession"]) == ["P1", "P2"]
    assert list(df["y"]) == [1, 0]
