"""Tests for merge_nes_tables.py: the union of two ScheMatiQ exports, without inventing rows."""
import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset" / "merge_nes_tables.py"
spec = importlib.util.spec_from_file_location("merge_nes_tables", HERE)
mnt = importlib.util.module_from_spec(spec)
sys.modules["merge_nes_tables"] = mnt
spec.loader.exec_module(mnt)


def table(rows, extra=None):
    cols = ["Source Document", "Full Name", "Nes Peptide Sequence", "Nes Coordinates",
            "Observation Unit", "Nes Verdict"]
    df = pd.DataFrame(rows, columns=cols[:len(rows[0])])
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    if extra:
        for c, v in extra.items():
            df[c] = v
    return df


# ---- the deduplication key ----

def test_same_paper_protein_and_peptide_is_one_experiment():
    a = table([["paper1.pdf", "Protein A", "LQEMVADLEL"]])
    b = table([["paper1.pdf", "Protein A", "LQEMVADLEL"]])
    out, stats, _notes = mnt.merge([("a", a), ("b", b)])
    assert len(out) == 1
    assert stats["b"]["replaced"] == 1


def test_the_later_table_wins_on_a_shared_key():
    a = table([["p.pdf", "A", "LQEM", "", "", "old verdict"]])
    b = table([["p.pdf", "A", "LQEM", "", "", "new verdict"]])
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    assert out.loc[0, "Nes Verdict"] == "new verdict"
    assert out.loc[0, mnt.PROVENANCE] == "b"


def test_the_peptide_is_matched_case_and_space_insensitively():
    a = table([["p.pdf", "A", "lqem vadlel"]])
    b = table([["p.pdf", "A", "LQEMVADLEL"]])
    # the key normalises inner whitespace, so these are the same peptide
    assert mnt.row_key(a.iloc[0]) == mnt.row_key(b.iloc[0])


def test_a_different_paper_about_the_same_segment_stays_a_separate_row():
    a = table([["paper1.pdf", "A", "LQEM"]])
    b = table([["paper2.pdf", "A", "LQEM"]])
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    assert len(out) == 2, "two papers reporting the same segment are two statements"


def test_a_different_segment_of_one_protein_stays_a_separate_row():
    a = table([["p.pdf", "A", "LQEMVADLEL"], ["p.pdf", "A", "ISWLALFQL"]])
    out, _, _notes = mnt.merge([("a", a)])
    assert len(out) == 2


def test_a_row_with_no_peptide_falls_back_to_its_coordinates():
    a = table([["p.pdf", "A", "", "120-135"]])
    b = table([["p.pdf", "A", "", "200-215"]])
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    assert len(out) == 2, "different coordinates are different segments"


def test_rows_with_neither_peptide_nor_coordinates_are_not_merged_together():
    a = table([["p.pdf", "A", "", "", "unit one"], ["p.pdf", "A", "", "", "unit two"]])
    out, _, _notes = mnt.merge([("a", a)])
    assert len(out) == 2, "an empty key must never collapse unrelated rows"


def test_two_rows_identical_even_in_the_observation_unit_do_collapse():
    a = table([["p.pdf", "A", "", "", "u"], ["p.pdf", "A", "", "", "u"]])
    out, _, _notes = mnt.merge([("a", a)])
    assert len(out) == 1


# ---- columns ----

def test_a_column_only_the_newer_export_has_is_kept_and_empty_for_older_rows():
    a = table([["p.pdf", "A", "AAAA"]])
    b = table([["p.pdf", "B", "BBBB"]], extra={"Mutation Experiment Level": "single residue"})
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    assert "Mutation Experiment Level" in out.columns
    byname = out.set_index("Full Name")["Mutation Experiment Level"]
    assert byname["B"] == "single residue"
    assert byname["A"] == "", "a row from the older export has no value for a column it never had"


def test_cells_are_never_blended_between_the_two_exports():
    a = table([["p.pdf", "A", "AAAA", "", "", "verdict from a"]], extra={"Comments": "note from a"})
    b = table([["p.pdf", "A", "AAAA", "", "", ""]], extra={"Comments": ""})
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    # b wins whole; a's non-empty cells do not leak into it
    assert out.loc[0, "Nes Verdict"] == ""
    assert out.loc[0, "Comments"] == ""


def test_provenance_records_which_export_the_row_came_from():
    a = table([["p.pdf", "A", "AAAA"]])
    b = table([["p.pdf", "B", "BBBB"]])
    out, _, _notes = mnt.merge([("a", a), ("b", b)])
    assert set(out[mnt.PROVENANCE]) == {"a", "b"}


def test_provenance_is_not_numeric_so_it_cannot_become_a_feature():
    a = table([["p.pdf", "A", "AAAA"]])
    out, _, _notes = mnt.merge([("a", a)])
    assert pd.to_numeric(out[mnt.PROVENANCE], errors="coerce").isna().all()


# ---- nested peptides: the same NES rewritten ----

def test_a_peptide_contained_in_another_is_reported():
    df = table([["p.pdf", "A", "LQEMVADLEL"], ["q.pdf", "A", "GNEDIISRLQEMVADLELQQD"]])
    pairs = mnt.nested_pairs(df)
    assert len(pairs) == 1
    name, short, long = pairs[0]
    assert short == "LQEMVADLEL" and short in long


def test_nested_pairs_are_only_sought_within_one_protein():
    df = table([["p.pdf", "A", "LQEMVADLEL"], ["p.pdf", "B", "GNEDIISRLQEMVADLELQQD"]])
    assert mnt.nested_pairs(df) == []


def test_a_short_peptide_is_not_called_nested_by_accident():
    df = table([["p.pdf", "A", "LQE"], ["p.pdf", "A", "GNEDIISRLQEMVADLEL"]])
    assert mnt.nested_pairs(df) == [], "3 residues match too much to mean anything"


def test_identical_peptides_are_not_reported_as_nested():
    df = table([["p.pdf", "A", "LQEMVADLEL"], ["q.pdf", "A", "LQEMVADLEL"]])
    assert mnt.nested_pairs(df) == []


# ---- end to end ----

def test_the_merge_keeps_every_distinct_experiment(tmp_path):
    a = table([["p1.pdf", "A", "AAAALLLL"], ["p2.pdf", "B", "BBBBLLLL"]])
    b = table([["p1.pdf", "A", "AAAALLLL"], ["p3.pdf", "C", "CCCCLLLL"]])
    out, stats, _notes = mnt.merge([("a", a), ("b", b)])
    assert len(out) == 3
    assert stats["a"]["new"] == 2
    assert stats["b"]["new"] == 1 and stats["b"]["replaced"] == 1


def test_a_table_without_the_key_columns_is_refused(tmp_path, capsys):
    bad = tmp_path / "bad.csv"
    pd.DataFrame({"something": ["x"]}).to_csv(bad, index=False)
    out = tmp_path / "out.csv"
    sys.argv = ["merge_nes_tables.py", str(bad), "--out", str(out)]
    with pytest.raises(SystemExit) as e:
        mnt.main()
    assert "ScheMatiQ NES table" in str(e.value)


def test_main_writes_the_merged_table(tmp_path):
    p1, p2 = tmp_path / "one.csv", tmp_path / "two.csv"
    table([["p1.pdf", "A", "AAAALLLL"]]).to_csv(p1, index=False)
    table([["p2.pdf", "B", "BBBBLLLL"]]).to_csv(p2, index=False)
    out = tmp_path / "merged.csv"
    sys.argv = ["merge_nes_tables.py", str(p1), str(p2), "--out", str(out)]
    mnt.main()
    got = pd.read_csv(out, dtype=str).fillna("")
    assert len(got) == 2
    assert set(got["Full Name"]) == {"A", "B"}


# ---- --prefer-labelled: a later row with no label must not discard an earlier row's label ----

def labelled_positive(peptide="LQEMVADLEL", name="A", doc="p.pdf"):
    """A row label_row() calls '1': a positive class, a proving verdict, and CRM1 evidence."""
    return table([[doc, name, peptide]], extra={
        "Nesdb Classification": "NES - reporter",
        "Nes Verdict": "Proven NES - the reporter was exported",
        "Crm1 Dependence Of This Nes": "LMB sensitive",
        "Source Of Nes Boundaries": "deletion mapping in the paper",
    })


def unlabelled_same_experiment(extra=None, peptide="LQEMVADLEL", name="A", doc="p.pdf"):
    """The same experiment as labelled_positive(), with the deciding cells left empty."""
    base = {"Nesdb Classification": "", "Nes Verdict": "", "Crm1 Dependence Of This Nes": "",
            "Source Of Nes Boundaries": ""}
    base.update(extra or {})
    return table([[doc, name, peptide]], extra=base)


def test_without_the_flag_an_unlabelled_later_row_still_wins():
    out, _, _notes = mnt.merge([("old", labelled_positive()), ("new", unlabelled_same_experiment())])
    assert len(out) == 1
    assert out.iloc[0]["prov_source_table"] == "new"
    assert mnt.label_row(out.iloc[0])[0] == ""


def test_prefer_labelled_keeps_the_earlier_labelled_row():
    out, stats, notes = mnt.merge([("old", labelled_positive()),
                                   ("new", unlabelled_same_experiment())], prefer_labelled=True)
    assert len(out) == 1
    assert out.iloc[0]["prov_source_table"] == "old"
    assert mnt.label_row(out.iloc[0])[0] == "1"
    assert stats["new"]["kept_for_label"] == 1
    assert len(notes["kept"]) == 1 and notes["kept"][0][1] == "1"


def test_prefer_labelled_still_lets_a_labelled_later_row_win():
    """The flag protects a label from an empty cell, not from a newer reading of the paper."""
    newer = labelled_positive()
    newer["Nes Verdict"] = "Proven NES - a second, better experiment"
    out, _, _notes = mnt.merge([("old", labelled_positive()), ("new", newer)], prefer_labelled=True)
    assert len(out) == 1
    assert out.iloc[0]["prov_source_table"] == "new"
    assert out.iloc[0]["Nes Verdict"].endswith("a second, better experiment")


def test_a_later_row_naming_a_prediction_tool_overrides_the_earlier_label():
    """The firmest rule in the pipeline: a predictor-chosen segment never enters training."""
    new = unlabelled_same_experiment({"Source Of Nes Boundaries": "picked by a prediction tool (NetNES)"})
    out, stats, notes = mnt.merge([("old", labelled_positive()), ("new", new)], prefer_labelled=True)
    assert len(out) == 1
    assert out.iloc[0]["prov_source_table"] == "new"
    assert mnt.label_row(out.iloc[0])[0] == ""
    assert stats["new"]["kept_for_label"] == 0
    assert len(notes["disqualified"]) == 1 and not notes["kept"]


def test_a_later_predicted_only_row_also_overrides_the_earlier_label():
    new = unlabelled_same_experiment({"Nesdb Classification": "Predicted only"})
    out, _, notes = mnt.merge([("old", labelled_positive()), ("new", new)], prefer_labelled=True)
    assert out.iloc[0]["prov_source_table"] == "new"
    assert len(notes["disqualified"]) == 1


def test_opposite_labels_are_reported_and_the_later_one_wins():
    neg = table([["p.pdf", "A", "LQEMVADLEL"]], extra={
        "Nesdb Classification": "Not an NES",
        "Nes Verdict": "Proven not NES - mutating it changed nothing",
    })
    out, _, notes = mnt.merge([("old", labelled_positive()), ("new", neg)], prefer_labelled=True)
    assert len(out) == 1
    assert mnt.label_row(out.iloc[0])[0] == "0"
    assert len(notes["conflict"]) == 1
    _key, before, _gb, after, _ga = notes["conflict"][0]
    assert (before, after) == ("1", "0")


def test_a_label_only_the_later_table_has_is_kept():
    out, _, notes = mnt.merge([("old", unlabelled_same_experiment()), ("new", labelled_positive())],
                              prefer_labelled=True)
    assert len(out) == 1
    assert mnt.label_row(out.iloc[0])[0] == "1"
    assert not notes["kept"] and not notes["conflict"]


def test_prefer_labelled_does_not_change_the_row_count():
    """It chooses between two rows of one experiment; it never adds or drops an experiment."""
    a = pd.concat([labelled_positive(peptide="LQEMVADLEL"),
                   labelled_positive(peptide="IIISLARLPL")], ignore_index=True)
    b = pd.concat([unlabelled_same_experiment(peptide="LQEMVADLEL"),
                   labelled_positive(peptide="MTKKFGTLTI")], ignore_index=True)
    plain, _, _n = mnt.merge([("old", a), ("new", b)])
    kept, _, _n2 = mnt.merge([("old", a), ("new", b)], prefer_labelled=True)
    assert len(plain) == len(kept) == 3
