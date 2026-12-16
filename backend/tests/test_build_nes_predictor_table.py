"""Tests for backend/scripts/nes_dataset/build_nes_predictor_table.py (training table for an NES predictor)."""

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset" / "build_nes_predictor_table.py"
_spec = importlib.util.spec_from_file_location("build_nes_predictor_table", _SCRIPT)
bnp = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bnp)


@pytest.mark.parametrize("cell, expected", [
    ("LQLPPLERLTL", "LQLPPLERLTL"),
    ("LeaIdqLhLe", "LEAIDQLHLE"),
    ("SLWGEHILALKN LKL", "SLWGEHILALKN"),          # not glued across the space
    ("LQLPPLERLTL (residues 75-85)", "LQLPPLERLTL"),  # the word "residues" is not appended
    ("LxxxMxxVxL", ""),                            # a consensus with x is not a peptide
    ("KRIEELL-YKISLTT", "KRIEELL"),                # equal length: the first word
    ("", ""),
])
def test_peptide_of_reads_one_whole_word(cell, expected):
    assert bnp.peptide_of(pd.Series({"Nes Peptide Sequence": cell})) == expected


def _row(cls, verdict, own="", protein="", source=""):
    return pd.Series({"Nesdb Classification": cls, "Nes Verdict": verdict,
                      "Crm1 Dependence Of This Nes": own, "Experimental Evidence For Crm1 Mediated Export": protein,
                      "Source Of Nes Boundaries": source})


@pytest.mark.parametrize("source", ["Prediction tool", "Reporter-tested segment; Prediction tool",
                                    "Prediction tool - NetNES"])
def test_segment_from_a_prediction_tool_is_never_labeled(source):
    assert bnp.label_row(_row("NES - reporter", "Proven NES - x", own="LMB sensitive", source=source)) == \
        ("", "source is a prediction tool")
    assert bnp.label_row(_row("Not an NES", "Proven not NES - x", source=source))[0] == ""


def test_negative_needs_a_negative_verdict():
    assert bnp.label_row(_row("Not an NES", "Proven not NES - GFP fusion diffuse")) == ("0", "negative: Not an NES")
    assert bnp.label_row(_row("Not an NES", "Not functional - failed to export Rev(1.4)-GFP"))[0] == "0"
    for verdict in ["Not tested", "Contradicted - x", "Proven NES - x", ""]:
        assert bnp.label_row(_row("Not an NES", verdict))[0] == ""


def test_functional_verdict_counts_as_proven_nes():
    assert bnp.label_row(_row("NES - reporter", "Functional - x", own="LMB sensitive")) == ("1", "positive")


def test_label_positive_needs_crm1_evidence():
    assert bnp.label_row(_row("NES - reporter", "Proven NES - x", own="LMB sensitive")) == ("1", "positive")
    assert bnp.label_row(_row("NES - reporter", "Proven NES - x", protein="Binds CRM1"))[0] == "1"
    assert bnp.label_row(_row("NES - reporter", "Proven NES - x"))[0] == ""


def test_not_crm1_export_is_not_a_negative_even_when_not_an_nes():
    label, group = bnp.label_row(_row("Not an NES", "Not CRM1 export (protein level) - importin route"))
    assert label == "" and "check by hand" in group


def test_predicted_only_is_never_labeled():
    assert bnp.label_row(_row("Predicted only", "Not tested"))[0] == ""
    assert bnp.label_row(_row("Predicted only", "Proven NES - x", own="LMB sensitive"))[0] == ""


def _table(rows):
    df = pd.DataFrame(rows, columns=["uniprot_accession", "nes_peptide", "nes_start", "nes_end", "label"])
    df["nes_length"] = df["nes_end"] - df["nes_start"] + 1
    return bnp.dedupe(df)


def test_dedupe_overlapping_same_label_keeps_one():
    df = _table([["P1", "LTRLLARM", 10, 17, "1"], ["P1", "ELTRLLARMW", 9, 18, "1"]])
    assert df["use_for_training"].tolist() == [True, False]


def test_dedupe_keeps_the_row_placed_by_peptide():
    df = pd.DataFrame([["P1", "LTRLLARMW", 10, 18, "1", 0], ["P1", "ELTRLLARM", 9, 17, "1", 1]],
                      columns=["uniprot_accession", "nes_peptide", "nes_start", "nes_end", "label",
                               "nes_confirmed_by_peptide"])
    df["nes_length"] = df["nes_end"] - df["nes_start"] + 1
    df = bnp.dedupe(df)
    assert df["use_for_training"].tolist() == [False, True]
    assert df.at[0, "training_note"] == "overlaps row 1 with the same label"


def test_dedupe_overlapping_opposite_labels_kept_and_flagged():
    df = _table([["P1", "LENNLRELQI", 10, 19, "0"], ["P1", "AINKLENNLRELQICPAT", 6, 23, "1"]])
    assert df["use_for_training"].tolist() == [True, True]
    assert df["overlaps_opposite_label"].tolist() == [1, 1]


def test_dedupe_drops_a_negative_that_is_the_positive_nes_mutated():
    # LENNLRELQI works, LENNARELQI (L -> A) does not: one NES, with the mutation that proves it.
    df = _table([["P1", "LENNLRELQI", 10, 19, "1"], ["P1", "LENNARELQI", 10, 19, "0"]])
    assert df["use_for_training"].tolist() == [True, False]
    assert df.at[1, "training_note"] == "the NES of row 0 with a mutation, not another NES"
    assert df["overlaps_opposite_label"].tolist() == [0, 0]


def test_same_nes_mutated_only_for_substitutions():
    assert bnp.same_nes_mutated("LENNLRELQI", "LENNARELQI")          # one residue changed
    assert bnp.same_nes_mutated("AAMLERLLQIAA", "LERLAQI")           # the shorter one, mutated, inside
    assert not bnp.same_nes_mutated("LENNLRELQI", "LENNLRELQI")      # the same peptide
    assert not bnp.same_nes_mutated("LENNLRELQI", "AINKLENNLRELQI")  # other boundaries, not a mutation
    assert not bnp.same_nes_mutated("LENNLRELQI", "MQTPVSDWKY")      # a different NES
    assert bnp.same_nes_mutated("LQLRL", "LQLKL")                    # 5 residues: still compared
    assert not bnp.same_nes_mutated("LQLR", "LQLK")                  # under 5 residues: too little to tell


def test_find_protein_prefers_entry_matching_the_coordinates(monkeypatch):
    pep = "KVIDTLTCGFADLMG"
    fragment = {"acc": "FRAG", "reviewed": True, "seq": "MSTN" + pep + "A" * 20}
    full = {"acc": "FULL", "reviewed": True, "seq": "M" * 120 + pep + "A" * 60}
    monkeypatch.setattr(bnp, "search_uniprot", lambda name, org, cache, online: [fragment, full])
    row = pd.Series({"Full Name": "core protein", "Nes Peptide Sequence": pep, "Nes Coordinates": "121-135",
                     "Organism": "Hepatitis C virus"})
    rec, how = bnp.find_protein(row, None, False)
    assert rec["acc"] == "FULL" and how == "peptide in sequence"


class _PepCache:
    def __init__(self, recs):
        self.data = {"search": {}, "alphafold": {}, "peptide": recs}


def test_find_protein_falls_back_to_peptide_search(monkeypatch):
    pep = "LLTKPWDIIP"
    other = {"acc": "OTHER", "reviewed": True, "organism": "Zika virus", "seq": "MM" + pep + "AAAA"}
    mine = {"acc": "DENV2", "reviewed": False, "organism": "Dengue virus 2", "seq": "M" * 30 + pep + "AAAA"}
    monkeypatch.setattr(bnp, "search_uniprot", lambda *a, **k: [])   # the names find nothing
    row = pd.Series({"Full Name": "Non-structural protein 5", "Nes Peptide Sequence": pep,
                     "Nes Coordinates": "", "Organism": "Dengue virus 2"})
    rec, how = bnp.find_protein(row, _PepCache({pep: [other, mine]}), False)
    assert rec["acc"] == "DENV2" and how == "found by peptide search"


def test_peptide_search_skips_short_peptides():
    assert bnp.search_by_peptide("LQLPPL", _PepCache({"LQLPPL": [{"acc": "X"}]}), False) == []


def test_parse_cluster_tsv_maps_members_to_representative():
    tsv = "P1\tP1\nP1\tQ9\nP5\tP5\n"
    assert bnp.parse_cluster_tsv(tsv) == {"P1": "P1", "Q9": "P1", "P5": "P5"}


def test_add_clusters_falls_back_to_group_id_without_mmseqs(monkeypatch):
    monkeypatch.setattr(bnp, "find_mmseqs", lambda given: None)
    res = pd.DataFrame({"uniprot_accession": ["P1", ""], "group_id": ["P1", "Some protein"]})
    cache = type("C", (), {"data": {"search": {}}})()
    args = type("A", (), {"no_cluster": False, "mmseqs": None, "cluster_min_id": 0.3, "cluster_cov": 0.8})()
    bnp.add_clusters(res, cache, args)
    assert res["cluster_id"].tolist() == ["P1", "Some protein"]


def test_add_clusters_uses_representative(monkeypatch):
    monkeypatch.setattr(bnp, "find_mmseqs", lambda given: "mmseqs")
    monkeypatch.setattr(bnp, "cluster_proteins", lambda seqs, *a: {"P1": "P1", "Q9": "P1"})
    res = pd.DataFrame({"uniprot_accession": ["P1", "Q9", ""], "group_id": ["P1", "Q9", "X"]})
    cache = type("C", (), {"data": {"search": {"k": [{"acc": "P1", "seq": "MAAA"}, {"acc": "Q9", "seq": "MAAV"}]}}})()
    args = type("A", (), {"no_cluster": False, "mmseqs": None, "cluster_min_id": 0.3, "cluster_cov": 0.8})()
    bnp.add_clusters(res, cache, args)
    assert res["cluster_id"].tolist() == ["P1", "P1", "X"]


def test_dedupe_keeps_and_flags_segments_of_unusual_length():
    df = _table([["P1", "LKLPS", 10, 14, "0"], ["P2", "L" * 47, 584, 630, "0"], ["P3", "LQLPPLERLTL", 75, 85, "1"]])
    assert df["use_for_training"].tolist() == [True, True, True]
    assert df["length_outside_8_25"].tolist() == [1, 1, 0]


_SEQ = "MAAAAAAAAAAKKLQLPPLERLTLDDAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
_REC = {"acc": "P00001", "reviewed": True, "organism": "Homo sapiens", "lineage": [], "seq": _SEQ,
        "phospho": [], "nls": []}


def _feat_row(pep, coords=""):
    return pd.Series({"Full Name": "Test protein", "Alternative Names": "", "Source Document": "x",
                      "Organism": "Homo sapiens (Human)", "Nes Peptide Sequence": pep, "Nes Coordinates": coords})


def test_features_take_only_the_sequence_from_uniprot(monkeypatch):
    monkeypatch.setattr(bnp, "search_uniprot", lambda *a, **k: [_REC])
    out = bnp.features(_feat_row("LQLPPAERATL", "14-24"), cache=None, online=False)   # differs from UniProt
    assert out["uniprot_accession"] == "P00001" and out["protein_sequence"] == _SEQ
    assert out["nes_peptide"] == "LQLPPAERATL"                       # the ScheMatiQ peptide, as written
    assert (out["nes_start"], out["nes_end"], out["nes_length"]) == (14, 24, 11)   # ScheMatiQ coordinates
    assert set(out) == {"uniprot_accession", "uniprot_match", "protein_sequence", "nes_peptide", "nes_start",
                        "nes_end", "nes_length", "dist_to_n_terminus", "dist_to_c_terminus", "distance_from"}
    # placed where the peptide sits in the sequence (2 residues differ), not taken from UniProt annotations
    assert (out["dist_to_n_terminus"], out["dist_to_c_terminus"]) == (13, len(_SEQ) - 24)


def test_distances_follow_the_peptide_not_the_coordinates(monkeypatch):
    monkeypatch.setattr(bnp, "search_uniprot", lambda *a, **k: [_REC])
    out = bnp.features(_feat_row("LQLPPLERLTL", "114-124"), cache=None, online=False)   # paper numbering differs
    assert out["nes_start"] == 114                                   # ScheMatiQ coordinates kept as written
    assert out["dist_to_n_terminus"] == 13 and out["distance_from"] == "peptide in sequence"


def test_features_length_from_coordinates_when_there_is_no_peptide(monkeypatch):
    monkeypatch.setattr(bnp, "search_uniprot", lambda *a, **k: [_REC])
    out = bnp.features(_feat_row("", "14-24"), cache=None, online=False)
    assert out["nes_peptide"] == "" and out["nes_length"] == 11


def test_features_keep_the_schematiq_nes_with_no_uniprot_match(monkeypatch):
    monkeypatch.setattr(bnp, "search_uniprot", lambda *a, **k: [])
    monkeypatch.setattr(bnp, "search_by_peptide", lambda *a, **k: [])
    out = bnp.features(_feat_row("LQLPPLERLTL", "75-85"), cache=None, online=False)
    assert out["uniprot_accession"] == "" and out["protein_sequence"] == ""
    assert out["nes_peptide"] == "LQLPPLERLTL" and out["nes_start"] == 75

def test_place_in_sequence_falls_back_to_coordinates_for_a_heavily_mutated_peptide():
    # An alanine scan of PKI's NES: 5 of 10 residues replaced, far past best_hit's tolerance of 2.
    # The paper's coordinates are the wild-type ones, so they still place it.
    seq = "M" * 36 + "LALKLAGLDI" + "N" * 50
    assert bnp.best_hit("AAAKAAGADA", seq) is None
    assert bnp.place_in_sequence("AAAKAAGADA", (37, 46), seq) == (36, 46, "coordinates (peptide not found)")


def test_place_in_sequence_prefers_the_peptide_over_the_coordinates():
    seq = "M" * 36 + "LALKLAGLDI" + "N" * 50
    assert bnp.place_in_sequence("LALKLAGLDI", (99, 108), seq) == (36, 46, "peptide in sequence")


def test_place_in_sequence_gives_up_when_the_coordinates_do_not_fit():
    assert bnp.place_in_sequence("AAAKAAGADA", (900, 909), "MLALKLAGLDI") is None


def test_add_clusters_also_uses_proteins_found_by_peptide_search(monkeypatch):
    monkeypatch.setattr(bnp, "find_mmseqs", lambda given: "mmseqs")
    seen = {}

    def fake_cluster(seqs, *a):
        seen.update(seqs)
        return {"P1": "P1", "Q9": "P1"}

    monkeypatch.setattr(bnp, "cluster_proteins", fake_cluster)
    res = pd.DataFrame({"uniprot_accession": ["P1", "Q9"], "group_id": ["P1", "Q9"]})
    # Q9 was found by peptide search, so it is only in the "peptide" store.
    cache = type("C", (), {"data": {"search": {"k": [{"acc": "P1", "seq": "MAAA"}]},
                                   "peptide": {"LLLL": [{"acc": "Q9", "seq": "MAAV"}]}}})()
    args = type("A", (), {"no_cluster": False, "mmseqs": None, "cluster_min_id": 0.3, "cluster_cov": 0.8})()
    bnp.add_clusters(res, cache, args)
    assert set(seen) == {"P1", "Q9"}                 # both reached MMseqs2
    assert res["cluster_id"].tolist() == ["P1", "P1"]


def test_require_columns_exits_when_a_label_column_is_missing():
    full = pd.DataFrame(columns=bnp.REQUIRED_COLUMNS)
    bnp.require_columns(full)                        # no exception
    with pytest.raises(SystemExit) as e:
        bnp.require_columns(full.drop(columns=["Nes Verdict"]))
    assert "Nes Verdict" in str(e.value)


def test_split_groups_join_proteins_of_one_mmseqs_cluster():
    res = pd.DataFrame({"group_id": ["P1", "Q9", "P5"], "cluster_id": ["P1", "P1", "P5"],
                        "nes_peptide": ["LQLPPLERLTL", "MKKLSELLGL", "AAAAAAAAAA"]})
    bnp.add_split_groups(res)
    g = res["split_group"].tolist()
    assert g[0] == g[1] != g[2]


def test_split_groups_join_similar_nes_peptides_of_different_proteins():
    res = pd.DataFrame({"group_id": ["P1", "P2"], "cluster_id": ["P1", "P2"],
                        "nes_peptide": ["LQLPPLERLTL", "LQLPPLERLTI"]})
    bnp.add_split_groups(res)
    assert res["split_group"].nunique() == 1


FILLER_A = "MKVLEDTWQRSNACFGHIYPMKVLEDTWQRSNACFGHIYP"
FILLER_B = "GGSGGSGGSTTTPPPAAAEEEKKKDDDNNNQQQRRRHHH"
SHARED = "ACDEFGHIKLMNPQRSTVWY"          # 20 residues, high entropy


def test_split_groups_join_proteins_sharing_a_long_near_identical_stretch():
    """The fourth rule: PBX1 and its fly ortholog got singleton clusters and straddled the split."""
    res = pd.DataFrame({
        "group_id": ["P1", "P2"], "cluster_id": ["P1", "P2"],
        "uniprot_accession": ["P1", "P2"],
        "protein_sequence": [FILLER_A + SHARED + FILLER_A, FILLER_B + SHARED + FILLER_B],
        "nes_peptide": ["LQLPPLERLTL", "MKKASEMWGV"],   # under the 70% peptide rule
    })
    bnp.add_split_groups(res)
    assert res["split_group"].nunique() == 1, "an ortholog pair must not straddle the split"


def test_that_rule_can_be_switched_off_to_reproduce_an_older_table():
    res = pd.DataFrame({
        "group_id": ["P1", "P2"], "cluster_id": ["P1", "P2"],
        "uniprot_accession": ["P1", "P2"],
        "protein_sequence": [FILLER_A + SHARED + FILLER_A, FILLER_B + SHARED + FILLER_B],
        "nes_peptide": ["LQLPPLERLTL", "MKKASEMWGV"],
    })
    bnp.add_split_groups(res, local_window=0)
    assert res["split_group"].nunique() == 2


def test_unrelated_proteins_are_not_joined_by_the_fourth_rule():
    res = pd.DataFrame({
        "group_id": ["P1", "P2"], "cluster_id": ["P1", "P2"],
        "uniprot_accession": ["P1", "P2"],
        "protein_sequence": [FILLER_A + SHARED, FILLER_B + "WYVTSRQPNMLKIHGFEDCA"],
        "nes_peptide": ["LQLPPLERLTL", "MKKASEMWGV"],
    })
    bnp.add_split_groups(res)
    assert res["split_group"].nunique() == 2


def test_a_shared_his_tag_does_not_merge_two_split_groups():
    """Expression tags match everywhere; merging on them would collapse unrelated families."""
    tag = "HHHHHHHHHHHHHHHHHHHH"
    res = pd.DataFrame({
        "group_id": ["P1", "P2"], "cluster_id": ["P1", "P2"],
        "uniprot_accession": ["P1", "P2"],
        "protein_sequence": [FILLER_A + tag + FILLER_A, FILLER_B + tag + FILLER_B],
        "nes_peptide": ["LQLPPLERLTL", "MKKASEMWGV"],
    })
    bnp.add_split_groups(res)
    assert res["split_group"].nunique() == 2


def test_the_fourth_rule_joins_every_row_of_both_proteins():
    res = pd.DataFrame({
        "group_id": ["P1", "P1", "P2"], "cluster_id": ["P1", "P1", "P2"],
        "uniprot_accession": ["P1", "P1", "P2"],
        "protein_sequence": [FILLER_A + SHARED + FILLER_A] * 2 + [FILLER_B + SHARED + FILLER_B],
        "nes_peptide": ["LQLPPLERLTL", "VVEEMWRTLA", "MKKASEMWGV"],
    })
    bnp.add_split_groups(res)
    assert res["split_group"].nunique() == 1


def _split_table(n_groups=40, seed=0):
    rows = []
    for k in range(n_groups):
        for j in range(1 + k % 3):  # groups of 1-3 rows
            rows.append({"split_group": f"S{k}", "group_id": f"P{k}",
                         "label": "1" if (k + j) % 3 else "0", "use_for_training": True})
        rows.append({"split_group": f"S{k}", "group_id": f"P{k}", "label": "", "use_for_training": False})
    for k in range(10):  # groups with no training rows
        rows.append({"split_group": f"U{k}", "group_id": f"U{k}", "label": "", "use_for_training": False})
    return pd.DataFrame(rows)


def test_assign_folds_keeps_each_group_in_one_fold():
    res = _split_table()
    bnp.assign_folds(res, 5, seed=1)
    assert sorted(res["fold"].unique()) == [0, 1, 2, 3, 4]
    assert (res.groupby("split_group")["fold"].nunique() == 1).all()


def test_assign_folds_balances_rows_and_label_share():
    res = _split_table(n_groups=200)
    bnp.assign_folds(res, 5, seed=3)
    t = res[res["use_for_training"]]
    sizes = t.groupby("fold").size()
    assert sizes.max() - sizes.min() <= 0.15 * sizes.mean()
    share = t.groupby("fold").apply(lambda g: (g.label == "1").mean())
    assert share.max() - share.min() < 0.1


def test_split_is_fold_zero():
    res = _split_table()
    bnp.assign_folds(res, 5, seed=2)
    assert set(res.loc[res["fold"] == 0, "split"]) == {"test"}
    assert set(res.loc[res["fold"] != 0, "split"]) == {"train"}


def test_assign_folds_is_fixed_by_the_seed():
    a, b, c = _split_table(), _split_table(), _split_table()
    bnp.assign_folds(a, 5, seed=7)
    bnp.assign_folds(b, 5, seed=7)
    bnp.assign_folds(c, 5, seed=8)
    assert a["fold"].tolist() == b["fold"].tolist()
    assert a["fold"].tolist() != c["fold"].tolist()
