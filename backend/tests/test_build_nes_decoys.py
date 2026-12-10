"""Tests for backend/scripts/nes_dataset/build_nes_decoys.py (decoy windows and the evaluation set)."""

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset" / "build_nes_decoys.py"
_spec = importlib.util.spec_from_file_location("build_nes_decoys", _SCRIPT)
bnd = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bnd)


def test_allowed_starts_skips_every_window_touching_a_blocked_residue():
    bad = np.zeros(10, bool)
    bad[4] = True
    # Windows of 3 starting at 2, 3 and 4 all cover residue 4.
    assert bnd.allowed_starts(bad, 3).tolist() == [0, 1, 5, 6, 7]


def test_allowed_starts_is_empty_when_the_window_is_longer_than_the_protein():
    assert bnd.allowed_starts(np.zeros(5, bool), 9).tolist() == []


def test_blocked_residues_widens_each_span_by_the_margin():
    bad = bnd.blocked_residues(20, [(8, 10)], margin=3)
    assert bad[5:13].all()
    assert not bad[:5].any() and not bad[13:].any()


def test_reported_spans_takes_both_the_placement_and_the_stated_coordinates():
    seq = "M" * 50
    df = pd.DataFrame([
        # placed at 10..20 by its peptide, but the paper states 31-40: both are out of bounds for decoys
        {"uniprot_accession": "P1", "protein_sequence": seq, "dist_to_n_terminus": "10",
         "dist_to_c_terminus": "30", "Nes Coordinates": "residues 31-40"},
    ])
    assert sorted(bnd.reported_spans(df)["P1"]) == [(10, 20), (30, 40)]


def test_reported_spans_ignores_coordinates_that_do_not_fit_the_sequence():
    df = pd.DataFrame([{"uniprot_accession": "P1", "protein_sequence": "M" * 20,
                        "dist_to_n_terminus": "", "dist_to_c_terminus": "",
                        "Nes Coordinates": "residues 900-910"}])
    assert bnd.reported_spans(df) == {"P1": []}


def test_sequence_columns_drops_the_paper_only_ones():
    df = pd.DataFrame(columns=["nes_peptide", "label", "Phosphorylation Sites", "Crm1 Binding Affinity"])
    assert bnd.sequence_columns(df) == ["nes_peptide", "label"]


def _table(seq_len=200):
    seq = "ACDEFGHIKLMNPQRSTVWY" * (seq_len // 20)
    return pd.DataFrame([{
        "uniprot_accession": "P1", "protein_sequence": seq, "Organism": "Homo sapiens",
        "label": "1", "use_for_training": "True", "nes_peptide": seq[40:51], "nes_length": "11",
        "dist_to_n_terminus": "40", "dist_to_c_terminus": str(len(seq) - 51),
        "nes_start": "41", "nes_end": "51", "Nes Coordinates": "41-51",
        "group_id": "P1", "cluster_id": "C1", "split_group": "S1",
    }])


class _Args:
    per_protein, margin, min_len, max_len = 25, 10, 8, 25


def test_decoys_avoid_the_reported_segment_and_match_its_length_distribution():
    t = _table()
    out = bnd.make_decoys(t, {"P1"}, {"P1": "mutation"}, _Args(), np.random.default_rng(0))
    assert len(out) > 0
    assert (out.label == "0").all() and (out.is_decoy == "True").all()
    for _, r in out.iterrows():
        s, e = r["dist_to_n_terminus"], r["nes_end"]
        assert e <= 30 or s >= 61, f"window {s}-{e} is inside the reported 41-51 plus its margin"
        assert r["nes_peptide"] == t.protein_sequence[0][s:e]
        assert 8 <= r["nes_length"] <= 25
    # the grouping is inherited, so a decoy cannot be split away from its protein's labelled rows
    assert set(out.cluster_id) == {"C1"} and set(out.split_group) == {"S1"}


def test_decoys_are_distinct_windows():
    out = bnd.make_decoys(_table(), {"P1"}, {"P1": "mutation"}, _Args(), np.random.default_rng(1))
    assert not out.duplicated(["nes_start", "nes_length"]).any()


def test_eval_windows_mark_only_the_annotated_nes():
    t = _table()
    ev = bnd.eval_windows(t, {"P1"}, step=1, width=15)
    assert len(ev) == len(t.protein_sequence[0]) - 15 + 1
    true = ev[ev.is_true_nes == "True"]
    assert len(true) > 0
    # a window counts when its centre is inside 40..51 (0-based)
    for _, r in true.iterrows():
        assert 40 <= r["nes_start"] - 1 + 7 < 51
    assert (ev.is_true_nes == "False").sum() > len(true)


def test_eval_windows_are_empty_for_a_protein_that_was_not_held_out():
    assert len(bnd.eval_windows(_table(), set(), step=1, width=15)) == 0


def _two_nes(doc1="paperA", doc2="paperB"):
    seq = "ACDEFGHIKLMNPQRSTVWY" * 10          # 200 residues
    rows = []
    for (s, e), doc in [((40, 51), doc1), ((120, 131), doc2)]:
        rows.append({"uniprot_accession": "P1", "protein_sequence": seq, "label": "1",
                     "use_for_training": "True", "Source Document": doc,
                     "dist_to_n_terminus": str(s), "dist_to_c_terminus": str(len(seq) - e)})
    return pd.DataFrame(rows)


def test_nes_regions_keeps_two_distant_ness_apart():
    r = bnd.nes_regions(_two_nes())["P1"]
    assert sorted((g[0], g[1]) for g in r) == [(40, 51), (120, 131)]


def test_nes_regions_merges_two_papers_describing_the_same_nes():
    seq = "ACDEFGHIKLMNPQRSTVWY" * 10
    df = pd.DataFrame([
        {"uniprot_accession": "P1", "protein_sequence": seq, "label": "1", "use_for_training": "True",
         "Source Document": d, "dist_to_n_terminus": str(s), "dist_to_c_terminus": str(len(seq) - e)}
        for (s, e), d in [((40, 51), "paperA"), ((42, 53), "paperB")]
    ])
    r = bnd.nes_regions(df)["P1"]
    assert len(r) == 1 and (r[0][0], r[0][1]) == (40, 53)
    assert r[0][2] == {"paperA", "paperB"}


def test_audit_counts_a_second_nes_only_when_a_second_paper_found_it():
    two_papers = bnd.audit_contamination(_two_nes(), n_starts=1000, length=12)
    assert two_papers["hidden_regions"] == 1
    assert two_papers["multi_nes_needing_two_papers"] == 1
    assert two_papers["rate"] == (11 + 12 - 1) / 1000
    # the same two NESs from one paper teach nothing about a corpus one paper short
    one_paper = bnd.audit_contamination(_two_nes("paperA", "paperA"), n_starts=1000, length=12)
    assert one_paper["multi_nes"] == 1
    assert one_paper["hidden_regions"] == 0 and one_paper["rate"] == 0.0


def _feat_rows(peps, seq_len=100, start=10):
    seq = ("ACDEFGHIKLMNPQRSTVWY" * 20)[:seq_len]
    return pd.DataFrame([{"nes_peptide": p, "protein_sequence": seq,
                          "dist_to_n_terminus": str(start),
                          "dist_to_c_terminus": str(seq_len - start - len(p))} for p in peps])


def test_sequence_features_read_the_phi_spacing():
    f = bnd.sequence_features(_feat_rows(["LAALAALAL"]))   # Phi at 0,3,6,8 -> spacers 2,2,1
    assert f.n_phi.iloc[0] == 4
    assert f.phi_pattern.iloc[0] == "2.2.1"
    assert f.phi_first_offset.iloc[0] == 0 and f.phi_last_offset.iloc[0] == 0
    assert f.phi_span.iloc[0] == 9
    assert f.phi_spacer_min.iloc[0] == 1 and f.phi_spacer_max.iloc[0] == 2
    assert f.has_phi.iloc[0] == 1 and f.has_phi_spacer.iloc[0] == 1


def test_sequence_features_fill_a_window_with_no_phi_instead_of_leaving_it_empty():
    # A background window often has no Phi at all. Were that carried as an empty cell, "this cell is
    # empty" would name the label, because a real NES always has Phi.
    f = bnd.sequence_features(_feat_rows(["GGSSTTPPQN", "LGGSSTTPPQ"]))
    none, one = f.iloc[0], f.iloc[1]
    assert none.has_phi == 0 and none.has_phi_spacer == 0
    assert one.has_phi == 1 and one.has_phi_spacer == 0          # one Phi, so still no spacer
    for col in ("phi_first_offset", "phi_last_offset", "phi_span",
                "phi_spacer_min", "phi_spacer_max", "phi_spacer_mean"):
        assert not pd.isna(none[col]) and not pd.isna(one[col]), col
    assert none.phi_pattern == "none" and one.phi_pattern == "none"
    assert f[["phi_spacer_min", "phi_span"]].notna().all().all()


def test_sequence_features_place_the_window_in_the_protein():
    f = bnd.sequence_features(_feat_rows(["LAALAALAL"], seq_len=100, start=10))
    assert f.protein_length.iloc[0] == 100
    assert f.dist_to_nearest_terminus.iloc[0] == 10
    assert f.in_terminal_50.iloc[0] == 1
    assert abs(f.rel_pos_in_protein.iloc[0] - 0.145) < 1e-6


def test_sequence_features_recognise_the_consensus():
    f = bnd.sequence_features(_feat_rows(["LALKLAGLDI", "GGSSTTPPQN"]))
    assert f.matches_loose_4phi.tolist() == [1, 0]
    assert f.matches_pki_consensus.iloc[1] == 0


def test_check_symmetry_flags_a_feature_missing_only_on_one_kind_of_row():
    df = pd.DataFrame({"is_decoy": ["False", "False", "True", "True"],
                       "clean": [1.0, 2.0, 3.0, 4.0],
                       "holey": [None, None, 3.0, 4.0]})
    assert [c for c, _, _ in bnd.check_symmetry(df)] == ["holey"]
    assert bnd.check_symmetry(df[df.is_decoy == "True"]) == []     # nothing to compare
