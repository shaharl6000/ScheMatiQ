"""Tests for the two measured-negative sources: non-functional tested segments and reporter carriers."""
import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"


def load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


nf = load("build_nes_nonfunctional_rows")
rep = load("build_reporter_decoys")

PROT = "MGSSHHHHHHWAYKVLEKRLPPIGLLQQQAAWDLSTVKAFFEALMRMLDWLGYRTVVVPKEND"


def table(rows):
    cols = ["label", "uniprot_accession", "protein_sequence", "nes_peptide", "Full Name",
            "group_id", "cluster_id", "split_group", "fold", "split", "Organism", "nes_length"]
    df = pd.DataFrame(rows)
    for c in cols:
        if c not in df.columns:
            df[c] = ""
    return df


def export(segments, boundaries=""):
    return pd.DataFrame({"Non Functional Tested Segment": segments,
                         "Source Of Nes Boundaries": [boundaries] * len(segments),
                         "Source Document": ["p.pdf"] * len(segments),
                         "Nes Peptide Sequence": [""] * len(segments)})


# ---- Non Functional Tested Segment ----

def test_a_peptide_shaped_string_is_taken_and_placed_in_the_protein():
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT,
                "nes_peptide": "WAYKVLEKRL", "split_group": "S1"}])
    out, why, bad = nf.build(t, export(["RLPPIGLL"]))
    assert len(out) == 1
    r = out.iloc[0]
    assert r["label"] == "0" and r["nes_peptide"] == "RLPPIGLL"
    assert PROT[int(r["nes_start"]):int(r["nes_end"])] == "RLPPIGLL"
    assert r["split_group"] == "S1"          # inherited, so it cannot straddle the split
    assert not bad


def test_prose_is_not_mistaken_for_a_peptide():
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT, "nes_peptide": "X"}])
    out, why, _ = nf.build(t, export(["not given in the paper"]))
    assert out.empty


def test_a_segment_already_in_the_table_is_not_added_again():
    t = table([{"label": "0", "uniprot_accession": "P1", "protein_sequence": PROT,
                "nes_peptide": "RLPPIGLL"}])
    out, why, _ = nf.build(t, export(["RLPPIGLL"]))
    assert out.empty
    assert why["already a row of the predictor table"] == 1


def test_a_segment_labelled_1_elsewhere_is_refused_as_a_contradiction():
    """The same sequence cannot be both; refuse it rather than pick a side."""
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT,
                "nes_peptide": "FEALMRMLDWLGYRT"},
               {"label": "1", "uniprot_accession": "P2", "protein_sequence": PROT,
                "nes_peptide": "WAYKVLEKRL"}])
    out, why, bad = nf.build(t, export(["", "FEALMRMLDWLGYRT"]))
    assert out.empty
    assert len(bad) == 1 and bad[0][0] == "FEALMRMLDWLGYRT"


def test_a_segment_not_in_the_protein_is_dropped():
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT, "nes_peptide": "X"}])
    out, why, _ = nf.build(t, export(["WWWWWWWWWW"]))
    assert out.empty
    assert why["segment not found in the row's protein sequence"] == 1


def test_the_prediction_tool_guard_applies_and_can_be_relaxed():
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT, "nes_peptide": "X"}])
    e = export(["RLPPIGLL"], boundaries="chosen by a prediction tool")
    assert nf.build(t, e)[0].empty
    kept = nf.build(t, e, allow_predictor_rows=True)[0]
    assert len(kept) == 1


def test_the_same_segment_of_one_protein_is_taken_once():
    t = table([{"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT, "nes_peptide": "A"},
               {"label": "1", "uniprot_accession": "P1", "protein_sequence": PROT, "nes_peptide": "B"}])
    out, _, _ = nf.build(t, export(["RLPPIGLL", "RLPPIGLL"]))
    assert len(out) == 1


# ---- reporter carriers ----

def test_windows_of_a_carrier_do_not_overlap():
    rng = __import__("numpy").random.default_rng(0)
    seq = PROT * 4
    picked = rep.windows(seq, __import__("numpy").array([10, 12, 15]), 8, rng)
    spans = sorted(picked)
    for (s1, l1), (s2, _l2) in zip(spans, spans[1:]):
        assert s1 + l1 <= s2, "two windows of one carrier overlap, so the rows are near-duplicates"


def test_window_lengths_come_only_from_the_given_distribution():
    import numpy as np
    picked = rep.windows(PROT * 4, np.array([11]), 5, np.random.default_rng(1))
    assert {L for _s, L in picked} == {11}


def test_a_window_longer_than_the_carrier_is_skipped():
    import numpy as np
    assert rep.windows("MKV", np.array([20]), 5, np.random.default_rng(0)) == []


def test_every_reporter_has_a_name_pattern_and_an_evidence_sentence():
    for acc, value in rep.REPORTERS.items():
        short, pattern, evidence = value
        assert acc[0] in "OPQA" and len(acc) >= 6
        assert short and pattern and len(evidence) > 20


def test_the_name_patterns_match_the_names_they_are_meant_to_guard():
    """A wrong accession must be caught by the pattern, not cut into windows."""
    import re
    assert re.search(rep.REPORTERS["P42212"][1], "Green fluorescent protein", re.I)
    assert not re.search(rep.REPORTERS["P42212"][1], "Serum albumin", re.I)
    assert re.search(rep.REPORTERS["P00722"][1], "Beta-galactosidase", re.I)


def test_nucleoplasmin_is_deliberately_absent():
    """Its NPc construct is the core domain; the full entry carries an NLS the control never tested."""
    assert "P05221" not in rep.REPORTERS
