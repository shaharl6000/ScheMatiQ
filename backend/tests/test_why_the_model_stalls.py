"""The easy-negative contrast is the measurement section 5i rests on, so its negatives have to be clean.

A random window that landed on a real NES would be a mislabelled positive, which would deflate the easy
task's AUC and shrink the very gap the section is about - quietly, and in the direction that makes the
conclusion look weaker rather than stronger. These tests are about that, and about the window keeping
its protein's split group so the grouped folds still mean something.
"""
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pandas as pd

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("why_the_model_stalls", SCRIPTS / "why_the_model_stalls.py")
wms = importlib.util.module_from_spec(spec)
spec.loader.exec_module(wms)

NES = "LALKLAGLDI"
PROT = "M" + "AGSTQNDEKR" * 4 + NES + "PQSTAGNDEK" * 4 + "GGSSTTAAQQ"


def _table(n_proteins=3):
    rows = []
    for i in range(n_proteins):
        rows.append({"uniprot_accession": f"P0000{i}", "protein_sequence": PROT,
                     "nes_peptide": NES, "nes_length": "10", "split_group": f"g{i}",
                     "dist_to_n_terminus": str(PROT.index(NES)),
                     "dist_to_c_terminus": str(len(PROT) - PROT.index(NES) - len(NES))})
    return pd.DataFrame(rows)


def _avoid(t):
    out = {}
    for _, r in t.iterrows():
        i = r["protein_sequence"].find(r["nes_peptide"])
        if i >= 0:
            out.setdefault(r["uniprot_accession"], []).append((i, i + len(r["nes_peptide"])))
    return out


def test_no_easy_negative_overlaps_an_annotated_segment():
    """The one failure that would corrupt the contrast rather than just add noise."""
    t = _table()
    rng = np.random.default_rng(0)
    d = wms.random_windows(t, 200, np.array([10, 12, 15]), rng, _avoid(t))
    assert len(d) > 50
    lo, hi = PROT.index(NES), PROT.index(NES) + len(NES)
    for _, r in d.iterrows():
        s = int(r["dist_to_n_terminus"])
        e = s + len(r["nes_peptide"])
        assert e <= lo or s >= hi, (s, e, r["nes_peptide"])
        assert NES not in r["nes_peptide"]


def test_the_windows_take_their_lengths_from_the_positives():
    """Length is the biggest real structure in this feature table (5c), so an easy negative drawn at a
    different length would be separable on length alone and the contrast would measure that instead."""
    t = _table()
    rng = np.random.default_rng(1)
    d = wms.random_windows(t, 100, np.array([11, 13]), rng, _avoid(t))
    assert set(d["nes_peptide"].str.len()) <= {11, 13}


def test_each_window_carries_its_proteins_split_group():
    """Otherwise a window and its own protein's annotated NES could land in different folds, and the
    easy task would be scored by a model that had trained on the same protein."""
    t = _table()
    rng = np.random.default_rng(2)
    d = wms.random_windows(t, 100, np.array([12]), rng, _avoid(t))
    want = dict(zip(t["uniprot_accession"], t["split_group"]))
    for _, r in d.iterrows():
        assert r["split_group"] == want[r["uniprot_accession"]]


def test_windows_with_a_non_standard_residue_are_skipped():
    """An X or a U would read as a missing value in several features; the window is dropped instead."""
    t = _table(1)
    t.loc[0, "protein_sequence"] = "XXXX" + PROT[4:]
    rng = np.random.default_rng(3)
    d = wms.random_windows(t, 60, np.array([12]), rng, _avoid(t))
    assert all(set(p) <= set("ACDEFGHIKLMNPQRSTVWY") for p in d["nes_peptide"])


def test_it_gives_up_rather_than_looping_forever_when_nothing_fits():
    """A protein whose every window is excluded must not hang the run."""
    t = _table(1)
    short = NES
    t.loc[0, "protein_sequence"] = short
    rng = np.random.default_rng(4)
    d = wms.random_windows(t, 50, np.array([12]), rng, {"P00000": [(0, len(short))]})
    assert len(d) == 0


def test_the_false_positive_rate_is_read_at_eighty_percent_recall():
    """`oof(also_fpr=True)` reports the rate at the threshold admitting 80% of positives - the number
    5i uses to stop a balanced AUC of 0.94 being mistaken for a usable scan. A perfectly separated
    problem must give 0."""
    import train_nes_tree as tnt
    tnt.MODEL = "lr"
    rng = np.random.default_rng(5)
    y = np.r_[np.ones(60), np.zeros(60)].astype(int)
    X = np.c_[np.r_[rng.normal(8, 0.2, 60), rng.normal(-8, 0.2, 60)]]
    groups = np.arange(120)
    auc, fpr = wms.oof(X, y, groups, 1, also_fpr=True)
    assert auc[0] > 0.99 and fpr[0] == 0.0
