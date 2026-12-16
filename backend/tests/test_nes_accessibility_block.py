"""The AlphaFold block is joined to rows measured somewhere else, so the join is the whole risk: a
silent misalignment would give every row another row's structure and still train and score happily."""
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))


def _load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


tnt = _load("train_nes_tree")
srs = _load("score_reporter_specificity")


def table(n=6):
    return pd.DataFrame({
        "uniprot_accession": [f"P{i:05d}" for i in range(n)],
        "nes_peptide": ["LQLPPLERLTL"] * n,
        "nes_start": [str(100 + i) for i in range(n)],
        "dist_to_n_terminus": [str(100 + i) for i in range(n)],
        "dist_to_c_terminus": ["50"] * n,
        "protein_sequence": ["A" * 100 + "LQLPPLERLTL" + "A" * 50] * n,
        "label": ["1", "0"] * (n // 2),
        "use_for_training": ["True"] * n,
        "split": ["train"] * (n - 2) + ["test"] * 2,
        "split_group": [f"G{i}" for i in range(n)],
        "fold": [str(i % 3) for i in range(n)],
    })


def acc_for(t, **over):
    a = t.copy()
    for c in tnt.ACCESSIBILITY_COLS:
        a[c] = np.linspace(1, 2, len(t))
    for k, v in over.items():
        a[k] = v
    return a


def test_the_whitelist_holds_only_structural_columns():
    """af_* columns say HOW a segment was located - provenance, not structure. If one reached the model
    it would be the same mistake prov_* was: 'how this row was measured' standing in for the label."""
    assert all(not c.startswith("af_") for c in tnt.ACCESSIBILITY_COLS)
    assert "plddt_mean" in tnt.ACCESSIBILITY_COLS and "phi_rsa_mean" in tnt.ACCESSIBILITY_COLS
    assert len(set(tnt.ACCESSIBILITY_COLS)) == len(tnt.ACCESSIBILITY_COLS)


def test_a_misaligned_accessibility_table_is_refused(tmp_path, monkeypatch, capsys):
    t = table()
    a = acc_for(t)
    a["nes_peptide"] = ["DIFFERENT"] * len(a)          # same length, wrong rows
    ta, aa = tmp_path / "t.csv", tmp_path / "a.csv"
    t.to_csv(ta, index=False)
    a.to_csv(aa, index=False)
    monkeypatch.setattr(sys, "argv", ["train_nes_tree.py", str(ta), "--accessibility", str(aa)])
    with pytest.raises(SystemExit) as e:
        tnt.main()
    assert "aligned" in str(e.value)


def test_an_accessibility_table_of_the_wrong_length_is_refused(tmp_path, monkeypatch):
    t = table()
    a = acc_for(t).head(3)
    ta, aa = tmp_path / "t.csv", tmp_path / "a.csv"
    t.to_csv(ta, index=False)
    a.to_csv(aa, index=False)
    monkeypatch.setattr(sys, "argv", ["train_nes_tree.py", str(ta), "--accessibility", str(aa)])
    with pytest.raises(SystemExit) as e:
        tnt.main()
    assert "number of rows" in str(e.value)


def test_accessibility_for_matches_on_keys_not_on_row_order():
    """The carrier windows are measured by a separate run, so their order need not match. Matching on
    accession + peptide + position is what makes that safe."""
    t = table(4)
    a = acc_for(t).iloc[::-1].reset_index(drop=True)    # same rows, reversed
    got = srs.accessibility_for(t, a)
    assert len(got) == len(t)
    want = acc_for(t)["plddt_mean"].to_numpy()
    assert np.allclose(got["plddt_mean"].to_numpy(), want)


def test_a_row_with_no_measurement_keeps_nan():
    t = table(4)
    a = acc_for(t).iloc[:2]                            # only the first two were measured
    got = srs.accessibility_for(t, a)
    assert got["plddt_mean"].isna().tolist() == [False, False, True, True]


def test_accessibility_for_is_none_without_a_table():
    assert srs.accessibility_for(table(), None) is None


def test_features_widen_by_exactly_the_block():
    t = table()
    bare = srs.features(t, None)
    with_acc = srs.features(t, acc_for(t))
    assert with_acc.shape[1] == bare.shape[1] + len(tnt.ACCESSIBILITY_COLS)
    assert np.allclose(with_acc[:, :bare.shape[1]], bare, equal_nan=True)


def test_the_two_accessibility_flags_must_be_given_together(tmp_path, monkeypatch):
    """Scoring the table with a block the carrier windows do not have would compare two models and call
    the difference specificity."""
    t = table()
    ta, aa = tmp_path / "t.csv", tmp_path / "a.csv"
    t.to_csv(ta, index=False)
    acc_for(t).to_csv(aa, index=False)
    monkeypatch.setattr(sys, "argv", ["score_reporter_specificity.py", str(ta),
                                      "--carriers", str(ta), "--accessibility", str(aa)])
    with pytest.raises(SystemExit) as e:
        srs.main()
    assert "go together" in str(e.value)
