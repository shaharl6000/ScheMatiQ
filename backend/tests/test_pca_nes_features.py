"""The PCA picture has to be a picture of the FEATURES, not of something else, and its numbers have to
be honest about what they are. These tests pin: the one-axis AUC is orientation-free, the projection
keeps every row, the feature sets are the trainer's own, and the page that comes out is self-contained."""
import importlib.util
import json
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("pca_nes_features", SCRIPTS / "pca_nes_features.py")
pca = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pca)


def table(n=60):
    """A tiny labelled table shaped like build_nes_predictor_table's output."""
    rng = np.random.default_rng(0)
    rows = []
    for i in range(n):
        pos = i % 2
        pep = "LQLPPLERLTL" if pos else "SDSQNGKEDAS"
        rows.append({
            "Full Name": f"protein {i}", "Organism": "Homo sapiens (Human)",
            "Source Document": "doc.pdf",
            "uniprot_accession": f"P{i:05d}", "protein_sequence": "".join(
                rng.choice(list("ACDEFGHIKLMNPQRSTVWY"), 300)),
            "nes_peptide": pep, "nes_start": 100 + i, "nes_end": 100 + i + len(pep),
            "dist_to_n_terminus": 100 + i, "dist_to_c_terminus": 200 - i,
            "label": str(pos), "use_for_training": "True",
            "split_group": f"G{i}", "fold": str(i % 5),
            "split": "test" if i % 6 == 0 else "train",
        })
    return pd.DataFrame(rows).astype(str)


def test_one_axis_auc_ignores_direction():
    """An axis that sorts the classes backwards separates them exactly as well; on a plot there is no
    right way round, so the reported number must not depend on the sign."""
    y = np.array([0] * 20 + [1] * 20)
    v = np.arange(40, dtype=float)
    assert pca.one_axis_auc(v, y) == pytest.approx(1.0)
    assert pca.one_axis_auc(-v, y) == pytest.approx(1.0)


def test_one_axis_auc_of_noise_is_near_half():
    rng = np.random.default_rng(1)
    y = np.array([0, 1] * 300)
    assert pca.one_axis_auc(rng.normal(size=600), y) == pytest.approx(0.5, abs=0.08)


def test_one_axis_auc_is_nan_when_one_class_or_too_few():
    assert np.isnan(pca.one_axis_auc(np.arange(40.0), np.zeros(40, int)))
    assert np.isnan(pca.one_axis_auc(np.arange(4.0), np.array([0, 1, 0, 1])))


def test_project_keeps_every_row_and_three_components():
    t = table()
    y = (t["label"] == "1").astype(int).values
    r = pca.project(pca.build_features(t), y)
    assert r["pc"].shape == (len(t), 3)
    assert len(r["var"]) == 3 and len(r["auc"]) == 3 and len(r["loadings"]) == 3
    # PCA orders components by the variance they carry
    assert r["var"][0] >= r["var"][1] >= r["var"][2] >= 0


def test_project_gives_back_fewer_components_than_asked_when_it_must():
    """A block with two usable columns has no third component; the page has to cope rather than crash."""
    t = table()
    f = pca.build_features(t)[["nes_length", "kd_mean", "hyd_frac"]]
    r = pca.project(f, (t["label"] == "1").astype(int).values, n_components=3)
    assert r["pc"].shape[1] <= 3
    assert len(r["var"]) == r["pc"].shape[1] == len(r["auc"]) == len(r["loadings"])


def test_project_survives_an_all_nan_and_a_constant_column():
    """Rows with no UniProt match leave whole feature columns empty, and some features are constant on a
    small table; neither may crash the projection or leak a NaN into the coordinates."""
    t = table()
    y = (t["label"] == "1").astype(int).values
    f = pca.build_features(t)
    plain = pca.project(f, y)
    f2 = f.copy()
    f2["all_nan"] = np.nan
    f2["constant"] = 1.0
    r = pca.project(f2, y)
    assert np.isfinite(r["pc"]).all()
    # a column that is empty everywhere, or the same everywhere, carries nothing and is dropped - so
    # adding the two changes neither the feature count nor the picture
    assert r["n_features"] == plain["n_features"]
    assert np.allclose(np.abs(r["pc"]), np.abs(plain["pc"]))


def test_project_reports_the_best_single_feature_as_the_bar():
    """The honest comparison for 'the classes separate on the plot' is the best single column, so it has
    to be a real column name of the block and a real AUC."""
    t = table()
    f = pca.build_features(t)
    r = pca.project(f, (t["label"] == "1").astype(int).values)
    name, auc = r["best_feature"]
    assert name in f.columns
    assert 0.5 <= auc <= 1.0


def test_blocks_are_the_trainers_own_feature_sets(tmp_path):
    t = table()
    aai = pd.DataFrame({"aai_mean_1": np.linspace(0, 1, len(t)),
                        "aai_std_1": np.linspace(1, 2, len(t))})
    p = tmp_path / "aai.csv"
    aai.to_csv(p, index=False)
    blocks = pca.blocks_for(t, t, p, None)
    assert list(blocks) == ["sequence + position", "+ AAindex"]
    base = blocks["sequence + position"]
    # the second block is the first one plus the aai_* columns, not a different matrix
    assert list(blocks["+ AAindex"].columns[:base.shape[1]]) == list(base.columns)
    assert [c for c in blocks["+ AAindex"].columns if c.startswith("aai_")] == list(aai.columns)


def test_aaindex_of_a_different_length_is_refused(tmp_path):
    t = table()
    p = tmp_path / "aai.csv"
    pd.DataFrame({"aai_mean_1": [0.0, 1.0]}).to_csv(p, index=False)
    with pytest.raises(SystemExit):
        pca.blocks_for(t, t, p, None)


def test_page_is_self_contained_and_carries_every_row(tmp_path, monkeypatch, capsys):
    """The page is opened from disk with no server and no internet: no external src/href may survive,
    and the data has to be in it rather than fetched."""
    t = table()
    src = tmp_path / "tbl.csv"
    t.to_csv(src, index=False)
    monkeypatch.setattr(sys, "argv", ["pca_nes_features.py", str(src)])
    pca.main()
    html = (tmp_path / "tbl_pca.html").read_text(encoding="utf-8")
    assert "/*__DATA__*/null" not in html
    assert not re.search(r'(src|href)\s*=\s*"(?!#)(https?:)?//', html)
    data = json.loads(re.search(r"const DATA = (.*?);\n", html, re.S).group(1))
    assert data["n"] == len(t)
    assert len(data["meta"]) == len(t)
    assert all(len(c) == len(t) for c in data["panels"][0]["p"])
    assert set(data["split"]) <= {"train", "test"}
    coords = pd.read_csv(tmp_path / "tbl_pca.csv")
    assert len(coords) == len(t)
    assert {"sequence_position_PC1", "sequence_position_PC2",
            "sequence_position_PC3"} <= set(coords.columns)
    out = capsys.readouterr().out
    assert "held-out estimate" in out  # the caveat is printed, not only written in the page


def test_only_trainable_rows_are_plotted(tmp_path, monkeypatch):
    t = table()
    t.loc[t.index[:10], "use_for_training"] = "False"
    src = tmp_path / "tbl.csv"
    t.to_csv(src, index=False)
    monkeypatch.setattr(sys, "argv", ["pca_nes_features.py", str(src)])
    pca.main()
    coords = pd.read_csv(tmp_path / "tbl_pca.csv")
    assert len(coords) == len(t) - 10


def test_a_table_without_the_split_columns_is_refused(tmp_path, monkeypatch):
    t = table().drop(columns=["fold"])
    src = tmp_path / "tbl.csv"
    t.to_csv(src, index=False)
    monkeypatch.setattr(sys, "argv", ["pca_nes_features.py", str(src)])
    with pytest.raises(SystemExit):
        pca.main()
