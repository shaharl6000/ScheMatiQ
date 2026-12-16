"""Clustering is the test behind "the two classes overlap", so the test of the test is that it CAN find
a split when one is there - otherwise a null result proves nothing about the data, only about the code."""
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


pca = _load("pca_nes_features")
clu = _load("cluster_nes_features")
from sklearn.metrics import adjusted_rand_score  # noqa: E402


def two_clouds(n=200, gap=8.0, seed=0):
    """Two genuinely separate clouds, labelled by which one a row came from."""
    rng = np.random.default_rng(seed)
    y = np.array([0] * n + [1] * n)
    X = rng.normal(size=(2 * n, 6))
    X[y == 1, 0] += gap
    return pd.DataFrame(X, columns=[f"f{i}" for i in range(6)]), y


def test_kmeans_recovers_a_split_that_is_really_there():
    """If k-means could not find two clouds that are eight standard deviations apart, a near-zero ARI on
    the real table would say nothing."""
    X, y = two_clouds()
    Z, _ = pca.matrix(X)
    lab = pca.kmeans_labels(Z, 2)
    assert adjusted_rand_score(y, lab) > 0.95


def test_kmeans_finds_nothing_in_one_cloud():
    """One cloud cut in two by k-means must not line up with a label sprinkled over it at random - this
    is the shape of the result on the real table, and it has to come out at zero here."""
    rng = np.random.default_rng(1)
    X = pd.DataFrame(rng.normal(size=(400, 6)), columns=[f"f{i}" for i in range(6)])
    y = rng.integers(0, 2, 400)
    Z, _ = pca.matrix(X)
    assert abs(adjusted_rand_score(y, pca.kmeans_labels(Z, 2))) < 0.1


def test_kmeans_is_deterministic_and_gives_k_groups():
    X, _ = two_clouds()
    Z, _ = pca.matrix(X)
    a, b = pca.kmeans_labels(Z, 3), pca.kmeans_labels(Z, 3)
    assert (a == b).all()
    assert set(a) == {0, 1, 2}


def test_matrix_drops_columns_that_carry_nothing_and_standardizes():
    X, _ = two_clouds(n=50)
    X["empty"] = np.nan
    X["same"] = 7.0
    Z, names = pca.matrix(X)
    assert "empty" not in names and "same" not in names
    assert Z.shape[1] == len(names) == 6
    assert np.allclose(Z.mean(axis=0), 0, atol=1e-9)
    assert np.allclose(Z.std(axis=0), 1, atol=1e-9)


def test_project_reports_the_clusters_and_their_agreement_with_the_label():
    X, y = two_clouds()
    r = pca.project(X, y, n_clusters=2)
    assert len(r["km"]) == len(y)
    assert r["km_ari"] > 0.95                      # separable data: the clusters ARE the label
    assert max(r["km_rate"]) > 0.95 and min(r["km_rate"]) < 0.05


def test_project_cluster_agreement_is_zero_when_the_classes_overlap():
    rng = np.random.default_rng(2)
    X = pd.DataFrame(rng.normal(size=(400, 6)), columns=[f"f{i}" for i in range(6)])
    y = rng.integers(0, 2, 400)
    r = pca.project(X, y, n_clusters=2)
    assert abs(r["km_ari"]) < 0.1
    # and then each cluster holds the base rate, which is the concrete form of the same statement
    assert all(abs(v - y.mean()) < 0.12 for v in r["km_rate"])


def test_groupings_offer_the_things_a_cluster_could_turn_out_to_be():
    t = pd.DataFrame({
        "Organism": ["Homo sapiens"] * 3 + ["Mus musculus"] * 3,
        "Source Document": ["a"] * 2 + ["b"] * 4,
        "nes_peptide": ["LQLPPLERL", "LQLPPLERLTLAS", "LQ" * 10, "LLL", "LLLLLLLLLLLLLL", "LL"],
        "split_group": list("ABCDEF"),
    })
    g = clu.groupings(t)
    assert set(g) == {"the label", "organism", "peptide length (3 bins)", "source document",
                      "split group (protein family)"}
    assert g["the label"] is None          # the caller fills it, so it cannot be stale
    assert len(set(g["organism"])) == 2
    assert all(len(v) == len(t) for k, v in g.items() if v is not None)


def test_report_block_runs_and_names_a_k(capsys):
    X, y = two_clouds(n=60)
    t = pd.DataFrame({"Organism": ["Homo sapiens (Human)"] * 120,
                      "Source Document": ["doc"] * 120,
                      "nes_peptide": ["LQLPPLERLTL"] * 120,
                      "split_group": [f"G{i // 4}" for i in range(120)]})
    lab, k = clu.report_block("test block", pca.matrix(X)[0], y, t, kmax=4, n_pca=0)
    assert len(lab) == len(y) and 2 <= k <= 4
    out = capsys.readouterr().out
    assert "silhouette" in out and "adjusted Rand" in out
    # on separable data the honest answer is a high ARI; the reader must be able to see it
    assert "the label" in out


@pytest.mark.parametrize("k", [2, 3])
def test_cluster_csv_is_written_with_one_column_per_block(tmp_path, monkeypatch, k):
    rng = np.random.default_rng(3)
    n = 40
    t = pd.DataFrame({
        "Full Name": [f"p{i}" for i in range(n)], "Organism": ["Homo sapiens (Human)"] * n,
        "Source Document": ["doc"] * n, "uniprot_accession": [f"P{i:05d}" for i in range(n)],
        "protein_sequence": ["".join(rng.choice(list("ACDEFGHIKLMNPQRSTVWY"), 200)) for _ in range(n)],
        "nes_peptide": ["LQLPPLERLTL" if i % 2 else "SDSQNGKEDAS" for i in range(n)],
        "nes_start": [100] * n, "dist_to_n_terminus": [100] * n, "dist_to_c_terminus": [100] * n,
        "label": [str(i % 2) for i in range(n)], "use_for_training": ["True"] * n,
        "split_group": [f"G{i}" for i in range(n)], "fold": [str(i % 5) for i in range(n)],
        "split": ["train"] * n,
    }).astype(str)
    src, out = tmp_path / "t.csv", tmp_path / "c.csv"
    t.to_csv(src, index=False)
    monkeypatch.setattr(sys, "argv", ["cluster_nes_features.py", str(src), "--kmax", str(k),
                                      "--pca", "0", "--out", str(out)])
    clu.main()
    got = pd.read_csv(out)
    assert len(got) == n
    assert [c for c in got.columns if c.startswith("cluster_")]
