"""Cluster the labelled rows WITHOUT their labels, then ask what the clusters turned out to be.

This is the test behind the claim that the two classes overlap. The argument runs backwards from the
usual one: if a working NES and a tested segment that failed really are two kinds of thing under our
features, then a method that never sees a label should still find that boundary, because it is the
dominant structure in the data. If k-means splits the table somewhere else entirely - by length, by
organism, by how hydrophobic the peptide is - then the label is not what the features are about.

What it reports, per feature set:

  silhouette per k          is there any cluster structure at all? ~0 means one blob, not k groups
  inertia                   the elbow, for the same question from the other side
  ARI / AMI against the label, at every k. 0 = the clusters say nothing about the label, 1 = they are
                            the label. Both are chance-corrected, so unequal class sizes do not inflate
                            them, and a shuffled-label run is printed as the floor.
  positive rate per cluster at the best k - the concrete form of the same number
  ARI against other groupings  organism, peptide length, source document, split group (protein family).
                            This is the part that matters: a cluster structure that is real but is about
                            length or organism is a warning about the features, not a result.

The matrix is the same one the model is given (train_nes_tree.build_features, plus AAindex and ESM-2 when
passed), median-imputed and standardized. For the wide blocks it is also run on a PCA to --pca dims,
because Euclidean distance in 423 dimensions is nearly uniform and k-means there measures little.

Nothing here is a model and nothing here is a held-out estimate: it is fitted on every labelled row.

Usage:
    python backend/scripts/nes_dataset/cluster_nes_features.py <predictor table CSV> \
        [--aaindex <table>_aaindex.csv] [--esm <table>_esm_<model>.npz] [--kmax 8] [--pca 20] \
        [--out <clusters CSV>]
"""
from __future__ import annotations

import argparse
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.cluster import AgglomerativeClustering, KMeans
from sklearn.decomposition import PCA
from sklearn.metrics import (adjusted_mutual_info_score, adjusted_rand_score, roc_auc_score,
                             silhouette_score)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pca_nes_features import blocks_for, matrix  # noqa: E402

SEED = 0


def groupings(t: pd.DataFrame) -> dict[str, np.ndarray]:
    """Other things a cluster could turn out to be, as integer labels."""
    def codes(s):
        return pd.Categorical(s.astype(str)).codes

    length = pd.to_numeric(t["nes_peptide"].astype(str).str.len(), errors="coerce").fillna(0)
    return {
        "the label": None,  # filled by the caller
        "organism": codes(t.get("Organism", pd.Series([""] * len(t), index=t.index))),
        "peptide length (3 bins)": pd.cut(length, [0, 11, 14, 1000], labels=False).fillna(0).values,
        "source document": codes(t.get("Source Document", pd.Series([""] * len(t), index=t.index))),
        "split group (protein family)": codes(t["split_group"]),
    }


def report_block(name: str, X: np.ndarray, y: np.ndarray, t: pd.DataFrame, kmax: int,
                 n_pca: int) -> tuple[np.ndarray, int]:
    print(f"\n{'=' * 78}\n{name}   {X.shape[0]} rows x {X.shape[1]} features")
    if n_pca and X.shape[1] > n_pca:
        Xc = PCA(n_components=n_pca, random_state=SEED).fit_transform(X)
        print(f"  clustered on {n_pca} principal components "
              f"({PCA(n_components=n_pca, random_state=SEED).fit(X).explained_variance_ratio_.sum() * 100:.0f}% "
              f"of the variance): in {X.shape[1]} dimensions every pair of rows is nearly equidistant, "
              f"so k-means there measures little")
    else:
        Xc = X

    rng = np.random.default_rng(SEED)
    yshuf = rng.permutation(y)
    print(f"\n{'k':>3}  {'silhouette':>10}  {'inertia':>10}  {'ARI(label)':>10}  {'AMI(label)':>10}  "
          f"{'ARI(shuffled)':>13}  cluster sizes")
    best = (None, -2)
    rows = []
    for k in range(2, kmax + 1):
        km = KMeans(n_clusters=k, n_init=20, random_state=SEED).fit(Xc)
        lab = km.labels_
        sil = silhouette_score(Xc, lab) if len(set(lab)) > 1 else float("nan")
        ari = adjusted_rand_score(y, lab)
        ami = adjusted_mutual_info_score(y, lab)
        ari0 = adjusted_rand_score(yshuf, lab)
        sizes = " ".join(str(int(v)) for v in np.bincount(lab, minlength=k))
        print(f"{k:>3}  {sil:>10.3f}  {km.inertia_:>10.0f}  {ari:>10.3f}  {ami:>10.3f}  "
              f"{ari0:>13.3f}  {sizes}")
        rows.append((k, lab, sil, ari))
        if sil > best[1]:
            best = (k, sil)
    kbest = best[0]
    lab = dict((k, l) for k, l, _, _ in rows)[kbest]

    print(f"\n  best silhouette at k = {kbest} ({best[1]:.3f}). A silhouette near 0 means the rows are "
          f"one cloud\n  that k-means cut into k pieces, not k groups that were there.")
    print(f"\n  what each cluster at k={kbest} is made of:")
    print(f"    {'cluster':>8}  {'n':>5}  {'positives':>9}  {'rate':>6}  "
          f"{'mean length':>11}  commonest organism")
    for c in range(kbest):
        m = lab == c
        org = t.loc[m, "Organism"].astype(str).value_counts()
        length = t.loc[m, "nes_peptide"].astype(str).str.len().mean()
        print(f"    {c:>8}  {m.sum():>5}  {int(y[m].sum()):>9}  {y[m].mean():>6.1%}  "
              f"{length:>11.1f}  {(org.index[0][:34] if len(org) else '-')} ({org.iloc[0] if len(org) else 0})")
    print(f"    {'whole table':>8}  {len(y):>5}  {int(y.sum()):>9}  {y.mean():>6.1%}")

    # a cluster can be real and still be about something other than the label
    g = groupings(t)
    g["the label"] = y
    print(f"\n  what the k={kbest} clustering actually lines up with (adjusted Rand, 0 = nothing):")
    for gname, gv in g.items():
        print(f"    {gname:<30} {adjusted_rand_score(gv, lab):>7.3f}")

    # the same question asked of a different algorithm, in case k-means' round clusters are the problem
    ward = AgglomerativeClustering(n_clusters=kbest).fit(Xc).labels_
    print(f"\n  Ward hierarchical clustering at the same k: ARI(label) {adjusted_rand_score(y, ward):>6.3f}"
          f"   (k-means {adjusted_rand_score(y, lab):.3f})")

    # and the ceiling: how well could ANY single direction do, label in hand
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        aucs = [max(a, 1 - a) for a in
                (roc_auc_score(y, X[:, j]) for j in range(X.shape[1]))]
    print(f"  for scale: the best single feature, chosen WITH the label, reaches AUC {max(aucs):.3f}")
    return lab, kbest


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--aaindex", type=Path)
    ap.add_argument("--esm", type=Path)
    ap.add_argument("--kmax", type=int, default=8)
    ap.add_argument("--pca", type=int, default=20,
                    help="cluster wide blocks on this many principal components (0 = raw)")
    ap.add_argument("--out", type=Path, help="CSV of the cluster each row landed in")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    df.columns = [c.lstrip("﻿") for c in df.columns]
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).values
    print(f"{len(t)} labelled rows: {int(y.sum())} positive, {int((1 - y).sum())} negative")
    print("Nothing below sees a label while it clusters. Every number is fitted on every row - this is "
          "a\ndescription of the table, not a held-out estimate.")

    out = t[[c for c in ("uniprot_accession", "nes_peptide", "label", "split", "split_group")
             if c in t.columns]].copy()
    for name, block in blocks_for(t, df, args.aaindex, args.esm).items():
        lab, k = report_block(name, matrix(block)[0], y, t, args.kmax, args.pca)
        out[f"cluster_{name.replace(' ', '_').replace('+_', '')}_k{k}"] = lab

    if args.out:
        out.to_csv(args.out, index=False, encoding="utf-8")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
