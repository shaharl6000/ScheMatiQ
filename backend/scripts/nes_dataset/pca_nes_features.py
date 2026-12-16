"""Project the labelled rows of a predictor table onto their first three principal components, so the
positives and the negatives can be looked at - in a 3-D cloud you can turn with the mouse.

This is a PICTURE, not a measurement. The PCA is unsupervised - it never sees a label - but it is fitted
on every labelled row, test rows included, so nothing here is a held-out estimate and no number printed
here may be quoted as model performance. Its only job is to show how much the two classes overlap under
the features the model is actually given.

Three feature sets, the same three the trainer compares:

    sequence + position    the hand-made features of train_nes_tree.build_features
    + AAindex              those plus the aai_* columns
    + ESM-2 (in protein)   those plus the ESM-2 vector of the NES read inside its protein

Each is median-imputed, standardized (so a feature with a big unit does not own PC1 on units alone), and
reduced to three components. For each set the script prints:

    the share of variance PC1, PC2 and PC3 carry
    the one-axis ROC AUC of each (0.5 = the axis says nothing about the label)
    the best single ORIGINAL feature by the same measure - the bar the projection has to beat before
      "the classes separate on the plot" means anything
    the loadings: which features pull each component

Outputs a self-contained HTML page (open it in a browser - no server, no internet): drag to turn the
cloud, a hover tooltip per point, preset views onto each pair of components, a density strip along PC1,
a table view, and a CSV of the coordinates.

Usage:
    python backend/scripts/nes_dataset/pca_nes_features.py <predictor table CSV> \
        [--aaindex <table>_aaindex.csv] [--esm <table>_esm_<model>.npz] \
        [--out <page.html>] [--csv <coords.csv>] [--label-col label]
"""
from __future__ import annotations

import argparse
import json
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from sklearn.impute import SimpleImputer
from sklearn.metrics import adjusted_rand_score, roc_auc_score
from sklearn.preprocessing import StandardScaler

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent))
from train_nes_tree import build_features  # noqa: E402

NAN = float("nan")


def matrix(block: pd.DataFrame) -> tuple[np.ndarray, list[str]]:
    """The block as a dense standardized matrix, with the columns that carry nothing dropped.

    A column that is empty on every row, or the same on every row, says nothing: drop it rather than let
    the imputer turn it into a constant that still costs a dimension. Standardizing matters here - without
    it a feature measured in hundreds would own the first component, and k-means would cluster on units.
    (nanstd of an all-NaN column is a NaN and a warning, hence the guard.)"""
    X = block.values.astype(float)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        sd = np.nan_to_num(np.nanstd(X, axis=0), nan=0.0)
    keep = np.isfinite(X).any(axis=0) & (sd > 0)
    X = X[:, keep]
    names = [c for c, k in zip(block.columns, keep) if k]
    return StandardScaler().fit_transform(SimpleImputer(strategy="median").fit_transform(X)), names


def kmeans_labels(Z: np.ndarray, k: int = 2, n_pca: int = 20, seed: int = 0) -> np.ndarray:
    """k-means on the block, never shown a label.

    Run on at most n_pca principal components: in hundreds of dimensions every pair of rows is nearly
    equidistant, and k-means there measures little. cluster_nes_features.py is the full version of this
    - silhouette, the other k, Ward, and what the clusters line up with; here it exists only so the page
    can paint the clusters next to the labels."""
    C = PCA(n_components=min(n_pca, Z.shape[0], Z.shape[1]),
            random_state=seed).fit_transform(Z) if n_pca and Z.shape[1] > n_pca else Z
    return KMeans(n_clusters=k, n_init=20, random_state=seed).fit_predict(C)


def one_axis_auc(v: np.ndarray, y: np.ndarray) -> float:
    """ROC AUC of a single column, oriented so it is >= 0.5 - an axis that separates the classes
    backwards separates them just as well, and on a picture there is no 'wrong' direction."""
    ok = np.isfinite(v)
    if ok.sum() < 10 or len(set(y[ok])) < 2:
        return NAN
    a = roc_auc_score(y[ok], v[ok])
    return max(a, 1 - a)


def blocks_for(t: pd.DataFrame, df: pd.DataFrame, aaindex: Path | None,
               esm: Path | None) -> dict[str, pd.DataFrame]:
    """The same three feature sets train_nes_tree builds, in the same order, so the picture is of the
    features the model is given and not of some other matrix."""
    feat = build_features(t)
    out = {"sequence + position": feat}
    if aaindex:
        aai = pd.read_csv(aaindex, dtype=str).fillna("")
        if len(aai) != len(df):
            raise SystemExit("the aaindex table has a different number of rows than the predictor table")
        cols = [c for c in aai.columns if c.startswith("aai_")]
        a = aai.loc[t.index, cols].apply(pd.to_numeric, errors="coerce")
        out["+ AAindex"] = pd.concat([feat, a], axis=1)
    if esm:
        z = np.load(esm)
        pos = {int(r): k for k, r in enumerate(z["row"])}
        ctx = np.full((len(t), z["ctx"].shape[1]), NAN)
        for k, i in enumerate(t.index):
            j = pos.get(int(i))
            if j is not None:
                ctx[k] = z["ctx"][j]
        e = pd.DataFrame(ctx, index=t.index, columns=[f"esm_ctx_{i}" for i in range(ctx.shape[1])])
        out["+ ESM-2 (in protein)"] = pd.concat([list(out.values())[-1], e], axis=1)
    return out


def project(block: pd.DataFrame, y: np.ndarray, n_components: int = 3, n_clusters: int = 2) -> dict:
    """Three components of one feature set, plus the numbers that say whether the picture means anything.

    Also clusters the same matrix with k-means, label-blind, and scores the agreement between those
    clusters and the label with the adjusted Rand index (0 = the clusters say nothing about the label,
    1 = they are the label). That is the test behind "the two classes overlap": if they were two kinds of
    thing under these features, a method that never sees a label would still find the boundary."""
    Z, names = matrix(block)
    X = block[names].values.astype(float)
    k = min(n_components, X.shape[0], X.shape[1])
    p = PCA(n_components=k, random_state=0)
    C = p.fit_transform(Z)
    best = max(((one_axis_auc(X[:, j], y), names[j]) for j in range(X.shape[1])),
               key=lambda kv: (-1 if np.isnan(kv[0]) else kv[0]))
    km = kmeans_labels(Z, n_clusters)
    load = []
    for c in range(k):
        order = np.argsort(-np.abs(p.components_[c]))[:6]
        load.append([(names[j], float(p.components_[c][j])) for j in order])
    return {
        "pc": C,
        "var": [float(v) for v in p.explained_variance_ratio_],
        "auc": [one_axis_auc(C[:, c], y) for c in range(k)],
        "n_features": int(X.shape[1]),
        "best_feature": (best[1], best[0]),
        "loadings": load,
        "km": km,
        "km_ari": float(adjusted_rand_score(y, km)),
        "km_rate": [float(y[km == c].mean()) if (km == c).any() else float("nan")
                    for c in range(n_clusters)],
    }


TOOLTIP_COLS = [
    ("Full Name", "protein"),
    ("Organism", "organism"),
    ("uniprot_accession", "accession"),
    ("nes_peptide", "peptide"),
    ("nes_start", "start"),
    ("fold", "fold"),
    ("split_group", "group"),
    ("Source Document", "source"),
]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--aaindex", type=Path)
    ap.add_argument("--esm", type=Path)
    ap.add_argument("--clusters", type=int, default=2,
                    help="k for the label-blind k-means the page can paint instead of the label")
    ap.add_argument("--out", type=Path, help="HTML page to write (default: <table>_pca.html)")
    ap.add_argument("--csv", type=Path, help="coordinates CSV (default: <table>_pca.csv)")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    df.columns = [c.lstrip("﻿") for c in df.columns]
    for col in ("label", "use_for_training", "split", "fold"):
        if col not in df.columns:
            raise SystemExit(f"The table has no {col} column; rebuild it with build_nes_predictor_table.py")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).values
    split = t["split"].values

    print(f"{len(t)} labelled rows: {int(y.sum())} positive, {int((1 - y).sum())} negative "
          f"({(split == 'train').sum()} train, {(split == 'test').sum()} test)")
    print("The PCA is fitted on all of them. It never sees a label, but it does see the test rows, so\n"
          "nothing below is a held-out estimate - it is a description of this table.\n")

    blocks = blocks_for(t, df, args.aaindex, args.esm)
    panels, coords = [], {}
    for name, block in blocks.items():
        r = project(block, y, n_clusters=args.clusters)
        nc = r["pc"].shape[1]
        print(f"{name}  ({r['n_features']} features)")
        print("  variance carried   "
              + "   ".join(f"PC{c + 1} {r['var'][c] * 100:5.1f}%" for c in range(nc))
              + f"   (together {sum(r['var']) * 100:.1f}%)")
        print("  one-axis AUC       "
              + "   ".join(f"PC{c + 1} {r['auc'][c]:.3f}" for c in range(nc)))
        print(f"  best single feature {r['best_feature'][0]} at AUC {r['best_feature'][1]:.3f} "
              f"- the bar the plot has to beat")
        rates = ", ".join(f"{v:.0%}" for v in r["km_rate"])
        print(f"  k-means k={args.clusters}, label-blind: adjusted Rand vs the label "
              f"{r['km_ari']:+.3f}; positives per cluster {rates} (whole table {y.mean():.0%})")
        for c in range(nc):
            top = ", ".join(f"{n} {v:+.2f}" for n, v in r["loadings"][c][:4])
            print(f"  PC{c + 1} pulled by      {top}")
        print()
        for c in range(nc):
            coords[f"{name} PC{c + 1}"] = r["pc"][:, c]
        panels.append({
            "name": name,
            "p": [[round(float(v), 4) for v in r["pc"][:, c]] for c in range(nc)],
            "var": [round(v * 100, 1) for v in r["var"]],
            "auc": [round(v, 3) for v in r["auc"]],
            "nf": r["n_features"],
            "best": [r["best_feature"][0], round(r["best_feature"][1], 3)],
            "load": [[[n, round(v, 3)] for n, v in r["loadings"][c]] for c in range(nc)],
            "km": [int(v) for v in r["km"]],
            "kmAri": round(r["km_ari"], 3),
            "kmRate": [round(v, 3) for v in r["km_rate"]],
        })

    meta = []
    for _, row in t.iterrows():
        meta.append({key: str(row.get(col, ""))[:90] for col, key in TOOLTIP_COLS})

    out_csv = args.csv or args.table.with_name(args.table.stem + "_pca.csv")
    keep = ["uniprot_accession", "nes_peptide", "nes_start", "label", "split", "fold", "split_group"]
    cc = t[[c for c in keep if c in t.columns]].copy()
    for k, v in coords.items():
        cc[k.replace(" ", "_").replace("+_", "")] = np.round(v, 5)
    cc.to_csv(out_csv, index=False, encoding="utf-8")

    out_html = args.out or args.table.with_name(args.table.stem + "_pca.html")
    payload = {"panels": panels, "label": [int(v) for v in y], "split": list(split), "meta": meta,
               "table": args.table.name, "n": len(t), "k": args.clusters}
    tpl = (Path(__file__).resolve().parent / "pca_nes_features.html").read_text(encoding="utf-8")
    out_html.write_text(tpl.replace("/*__DATA__*/null", json.dumps(payload)), encoding="utf-8")
    print(f"wrote {out_html}")
    print(f"wrote {out_csv}")


if __name__ == "__main__":
    main()
