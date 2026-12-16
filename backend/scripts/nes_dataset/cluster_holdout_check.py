"""Test a cluster found in the table the only way that counts: build it without the rows it is tested on.

cluster_nes_features.py found one k-means cluster in the ESM block that is enriched for negatives. That
number cannot be believed as it stands, for two reasons that compound: the clustering was fitted on the
same rows the enrichment was measured on, and the cluster was picked for being the most extreme of the
four. This script removes both.

  the clustering is fitted on the training folds only, and the held-out rows are assigned to the nearest
    centroid - scaler, PCA and k-means all fitted without them;
  WHICH cluster counts as "the negative one" is chosen from the training folds' labels only, then that
    choice is applied, unchanged, to the held-out rows;
  the null is a permutation: the clusterings stay exactly as they are (they never saw a label anyway)
    and only the labels are shuffled, so the null carries the same "pick the most extreme of k" selection
    that the real statistic does. The p-value is the share of shuffles that reach the real enrichment.

Two evaluations, in order of how much they are worth:

  pooled out-of-fold over the TRAIN rows   every train row is assigned by a clustering fitted on the
                                           other folds. 517 rows, the one with power.
  the held-out TEST rows                   one clustering fitted on all of train. 117 rows, a second
                                           look at rows whose whole split_group was never trained on.

Then, if anything survives, it describes what is in that set: length, hydrophobicity, charge, position,
AlphaFold accessibility, organism, and the peptides themselves.

Usage:
    python backend/scripts/nes_dataset/cluster_holdout_check.py <predictor table CSV> \
        --esm <table>_esm_<model>.npz [--aaindex ...] [--block esm] [-k 4] [--pca 20] \
        [--accessibility <accessibility CSV>] [--perms 2000] [--out <CSV>]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.stats import fisher_exact, mannwhitneyu
from sklearn.cluster import KMeans
from sklearn.decomposition import PCA
from sklearn.impute import SimpleImputer
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
from pca_nes_features import blocks_for  # noqa: E402
from train_nes_tree import build_features  # noqa: E402

SEED = 0


def assign(Xtr: np.ndarray, Xte: np.ndarray, k: int, n_pca: int, seed: int = SEED):
    """Cluster the training rows and put the held-out rows in the nearest cluster.

    Every step that looks at the data - the median for the imputer, the mean and scale, the principal
    components, the centroids - is fitted on Xtr alone. The held-out rows are only ever transformed."""
    imp = SimpleImputer(strategy="median").fit(Xtr)
    sc = StandardScaler().fit(imp.transform(Xtr))
    A = sc.transform(imp.transform(Xtr))
    B = sc.transform(imp.transform(Xte))
    if n_pca and A.shape[1] > n_pca:
        p = PCA(n_components=min(n_pca, A.shape[0], A.shape[1]), random_state=seed).fit(A)
        A, B = p.transform(A), p.transform(B)
    km = KMeans(n_clusters=k, n_init=20, random_state=seed).fit(A)
    return km.labels_, km.predict(B)


def enrichment(y_in: np.ndarray, y_out: np.ndarray) -> tuple[float, float]:
    """Positive rate inside the marked set, and the Fisher p against the rest."""
    tab = [[int(y_in.sum()), int((1 - y_in).sum())], [int(y_out.sum()), int((1 - y_out).sum())]]
    return (float(y_in.mean()) if len(y_in) else float("nan")), float(fisher_exact(tab)[1])


def pick(y_tr: np.ndarray, lab_tr: np.ndarray, k: int) -> int:
    """The cluster with the fewest positives among the training rows - the selection, made on train."""
    rates = [y_tr[lab_tr == c].mean() if (lab_tr == c).any() else 2.0 for c in range(k)]
    return int(np.argmin(rates))


def out_of_fold(X: np.ndarray, y: np.ndarray, folds: np.ndarray, k: int, n_pca: int):
    """Per fold: cluster the other folds, assign this one, mark the rows in the chosen cluster.

    Returns the mark per row and, per fold, the cluster labels - the labels are kept so the permutation
    null can redo the SELECTION without redoing the clustering, which never saw a label to begin with."""
    mark = np.zeros(len(y), bool)
    keep = []
    for f in sorted(set(folds)):
        te = folds == f
        lab_tr, lab_te = assign(X[~te], X[te], k, n_pca)
        keep.append((te, lab_tr, lab_te))
        mark[te] = lab_te == pick(y[~te], lab_tr, k)
    return mark, keep


def permute(y: np.ndarray, keep, k: int, n: int, rng) -> np.ndarray:
    """The same statistic under shuffled labels, with the clusterings held fixed.

    This is the null that matters: it keeps "choose the most extreme of k clusters" inside the null, so
    the p-value answers 'how often does that selection alone produce this much enrichment?'"""
    out = np.empty(n)
    for i in range(n):
        ys = rng.permutation(y)
        m = np.zeros(len(y), bool)
        for te, lab_tr, lab_te in keep:
            m[te] = lab_te == pick(ys[~te], lab_tr, k)
        out[i] = ys[m].mean() if m.any() else np.nan
    return out


def describe(t: pd.DataFrame, mark: np.ndarray, y: np.ndarray, acc: pd.DataFrame | None) -> None:
    """What is in the marked set, next to what is in the rest. Mann-Whitney per column, because none of
    these are normal and the set is small."""
    feat = build_features(t)
    cols = ["nes_length", "hyd_frac", "hyd_count", "kd_mean", "kd_max_window", "net_charge", "n_pos",
            "n_neg", "n_pro", "hyd_spacing_3", "hyd_spacing_4", "hyd_longest_run", "hyd_gap_mean",
            "dist_n_rel", "protein_length", "nes_kd_mean_minus_prot"]
    if acc is not None:
        for c in ("plddt_mean", "rsa_mean", "phi_rsa_mean", "helix_frac", "contacts_mean",
                  "phi_contacts_mean"):
            if c in acc.columns:
                feat[c] = pd.to_numeric(acc[c], errors="coerce").values
                cols.append(c)
    print(f"\n  {'feature':<24} {'in the set':>11} {'the rest':>10} {'Mann-Whitney p':>15}")
    rows = []
    for c in cols:
        if c not in feat.columns:
            continue
        a = feat.loc[mark, c].astype(float).dropna()
        b = feat.loc[~mark, c].astype(float).dropna()
        if len(a) < 5 or len(b) < 5:
            continue
        p = float(mannwhitneyu(a, b, alternative="two-sided").pvalue)
        rows.append((p, c, a.mean(), b.mean()))
    for p, c, am, bm in sorted(rows):
        star = "  <- survives Bonferroni" if p < 0.05 / max(1, len(rows)) else ""
        print(f"  {c:<24} {am:>11.3f} {bm:>10.3f} {p:>15.2g}{star}")
    print(f"  ({len(rows)} columns tested, so the Bonferroni line is p < {0.05 / max(1, len(rows)):.4f})")

    sub = t[mark]
    print(f"\n  {mark.sum()} rows, {sub['uniprot_accession'].nunique()} proteins, "
          f"{sub['split_group'].nunique()} split groups, {sub['Source Document'].nunique()} papers "
          f"- so not one family and not one paper")
    print(f"  positives {int(y[mark].sum())}/{mark.sum()} = {y[mark].mean():.1%}")
    print("\n  commonest organisms: "
          + ", ".join(f"{k.split('(')[0].strip()[:24]} {v}"
                      for k, v in sub["Organism"].value_counts().head(4).items()))
    print("\n  the negatives in the set:")
    for _, r in sub[y[mark] == 0].head(14).iterrows():
        print(f"    {str(r['Full Name'])[:34]:<34} {r['nes_peptide']:<24} {r['Organism'].split('(')[0][:18]}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--aaindex", type=Path)
    ap.add_argument("--esm", type=Path)
    ap.add_argument("--block", default="esm", choices=("base", "aaindex", "esm"))
    ap.add_argument("-k", type=int, default=4)
    ap.add_argument("--pca", type=int, default=20)
    ap.add_argument("--accessibility", type=Path)
    ap.add_argument("--perms", type=int, default=2000)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    df.columns = [c.lstrip("﻿") for c in df.columns]
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).values
    held = (t["split"] == "test").to_numpy()
    folds = t["fold"].astype(int).values

    blocks = list(blocks_for(t, df, args.aaindex, args.esm).values())
    block = blocks[{"base": 0, "aaindex": 1, "esm": -1}[args.block]]
    X = block.values.astype(float)

    acc = None
    if args.accessibility:
        a = pd.read_csv(args.accessibility, dtype=str).fillna("")
        a.columns = [c.lstrip("﻿") for c in a.columns]
        if len(a) != len(df):
            raise SystemExit("the accessibility table has a different number of rows than the table")
        acc = a.loc[t.index].reset_index(drop=True)

    print(f"{len(t)} labelled rows, {y.mean():.1%} positive; block '{args.block}' "
          f"({X.shape[1]} features), k = {args.k}, clustered on {args.pca} components")
    print(f"train {(~held).sum()}  test {held.sum()}  ({len(set(folds[~held]))} folds over the train rows)")

    # ---- 1. pooled out-of-fold over the train rows -------------------------
    print(f"\n{'=' * 78}\n1. POOLED OUT-OF-FOLD over the {(~held).sum()} train rows")
    Xtr, ytr, ftr = X[~held], y[~held], folds[~held]
    mark_tr, keep = out_of_fold(Xtr, ytr, ftr, args.k, args.pca)
    rate, p = enrichment(ytr[mark_tr], ytr[~mark_tr])
    print(f"   marked {mark_tr.sum()} of {len(ytr)} rows; positives inside {rate:.1%}, "
          f"outside {ytr[~mark_tr].mean():.1%}  (base {ytr.mean():.1%})")
    print(f"   Fisher p = {p:.3g}   [this p still ignores the selection; the permutation below does not]")

    rng = np.random.default_rng(SEED)
    null = permute(ytr, keep, args.k, args.perms, rng)
    pperm = (np.sum(null <= rate) + 1) / (args.perms + 1)
    print(f"   permutation null ({args.perms} shuffles, clusterings held fixed, selection repeated):")
    print(f"     null positive rate inside the chosen cluster: mean {np.nanmean(null):.1%}, "
          f"1st percentile {np.nanpercentile(null, 1):.1%}, min {np.nanmin(null):.1%}")
    print(f"     observed {rate:.1%}  ->  p = {pperm:.4f}")

    # how stable is the chosen cluster across folds?
    print("\n   per fold:")
    for f in sorted(set(ftr)):
        te = ftr == f
        m = mark_tr & te
        print(f"     fold {f}: marked {m.sum():>3} of {te.sum():>3}   positives inside "
              f"{(ytr[m].mean() if m.any() else float('nan')):.0%}   outside {ytr[te & ~mark_tr].mean():.0%}")

    # ---- 2. the held-out test rows ----------------------------------------
    print(f"\n{'=' * 78}\n2. THE HELD-OUT TEST ROWS ({held.sum()}), clustering fitted on all of train")
    lab_tr, lab_te = assign(X[~held], X[held], args.k, args.pca)
    c = pick(y[~held], lab_tr, args.k)
    mark_te = lab_te == c
    print(f"   cluster {c} chosen on the train rows ({y[~held][lab_tr == c].mean():.1%} positive there, "
          f"{(lab_tr == c).sum()} rows)")
    if mark_te.any():
        rate2, p2 = enrichment(y[held][mark_te], y[held][~mark_te])
        print(f"   on the test rows: marked {mark_te.sum()}; positives inside {rate2:.1%}, "
              f"outside {y[held][~mark_te].mean():.1%}  (base {y[held].mean():.1%})")
        print(f"   Fisher p = {p2:.3g}")
    else:
        print("   no test row landed in that cluster")

    # ---- 3. what is in it --------------------------------------------------
    print(f"\n{'=' * 78}\n3. WHAT IS IN THE MARKED SET (the pooled out-of-fold one)")
    full = np.zeros(len(y), bool)
    full[np.where(~held)[0][mark_tr]] = True
    full[np.where(held)[0][mark_te]] = True
    describe(t.reset_index(drop=True), full, y, acc)

    if args.out:
        o = t[[c for c in ("uniprot_accession", "nes_peptide", "label", "split", "fold", "split_group")
               if c in t.columns]].copy()
        o["in_negative_cluster"] = full
        o.to_csv(args.out, index=False, encoding="utf-8")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
