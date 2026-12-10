"""Protein-level evaluation of an NES predictor on the Kirli HeLa set - a score reported on its own.

This is the second, independent measure of the predictor, and it is never pooled with the held-out test
split of the labelled table. The two answer different questions. The test split asks "among segments
somebody chose to test, can the model tell a working NES from one that failed". This asks "given a whole
protein and nothing else, does the model rank CRM1 binders above non-binders" - the question a proteome
scan actually faces, on a set whose proteins and their homologs were removed from training.

Run in two steps, so the model in between can be anything:

  1. python evaluate_protein_level.py kirli_hela_protein_eval.csv --emit-windows windows.csv
     Every window of every protein: accession, start, length, peptide. Score them with your model.
  2. python evaluate_protein_level.py kirli_hela_protein_eval.csv --scores scores.csv
     scores.csv needs the columns accession, start, length, score (any extra columns are ignored).

How a protein gets one number from its windows. Four aggregates are reported, because the obvious one is
the most confounded:

  max                 the best window. Simple, and what a scan would use - but a 1000-residue protein has
                      twice the chances of a 500-residue one, so max rises with length on its own.
  top5_mean           mean of the five best windows. Same confound, less variance.
  max_minus_median    the best window minus the median window OF THE SAME PROTEIN. Asks whether the
                      protein has a standout segment, not whether it is long or generally hydrophobic.
  max_z               (max - mean) / sd over the protein's own windows. The same idea, scaled.

In this set the binders' median length is 539 aa and the non-binders' 320 aa, so the length confound is
real and large. Every run therefore prints three baselines that need no model at all - sequence length,
window count, and amino-acid composition - and the AUC within each length quartile. A model whose max
AUC does not clearly beat the length baseline has measured protein length. The within-quartile AUCs and
the max_minus_median aggregate are the numbers to believe.

What this set cannot tell you. Cargo A contains proteins that CRM1 pulled out as part of a complex and
that have no NES of their own, so some positives are unrankable in principle and the AUC is pessimistic.
A non-binder is a protein CRM1 did not hold in a lysate; it is strong evidence against an accessible NES
and not proof against a cryptic one. Report the number with those two sentences attached.

Usage:
  python backend/scripts/nes_dataset/evaluate_protein_level.py <eval set CSV> --emit-windows <CSV> \
      [--lengths 12,15,18] [--stride 1]
  python backend/scripts/nes_dataset/evaluate_protein_level.py <eval set CSV> --scores <CSV> \
      [--top-k 5] [--out <report CSV>]
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

import numpy as np
import pandas as pd

AA = "ACDEFGHIKLMNPQRSTVWY"
DEFAULT_LENGTHS = (12, 15, 18)


def load_eval_set(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    for col in ("accession", "sequence", "label"):
        if col not in df.columns:
            sys.exit(f"{path.name} has no {col!r} column; build it with build_kirli_eval_set.py")
    df = df[(df["label"].isin(["0", "1"])) & (df["sequence"] != "")].copy()
    if "training_overlap" in df.columns:
        before = len(df)
        df = df[df["training_overlap"] == ""]
        if len(df) < before:
            print(f"  dropped {before - len(df)} rows still marked as training homologs")
    df["y"] = df["label"].astype(int)
    df["seq_len"] = df["sequence"].str.len()
    return df.reset_index(drop=True)


# ------------------------------------------------------------------ step 1: windows

def emit_windows(df: pd.DataFrame, out: Path, lengths: tuple[int, ...], stride: int) -> None:
    out.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["accession", "start", "length", "peptide"])
        for acc, seq in zip(df["accession"], df["sequence"]):
            for L in lengths:
                if len(seq) < L:
                    continue
                for s in range(0, len(seq) - L + 1, stride):
                    w.writerow([acc, s, L, seq[s:s + L]])
                    n += 1
    print(f"wrote {out}  ({n} windows over {len(df)} proteins, lengths {lengths}, stride {stride})")
    print("Score every row and keep the columns accession, start, length, score; then run this script\n"
          "again with --scores.")


# ------------------------------------------------------------------ step 2: metrics

def auc(y: np.ndarray, s: np.ndarray) -> float:
    """ROC AUC by the rank identity, so sklearn is not needed and ties are handled as mid-ranks."""
    y = np.asarray(y)
    s = np.asarray(s, dtype=float)
    ok = ~np.isnan(s)
    y, s = y[ok], s[ok]
    n1, n0 = int((y == 1).sum()), int((y == 0).sum())
    if n1 == 0 or n0 == 0:
        return float("nan")
    order = np.argsort(s, kind="mergesort")
    ranks = np.empty(len(s), dtype=float)
    ranks[order] = np.arange(1, len(s) + 1, dtype=float)
    # mid-ranks for ties
    s_sorted = s[order]
    i = 0
    while i < len(s_sorted):
        j = i
        while j + 1 < len(s_sorted) and s_sorted[j + 1] == s_sorted[i]:
            j += 1
        if j > i:
            ranks[order[i:j + 1]] = (i + 1 + j + 1) / 2.0
        i = j + 1
    return (ranks[y == 1].sum() - n1 * (n1 + 1) / 2.0) / (n1 * n0)


def average_precision(y: np.ndarray, s: np.ndarray) -> float:
    y = np.asarray(y)
    s = np.asarray(s, dtype=float)
    ok = ~np.isnan(s)
    y, s = y[ok], s[ok]
    if (y == 1).sum() == 0:
        return float("nan")
    order = np.argsort(-s, kind="mergesort")
    y = y[order]
    tp = np.cumsum(y)
    precision = tp / np.arange(1, len(y) + 1)
    return float((precision * y).sum() / y.sum())


def aggregate_scores(scores: pd.DataFrame, top_k: int) -> pd.DataFrame:
    """One row per protein: the four aggregates of its windows' scores."""
    g = scores.groupby("accession")["score"]
    out = pd.DataFrame({
        "max": g.max(),
        "n_windows": g.size(),
        "median": g.median(),
        "mean": g.mean(),
        "sd": g.std(ddof=0),
    })
    out["top5_mean"] = g.apply(lambda s: s.nlargest(min(top_k, len(s))).mean())
    out["max_minus_median"] = out["max"] - out["median"]
    out["max_z"] = (out["max"] - out["mean"]) / out["sd"].replace(0, np.nan)
    return out.reset_index()


def composition_matrix(seqs: pd.Series) -> np.ndarray:
    m = np.zeros((len(seqs), len(AA)))
    for i, s in enumerate(seqs):
        if not s:
            continue
        for j, a in enumerate(AA):
            m[i, j] = s.count(a)
        m[i] /= max(len(s), 1)
    return m


def composition_baseline(df: pd.DataFrame, folds: int = 5, seed: int = 0) -> float:
    """Out-of-fold AUC of a logistic regression on the 20 amino-acid frequencies alone. If this is high,
    binders and non-binders differ in bulk composition and ANY sequence model will score well here for a
    reason that has nothing to do with NESs."""
    try:
        from sklearn.linear_model import LogisticRegression
        from sklearn.model_selection import StratifiedKFold
        from sklearn.preprocessing import StandardScaler
        from sklearn.pipeline import make_pipeline
    except ImportError:
        return float("nan")
    x, y = composition_matrix(df["sequence"]), df["y"].to_numpy()
    oof = np.full(len(y), np.nan)
    for tr, te in StratifiedKFold(folds, shuffle=True, random_state=seed).split(x, y):
        model = make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, C=1.0))
        model.fit(x[tr], y[tr])
        oof[te] = model.predict_proba(x[te])[:, 1]
    return auc(y, oof)


def report(df: pd.DataFrame, agg: pd.DataFrame, top_k: int, out: Path | None) -> None:
    merged = df.merge(agg, on="accession", how="inner")
    missing = len(df) - len(merged)
    print("\n" + "=" * 78)
    print("Protein-level evaluation on the Kirli HeLa set  (a SEPARATE score)")
    print("=" * 78)
    print(f"  proteins scored                 {len(merged)}"
          + (f"   ({missing} of the eval set had no windows scored)" if missing else ""))
    print(f"      CRM1 binders                {int((merged['y'] == 1).sum())}")
    print(f"      non-binders                 {int((merged['y'] == 0).sum())}")
    y = merged["y"].to_numpy()

    print("\n  BASELINES that use no model (a result must beat these to mean anything)")
    bars = {}
    for name, col in (("sequence length", merged["seq_len"].astype(float)),
                      ("number of windows", merged["n_windows"].astype(float))):
        bars[name] = auc(y, col.to_numpy())
        print(f"      {name:<28} ROC AUC {bars[name]:.3f}")
    comp = composition_baseline(merged)
    bars["amino-acid composition"] = comp
    print(f"      {'amino-acid composition':<28} ROC AUC {comp:.3f}"
          + ("   (sklearn missing)" if np.isnan(comp) else ""))
    best = max((v, k) for k, v in bars.items() if not np.isnan(v))
    print(f"\n      THE BAR TO BEAT: {best[0]:.3f}, set by {best[1]}. An aggregate below this has told\n"
          f"      you nothing a model-free property of the protein does not already say.")

    print(f"\n  THE MODEL, by how a protein's windows are aggregated (top-k = {top_k})")
    aggregates = ["max", "top5_mean", "max_minus_median", "max_z"]
    for name in aggregates:
        s = merged[name].to_numpy(dtype=float)
        a = auc(y, s)
        verdict = "beats the bar" if a > best[0] else "BELOW the bar"
        print(f"      {name:<28} ROC AUC {a:.3f}   AP {average_precision(y, s):.3f}   {verdict}")

    print("\n  WITHIN LENGTH QUARTILES - the length confound removed by stratification")
    q = pd.qcut(merged["seq_len"], 4, labels=False, duplicates="drop")
    print(f"      {'quartile (aa range)':<28} " + "  ".join(f"{a:>16}" for a in aggregates))
    for qi in sorted(pd.unique(q.dropna())):
        sub = merged[q == qi]
        rng = f"{int(sub['seq_len'].min())}-{int(sub['seq_len'].max())} aa, n={len(sub)}"
        cells = []
        for name in aggregates:
            cells.append(f"{auc(sub['y'].to_numpy(), sub[name].to_numpy(dtype=float)):>16.3f}")
        print(f"      {rng:<28} " + "  ".join(cells))

    if "uniprot_localization" in merged.columns:
        print("\n  BY UniProt LOCALIZATION (max_minus_median)")
        for loc, sub in merged.groupby(merged["uniprot_localization"].replace("", "(none)")):
            if (sub["y"] == 1).sum() and (sub["y"] == 0).sum():
                a = auc(sub["y"].to_numpy(), sub["max_minus_median"].to_numpy(dtype=float))
                print(f"      {loc:<28} ROC AUC {a:.3f}   (n={len(sub)})")

    print("\n  Read with: some Cargo A positives ride out in a complex and carry no NES of their own, so\n"
          "  this AUC is pessimistic; a non-binder is strong evidence against an accessible NES, not\n"
          "  proof against a cryptic one. Report beside the held-out test AUC, never pooled with it.")
    if out:
        cols = ["accession", "entry_name", "label", "kirli_category", "seq_len", "n_windows",
                "max", "top5_mean", "median", "mean", "sd", "max_minus_median", "max_z",
                "uniprot_localization"]
        merged[[c for c in cols if c in merged.columns]].to_csv(out, index=False, encoding="utf-8")
        print(f"\n  per-protein scores written to {out}")


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("eval_set", type=Path, help="output of build_kirli_eval_set.py")
    p.add_argument("--emit-windows", type=Path, help="step 1: write every window to this CSV")
    p.add_argument("--lengths", default=",".join(str(x) for x in DEFAULT_LENGTHS),
                   help=f"window lengths for --emit-windows (default {','.join(map(str, DEFAULT_LENGTHS))})")
    p.add_argument("--stride", type=int, default=1)
    p.add_argument("--scores", type=Path,
                   help="step 2: a CSV with accession, start, length, score")
    p.add_argument("--top-k", type=int, default=5)
    p.add_argument("--out", type=Path, help="write the per-protein aggregates here")
    args = p.parse_args()

    if not args.eval_set.exists():
        sys.exit(f"no such file: {args.eval_set}")
    if bool(args.emit_windows) == bool(args.scores):
        sys.exit("give exactly one of --emit-windows (step 1) or --scores (step 2)")

    df = load_eval_set(args.eval_set)
    print(f"{args.eval_set.name}: {len(df)} labelled proteins "
          f"({int((df['y'] == 1).sum())} binders / {int((df['y'] == 0).sum())} non-binders)")

    if args.emit_windows:
        lengths = tuple(int(x) for x in args.lengths.split(",") if x.strip())
        emit_windows(df, args.emit_windows, lengths, max(1, args.stride))
        return

    scores = pd.read_csv(args.scores)
    for col in ("accession", "score"):
        if col not in scores.columns:
            sys.exit(f"{args.scores.name} has no {col!r} column")
    scores = scores[scores["accession"].isin(set(df["accession"]))]
    scores["score"] = pd.to_numeric(scores["score"], errors="coerce")
    scores = scores.dropna(subset=["score"])
    if scores.empty:
        sys.exit("no usable scores for the proteins of the eval set")
    print(f"{args.scores.name}: {len(scores)} scored windows over "
          f"{scores['accession'].nunique()} proteins")
    report(df, aggregate_scores(scores, args.top_k), args.top_k, args.out)


if __name__ == "__main__":
    main()
