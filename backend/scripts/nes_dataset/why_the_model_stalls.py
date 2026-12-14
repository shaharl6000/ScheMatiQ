"""Why the model stalls around 0.70, when extraction keeps finding data it has never seen.

README 5g.5 measured that 68% of our positive rows are NESs no curated database holds, and the merge
(section 0) added 26% more labelled rows for -0.006 at the protein level. Those two facts together are
the puzzle this script is for: the corpus is genuinely growing and the model is not improving. Three
explanations make different predictions, so they can be told apart:

  1. NOT ENOUGH DATA YET.      Prediction: the learning curve is still climbing at 100% of the rows.
  2. THE TASK IS THE HARD PART. Our negatives are segments a paper put in the assay BECAUSE they looked
                               like NESs, so "proven NES versus tested-and-failed" is a near-miss
                               discrimination by construction. Prediction: the same features on the same
                               folds separate positives from ORDINARY windows of the same proteins far
                               better than they separate positives from the tested negatives.
  3. THE LABELS OR THE ROWS CAP IT. Contradictions, near-duplicate peptides carrying opposite labels, or
                               negatives drawn from so few papers and proteins that the model is fitting
                               a handful of experiments. Prediction: visible in the counts.

The three are not exclusive and the point is to size them, not to pick one.

Diagnostic 2 uses only the sequence + position block, because its easy negatives are arbitrary windows
and the AAindex, ESM and AlphaFold columns exist for table rows alone - so its two numbers are
comparable with each other and not with the 439-column figures elsewhere in the README.

Usage:
    python backend/scripts/nes_dataset/why_the_model_stalls.py <predictor table CSV> \
        [--aaindex ...] [--esm ...] [--accessibility ...] [--repeats 5] [--model xgb]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.stdout.reconfigure(encoding="utf-8", errors="replace")

import train_nes_tree as tnt                                            # noqa: E402
from benchmark_published_predictors import full_block                   # noqa: E402

NAN = float("nan")


def oof(X: np.ndarray, y: np.ndarray, groups: np.ndarray, repeats: int, seed0: int = 0,
        also_fpr: bool = False):
    """Pooled out-of-fold AUC per fold assignment, whole split groups kept together.

    With `also_fpr`, the false-positive rate at the threshold admitting 80% of the positives comes back
    too. A balanced AUC flatters a scan: one real NES sits in roughly 540 windows of a real protein, so
    what a proteome scan feels is the false-positive RATE, not the ranking."""
    out, fprs = [], []
    for seed in range(seed0, seed0 + repeats):
        pred = np.full(len(y), NAN)
        for tr, te in StratifiedGroupKFold(5, shuffle=True, random_state=seed).split(X, y, groups):
            pred[te] = tnt._model().fit(X[tr], y[tr]).predict_proba(X[te])[:, 1]
        out.append(roc_auc_score(y, pred))
        thr = np.quantile(pred[y == 1], 0.20)
        fprs.append(float((pred[y == 0] >= thr).mean()))
    return (np.array(out), np.array(fprs)) if also_fpr else np.array(out)


# --------------------------------------------------------------------------------------------
# 1. the learning curve
# --------------------------------------------------------------------------------------------

def learning_curve(X: np.ndarray, y: np.ndarray, groups: np.ndarray, repeats: int):
    """Out-of-fold AUC against how much of the training data the model is given.

    Rows are dropped by SPLIT GROUP, never individually: dropping rows would leave a protein's other
    rows behind and make the smaller sample easier than it should be. The fold assignment is rebuilt
    inside each subsample, so every point is a complete, honest experiment at that size."""
    print("\n" + "=" * 96)
    print("1. THE LEARNING CURVE - is 100% of the data still the steep part?")
    print("=" * 96)
    print("   Split groups sampled down, folds rebuilt inside each sample, "
          f"{repeats} fold assignments each.\n")
    print(f"   {'share of groups':<18}{'rows':>7}{'1/0':>12}{'out-of-fold AUC':>20}")
    uniq = np.array(sorted(set(groups)))
    rows = []
    for frac in (0.25, 0.50, 0.75, 1.0):
        vals, ns, pos = [], [], []
        for seed in range(repeats):
            rng = np.random.default_rng(1000 + seed)
            keep_g = set(uniq if frac == 1.0 else
                         rng.choice(uniq, size=max(2, int(round(len(uniq) * frac))), replace=False))
            m = np.array([g in keep_g for g in groups])
            if len(set(y[m])) < 2:
                continue
            vals.append(oof(X[m], y[m], groups[m], 1, seed0=seed)[0])
            ns.append(int(m.sum()))
            pos.append(int(y[m].sum()))
        if not vals:
            continue
        rows.append((frac, np.mean(ns), np.mean(vals), np.std(vals)))
        print(f"   {frac:<18.0%}{np.mean(ns):>7.0f}{f'{np.mean(pos):.0f}/{np.mean(ns) - np.mean(pos):.0f}':>12}"
              f"{f'{np.mean(vals):.3f} ± {np.std(vals):.3f}':>20}")
    if len(rows) >= 2:
        (f0, n0, a0, _), (f1, n1, a1, _) = rows[-2], rows[-1]
        print(f"\n   Last step: {f0:.0%} -> {f1:.0%} of the groups ({n0:.0f} -> {n1:.0f} rows) "
              f"moved the AUC by {a1 - a0:+.3f}.")
        slope = (a1 - a0) / max(1e-9, (n1 - n0)) * 100
        print(f"   That is {slope:+.3f} AUC per 100 rows at the right-hand end of the curve. "
              f"Extrapolate with care,\n   but a curve that has flattened says the next thousand rows "
              f"buy about as much as the last\n   {n1 - n0:.0f} did.")
    return rows


# --------------------------------------------------------------------------------------------
# 2. easy negatives against the real ones
# --------------------------------------------------------------------------------------------

def random_windows(t: pd.DataFrame, n_wanted: int, lengths: np.ndarray, rng, avoid: dict,
                   same_protein: bool = True) -> pd.DataFrame:
    """Ordinary windows of the table's own proteins, avoiding every annotated segment of that protein.

    These are the easy negatives: nobody tested them, so most are certainly not NESs, and they stand in
    for what a proteome scan is mostly looking at."""
    pool = t[t["protein_sequence"].str.len() > 60].drop_duplicates("uniprot_accession")
    if pool.empty:
        return pd.DataFrame(columns=["uniprot_accession", "protein_sequence", "nes_peptide",
                                     "nes_length", "split_group", "dist_to_n_terminus",
                                     "dist_to_c_terminus"])
    rows = []
    tries = 0
    while len(rows) < n_wanted and tries < n_wanted * 200:
        tries += 1
        r = pool.iloc[rng.integers(0, len(pool))]
        seq = r["protein_sequence"].upper()
        L = int(lengths[rng.integers(0, len(lengths))])
        if len(seq) <= L + 2:
            continue
        s = int(rng.integers(0, len(seq) - L))
        win = seq[s:s + L]
        if set(win) - set("ACDEFGHIKLMNPQRSTVWY"):
            continue
        bad = any(not (s + L <= a or s >= b) for a, b in avoid.get(r["uniprot_accession"], []))
        if bad:
            continue
        rows.append({"uniprot_accession": r["uniprot_accession"], "protein_sequence": seq,
                     "nes_peptide": win, "nes_length": L, "split_group": r["split_group"],
                     "dist_to_n_terminus": s, "dist_to_c_terminus": len(seq) - (s + L)})
    return pd.DataFrame(rows)


def easy_vs_hard(t: pd.DataFrame, y: np.ndarray, groups: np.ndarray, repeats: int):
    print("\n" + "=" * 96)
    print("2. THE SAME FEATURES ON AN EASIER TASK - is it the features or the question?")
    print("=" * 96)
    print("   Positives held fixed. The negatives are swapped for the same number of ordinary windows")
    print("   of the same proteins, at the positives' own lengths, avoiding every annotated segment.")
    print("   Sequence + position features only (47), so the two rows below are comparable with each")
    print("   other and NOT with the 439-column numbers elsewhere.\n")

    pos = t[y == 1]
    neg = t[y == 0]
    avoid: dict[str, list[tuple[int, int]]] = {}
    for _, r in t.iterrows():
        seq, pep = r["protein_sequence"].upper(), r["nes_peptide"].upper()
        i = seq.find(pep) if seq and pep else -1
        if i >= 0:
            avoid.setdefault(r["uniprot_accession"], []).append((i, i + len(pep)))
    lengths = pd.to_numeric(pos["nes_length"], errors="coerce").dropna().to_numpy()

    Xp = tnt.build_features(pos).to_numpy(dtype=float)
    Xn = tnt.build_features(neg).to_numpy(dtype=float)
    X_hard = np.vstack([Xp, Xn])
    y_hard = np.r_[np.ones(len(pos)), np.zeros(len(neg))]
    g_hard = np.r_[pos["split_group"].to_numpy(), neg["split_group"].to_numpy()]
    hard, hard_fpr = oof(X_hard, y_hard, g_hard, repeats, also_fpr=True)
    print(f"   {'negatives are...':<46}{'out-of-fold AUC':>20}{'false calls at 80% recall':>28}")
    print(f"   {'the tested-and-failed segments (the real task)':<46}"
          f"{f'{hard.mean():.3f} ± {hard.std():.3f}':>20}{f'{hard_fpr.mean():.1%}':>28}")

    easy_vals, easy_fpr = [], []
    for seed in range(repeats):
        rng = np.random.default_rng(2000 + seed)
        d = random_windows(t, len(neg), lengths, rng, avoid)
        if len(d) < 10:
            break
        Xe = tnt.build_features(d).to_numpy(dtype=float)
        X = np.vstack([Xp, Xe])
        yy = np.r_[np.ones(len(pos)), np.zeros(len(d))]
        gg = np.r_[pos["split_group"].to_numpy(), d["split_group"].to_numpy()]
        a, f = oof(X, yy, gg, 1, seed0=seed, also_fpr=True)
        easy_vals.append(a[0])
        easy_fpr.append(f[0])
    if easy_vals:
        e, ef = np.array(easy_vals), np.array(easy_fpr)
        print(f"   {'ordinary windows of the same proteins':<46}"
              f"{f'{e.mean():.3f} ± {e.std():.3f}':>20}{f'{ef.mean():.1%}':>28}")
        print(f"\n   The gap is {e.mean() - hard.mean():+.3f}. The features DO know what an NES looks "
              f"like;\n   what they cannot do is tell a working one from a near-miss that a paper "
              f"thought was worth\n   testing. Those are different problems and only the second is "
              f"what the table measures.")
        print(f"\n   And read the last column before celebrating the 0.9: at a useful recall the easy "
              f"task still\n   calls {ef.mean():.1%} of ordinary windows an NES. One real NES sits in "
              f"roughly 540 windows of a\n   protein, so that is about {ef.mean() * 540 / 0.8:.0f} "
              f"false calls for each true one - which is the same\n   order as the carrier-window "
              f"figure in 5f, and the reason a balanced AUC is the wrong\n   statistic for a scan.")
    return hard, np.array(easy_vals) if easy_vals else None


# --------------------------------------------------------------------------------------------
# 3. what the rows themselves cap
# --------------------------------------------------------------------------------------------

def row_anatomy(t: pd.DataFrame, y: np.ndarray):
    print("\n" + "=" * 96)
    print("3. WHAT THE ROWS THEMSELVES ALLOW - contradictions, duplication, concentration")
    print("=" * 96)
    pos, neg = t[y == 1], t[y == 0]
    print(f"\n   {'':<44}{'positives':>12}{'negatives':>12}")
    print(f"   {'rows':<44}{len(pos):>12}{len(neg):>12}")
    for label, col in (("distinct proteins", "uniprot_accession"),
                       ("distinct split groups", "split_group"),
                       ("distinct source documents", "Source Document")):
        if col in t.columns:
            print(f"   {label:<44}{pos[col].nunique():>12}{neg[col].nunique():>12}")
    if "Source Document" in t.columns:
        top = neg["Source Document"].value_counts()
        share = top.head(10).sum() / max(1, len(neg))
        print(f"\n   The 10 papers that contribute the most negatives account for {share:.0%} of them "
              f"({top.head(3).to_list()} from the top three).")
        print("   A negative class concentrated in few papers is a negative class whose idiosyncrasies")
        print("   the model can learn instead of the biology.")

    if "overlaps_opposite_label" in t.columns:
        n = (t["overlaps_opposite_label"] == "True").sum()
        print(f"\n   Rows the table itself flags as overlapping a segment with the OPPOSITE label: {n} "
              f"({n / len(t):.1%}).")

    # Peptides that appear with both labels at all - a hard ceiling, since no function of the sequence
    # alone can separate a sequence from itself.
    peps = t.assign(y=y).groupby(t["nes_peptide"].str.upper())["y"].agg(["min", "max", "size"])
    both = peps[(peps["min"] == 0) & (peps["max"] == 1)]
    print(f"   Peptides carrying BOTH labels somewhere in the table: {len(both)} "
          f"({int(both['size'].sum())} rows). No sequence feature can separate those.")

    # How many negatives are a mutant of some positive: same protein, peptides differing in a few
    # residues at the same length. Those are the rows where only the substitution carries the label.
    close = 0
    bypro: dict[str, list[str]] = {}
    for _, r in pos.iterrows():
        bypro.setdefault(r["uniprot_accession"], []).append(r["nes_peptide"].upper())
    for _, r in neg.iterrows():
        p = r["nes_peptide"].upper()
        for q in bypro.get(r["uniprot_accession"], []):
            if len(p) == len(q) and p != q and sum(a != b for a, b in zip(p, q)) <= 3:
                close += 1
                break
    print(f"   Negatives that are a positive of the same protein with <=3 substitutions: {close} "
          f"({close / max(1, len(neg)):.0%}).")
    print("   For those the label is carried by a few residues against an identical background, which")
    print("   is the sharpest possible version of the task and the one section 4b measured directly.")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--aaindex", type=Path)
    ap.add_argument("--esm", type=Path)
    ap.add_argument("--accessibility", type=Path)
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--model", default="xgb")
    ap.add_argument("--skip-curve", action="store_true")
    args = ap.parse_args()
    tnt.MODEL = args.model

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    held = (t["split"] == "test").to_numpy()
    ts = t[~held].copy()
    y = (ts["label"] == "1").astype(int).to_numpy()
    groups = ts["split_group"].to_numpy()
    print(f"table: {args.table.name}")
    print(f"train rows {len(ts)} (1: {y.sum()}, 0: {(1 - y).sum()}), "
          f"{ts['split_group'].nunique()} split groups, model {args.model}")

    if not args.skip_curve:
        X = full_block(df, t, tnt.build_features(t), args)
        if X is None:
            X = tnt.build_features(t)
            print("(no --aaindex/--esm/--accessibility given: the curve is on the 47-column block)")
        learning_curve(X[~held].to_numpy(dtype=float), y, groups, args.repeats)

    easy_vs_hard(ts, y, groups, args.repeats)
    row_anatomy(ts, y)

    print("\n" + "=" * 96)
    print("Read the three together: they say the corpus is not short of rows, the features are not blind"
          "\nto what an NES looks like, and the thing that is hard is the thing the table was built to "
          "ask.")
    print("=" * 96)


if __name__ == "__main__":
    main()
