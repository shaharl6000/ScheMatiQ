"""How often the model calls an NES in protein that is PROVEN to have none: a specificity test.

The reporter carriers (GFP, GST, MBP, beta-galactosidase, pyruvate kinase, DsRed) are the negative control
of every assay in this corpus. The fusion exports and the carrier alone does not, hundreds of times over,
so no window of a carrier is a functional CRM1 NES. That makes them the one place where a false positive is
unambiguous - nobody has to argue the window is negative.

Why this and not more training rows. build_reporter_decoys.py puts carrier windows INTO training; measured
over five seeds that is worth +0.010 out-of-fold and +0.032 on test, but windows whose residues have been
shuffled - same composition, no motif - are worth +0.006 and +0.026. The carriers' real sequence order
accounts for +0.004. They teach the model that jellyfish and bacterial composition is not human
composition, which is no use when every window it will ever score is human. As a measurement, though, they
are exactly right: they say what the AUC cannot, which is how many false NESs the model would call per
thousand windows of protein known to hold none.

What it reports. The model is fitted on `split == "train"` only. The threshold is then read off the
HELD-OUT positives: the score that lets through a given share of real NESs. At that threshold, the share of
carrier windows called positive is the false-positive rate on proven-negative sequence. A model fit for
scanning a proteome needs this to be small at a useful recall; one NES sits in roughly 540 windows of a
real protein, so a 10% false-positive rate means ~54 false calls for each true one.

Usage:
  python backend/scripts/nes_dataset/score_reporter_specificity.py <predictor table CSV> \
      --carriers nes_reporter_decoys_40.csv [--lengths 12,15,18] [--stride 1]

--carriers is any output of build_reporter_decoys.py: only its protein_sequence and accession are used,
so the --per-protein cap of that run does not matter here - every window of every carrier is scored.
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
import train_nes_tree as tnt                                        # noqa: E402
from published_nes_predictors import PublishedScorer                # noqa: E402

RECALLS = (0.50, 0.80, 0.90, 0.95)

# How a row is matched to its AlphaFold measurement. Merging on these three, rather than trusting row
# order, is what lets the carrier windows be measured by a separate run of nes_accessibility.py.
ACC_KEYS = ("uniprot_accession", "nes_peptide", "dist_to_n_terminus")


def accessibility_for(frame: pd.DataFrame, acc: pd.DataFrame | None) -> pd.DataFrame | None:
    """The AlphaFold columns of `acc`, in the row order of `frame`, matched on accession + peptide +
    position. A row with no measurement keeps NaN; the boosters read that natively."""
    if acc is None:
        return None
    keys = [k for k in ACC_KEYS if k in frame.columns and k in acc.columns]
    if len(keys) < 2:
        sys.exit(f"cannot match the accessibility table: it needs {ACC_KEYS}")
    cols = [c for c in tnt.ACCESSIBILITY_COLS if c in acc.columns]
    if not cols:
        sys.exit("the accessibility table has none of the expected columns")
    right = acc[keys + cols].drop_duplicates(keys)
    for k in keys:
        right[k] = right[k].astype(str)
    left = frame[keys].astype(str).reset_index(drop=True)
    out = left.merge(right, on=keys, how="left")[cols].apply(pd.to_numeric, errors="coerce")
    return out


def features(frame: pd.DataFrame, acc: pd.DataFrame | None,
             scorer: PublishedScorer | None = None, anchor: bool = False,
             anchor_profiles: Path | None = None) -> np.ndarray:
    """The model's feature matrix for any frame of segments, with or without the AlphaFold block and
    the published-predictor block.

    `scorer` adds NESmapper's and Wregex's own scores as columns. They are a legitimate feature here in
    a way a ScheMatiQ cell never is: they are computed from the sequence alone, by a tool that never saw
    this table, so there is nothing about our labelling for them to leak."""
    f = tnt.build_features(frame).reset_index(drop=True)
    a = accessibility_for(frame, acc)
    if a is not None:
        f = pd.concat([f, a], axis=1)
    if scorer is not None:
        f = pd.concat([f, scorer.score_frame(frame.reset_index(drop=True))], axis=1)
    if anchor:
        from nes_anchor_features import anchor_features
        a = anchor_features(frame.reset_index(drop=True), profile_path=anchor_profiles)
        a = a.drop(columns=[c for c in a.columns if c.startswith("prov_")])
        f = pd.concat([f, a], axis=1)
    return f.to_numpy(dtype=float)


def all_windows(seq: str, acc: str, organism: str, lengths: list[int], stride: int) -> pd.DataFrame:
    rows = []
    for L in lengths:
        for s in range(0, len(seq) - L + 1, stride):
            win = seq[s:s + L]
            if set(win) - set("ACDEFGHIKLMNPQRSTVWY"):
                continue
            rows.append({"uniprot_accession": acc, "Organism": organism, "protein_sequence": seq,
                         "nes_peptide": win, "nes_length": L,
                         "dist_to_n_terminus": s, "dist_to_c_terminus": len(seq) - (s + L)})
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--carriers", type=Path, required=True,
                    help="an output of build_reporter_decoys.py (for the carrier sequences)")
    ap.add_argument("--lengths", default="12,15,18")
    ap.add_argument("--stride", type=int, default=1)
    ap.add_argument("--accessibility", type=Path,
                    help="nes_accessibility.py output for the predictor table, to add its block")
    ap.add_argument("--carrier-accessibility", type=Path,
                    help="nes_accessibility.py output for the carrier windows; required with "
                         "--accessibility, because the carrier windows must be measured the same way")
    ap.add_argument("--model", default="xgb", choices=tnt.MODELS,
                    help="the learner, as in train_nes_tree.py (default xgb)")
    ap.add_argument("--published", action="store_true",
                    help="add NESmapper's and Wregex's own scores as features "
                         "(published_nes_predictors.py)")
    ap.add_argument("--published-profiles", type=Path,
                    help="which NESmapper profile file --published uses. The shipped default was "
                         "optimised on confirmed NESs from the same literature as our table, so it can "
                         "carry database membership; NES_profiles.txt, the pure assay matrix, is the "
                         "control that cannot")
    ap.add_argument("--anchor", action="store_true",
                    help="add the anchored positional block of nes_anchor_features.py")
    ap.add_argument("--anchor-profiles", type=Path,
                    help="which NESmapper matrix --anchor anchors on (default the assay-only one)")
    ap.add_argument("--out", type=Path, help="write every carrier window with its score here")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    lengths = [int(x) for x in args.lengths.split(",")]

    if bool(args.accessibility) != bool(args.carrier_accessibility):
        sys.exit("--accessibility and --carrier-accessibility go together: scoring the table with a "
                 "block the carrier windows do not have would compare two different models")
    acc_t = (pd.read_csv(args.accessibility, dtype=str, keep_default_na=False, encoding="utf-8-sig")
             if args.accessibility else None)
    acc_w = (pd.read_csv(args.carrier_accessibility, dtype=str, keep_default_na=False,
                         encoding="utf-8-sig") if args.carrier_accessibility else None)
    for a in (acc_t, acc_w):
        if a is not None:
            a.columns = [c.lstrip("\ufeff") for c in a.columns]

    t = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    t = t[(t.use_for_training == "True") & t.label.isin(["0", "1"])]
    tr, te = t[t.split == "train"], t[t.split == "test"]
    if te.empty or tr.empty:
        sys.exit("the table needs both a train and a test split")

    if args.published:
        from published_nes_predictors import NESmapper, load_nesmapper_profiles
        scorer = PublishedScorer(NESmapper(load_nesmapper_profiles(args.published_profiles)))
    else:
        scorer = None
    Xtr = features(tr, acc_t, scorer, args.anchor, args.anchor_profiles)
    ytr = (tr.label == "1").astype(int).to_numpy()
    tnt.MODEL = args.model
    model = tnt._model()
    model.fit(Xtr, ytr)
    print(f"fitted on {len(tr)} train rows (1: {ytr.sum()}, 0: {(1 - ytr).sum()}), "
          f"{Xtr.shape[1]} features"
          + (" including the AlphaFold block" if acc_t is not None else "")
          + (" and the published-predictor block" if scorer is not None else "")
          + (" and the anchored positional block" if args.anchor else ""))

    te_pos = te[te.label == "1"]
    s_pos = model.predict_proba(features(te_pos, acc_t, scorer, args.anchor, args.anchor_profiles))[:, 1]
    print(f"held-out positives scored: {len(s_pos)}  "
          f"(median {np.median(s_pos):.3f}, range {s_pos.min():.3f}-{s_pos.max():.3f})")

    carriers = pd.read_csv(args.carriers, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    carriers = carriers.drop_duplicates("uniprot_accession")
    frames, names = [], {}
    for _, c in carriers.iterrows():
        acc, seq = c["uniprot_accession"], c["protein_sequence"]
        names[acc] = c.get("prov_reporter", acc)
        frames.append(all_windows(seq, acc, c.get("Organism", ""), lengths, args.stride))
    W = pd.concat(frames, ignore_index=True)
    Xw = features(W, acc_w, scorer, args.anchor, args.anchor_profiles)
    if acc_w is not None:
        base_n = tnt.build_features(W.head(1)).shape[1]
        acc_n = len([c for c in tnt.ACCESSIBILITY_COLS if acc_w is not None and c in acc_w.columns])
        measured = int(np.isfinite(Xw[:, base_n:base_n + acc_n]).any(axis=1).sum())
        print(f"carrier windows with an AlphaFold measurement: {measured} of {len(W)}")
    W["score"] = model.predict_proba(Xw)[:, 1]
    print(f"carrier windows scored   : {len(W)} from {W.uniprot_accession.nunique()} carriers "
          f"at lengths {tuple(lengths)}, stride {args.stride}")

    print(f"\n{'threshold set to admit':<24} {'score':>7} {'carrier windows called NES':>28} "
          f"{'false calls per true one':>26}")
    for r in RECALLS:
        thr = float(np.quantile(s_pos, 1 - r))
        fp = float((W.score >= thr).mean())
        # one real NES sits in roughly 540 windows of 15 in a real protein
        per_true = fp * 540 / r if r else float("nan")
        print(f"  {int(r * 100):>3}% of real NESs  {thr:>12.3f} {fp:>26.1%} {per_true:>25.0f}")

    print(f"\nby carrier, at the threshold that admits 80% of real NESs:")
    thr80 = float(np.quantile(s_pos, 0.20))
    for acc, g in W.groupby("uniprot_accession"):
        top = g.loc[g.score.idxmax()]
        print(f"  {names.get(acc, acc):<20} {len(g):>5} windows  "
              f"{(g.score >= thr80).mean():>6.1%} called NES   "
              f"top {top.score:.3f}  {top.nes_peptide}")

    print("\nRead it as the price of a scan: these are windows of protein proven to hold no NES, so every\n"
          "call above the threshold is a false one. Compare against the same figure for a model you\n"
          "would ship, not against 0.5.")
    if args.out:
        W.to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
