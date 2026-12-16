"""Train on the decoy table and ask the question a proteome scan asks: where does the real NES rank?

build_nes_decoys.py writes two files. This script uses both:

  *_train.csv          263 positives, 114 tested-and-failed negatives, 6840 decoy windows (3.6% positive)
  *_eval_windows.csv   every 15-wide window of 43 held-out proteins, is_true_nes marking the annotated one

Two measures, and the second is the one that matters:

  1. Cross-validation on the train table, folds grouped by split_group, at the decoy prior. A window-level
     AUC, comparable to the 0.683 of train_nes_tree.py only in spirit - the mix of rows is different.
  2. The held-out proteins. Train on the whole train table, score every window of every held-out protein,
     and for each protein ask whether a window ON its annotated NES came out top-1, top-5 or top-10 of
     that protein. One NES spans several 15-wide windows, so this is counted per NES, never per window
     (per-window numbers would reward hitting a wide NES many times).

Every number is reported beside the same number for two model-free baselines, frac_phi and
matches_loose_4phi, because a loose NES consensus already finds some of these by itself.

Usage:
    python backend/scripts/nes_dataset/evaluate_decoy_scan.py <prefix>_train.csv <prefix>_eval_windows.csv \
        [--model xgb|rf|lr|mlp|...] [--out per_protein.csv]
"""
from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, roc_auc_score

_HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("train_nes_tree", _HERE / "train_nes_tree.py")
tnt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tnt)

# Columns that are bookkeeping, a label, or a sequence - never a feature.
NOT_FEATURES = {
    "label", "is_decoy", "decoy_evidence", "use_for_training", "is_true_nes",
    "uniprot_accession", "group_id", "cluster_id", "split_group", "fold", "split",
    "protein_sequence", "nes_peptide", "Organism", "phi_pattern",
    # where the window sits in the protein is a feature; its absolute coordinates are an index
    "nes_start", "nes_end",
}


def feature_columns(train: pd.DataFrame, ev: pd.DataFrame) -> list[str]:
    """Numeric columns present in BOTH tables - a feature the eval set lacks cannot be used."""
    cols = []
    for c in train.columns:
        if c in NOT_FEATURES or c not in ev.columns:
            continue
        if pd.to_numeric(train[c], errors="coerce").notna().any():
            cols.append(c)
    return cols


def as_matrix(df: pd.DataFrame, cols: list[str]) -> np.ndarray:
    out = np.empty((len(df), len(cols)), dtype=np.float32)
    for j, c in enumerate(cols):
        s = df[c]
        if s.dtype == object:
            s = s.replace({"True": 1, "False": 0, "": np.nan})
        out[:, j] = pd.to_numeric(s, errors="coerce").to_numpy(dtype=np.float32)
    return out


def rank_hits(ev: pd.DataFrame, score: np.ndarray, ks=(1, 5, 10)) -> dict:
    """Per protein: did a window on its annotated NES reach the top k of that protein's windows?"""
    out = {k: 0 for k in ks}
    ranks = []
    n = 0
    for _acc, g in ev.groupby("uniprot_accession", sort=False):
        true = g["is_true_nes"].astype(str).eq("True").to_numpy()
        if not true.any():
            continue
        n += 1
        order = np.argsort(-score[g.index.to_numpy()])
        # rank of the best-placed window that sits on the NES, counted from 1
        best = int(np.flatnonzero(true[order])[0]) + 1
        ranks.append(best)
        for k in ks:
            if best <= k:
                out[k] += 1
    return {"proteins": n, "hits": out, "median_rank": float(np.median(ranks)) if ranks else float("nan"),
            "windows_per_protein": len(ev) / max(n, 1)}


def report(name: str, ev: pd.DataFrame, score: np.ndarray, y: np.ndarray) -> None:
    r = rank_hits(ev, score)
    auc = roc_auc_score(y, score)
    ap = average_precision_score(y, score)
    hits = "  ".join(f"top-{k} {v}/{r['proteins']} ({v / r['proteins']:.0%})"
                     for k, v in r["hits"].items())
    print(f"  {name:22s} window AUC {auc:.3f}  AP {ap:.3f}   {hits}   median rank "
          f"{r['median_rank']:.0f}")


def main():
    ap_ = argparse.ArgumentParser(description=__doc__,
                                  formatter_class=argparse.RawDescriptionHelpFormatter)
    ap_.add_argument("train", type=Path)
    ap_.add_argument("eval_windows", type=Path)
    ap_.add_argument("--model", choices=tnt.MODELS, default="xgb")
    ap_.add_argument("--out", type=Path, help="write each held-out protein and its NES rank here")
    ap_.add_argument("--by-fold", action="store_true",
                     help="rank every protein as a held-out one: for each fold, train on the other folds "
                          "and score only that fold's proteins. Needs windows built with --eval-all")
    args = ap_.parse_args()
    tnt.MODEL = args.model

    tr = pd.read_csv(args.train, dtype=str).fillna("")
    ev = pd.read_csv(args.eval_windows, dtype=str).fillna("").reset_index(drop=True)
    cols = feature_columns(tr, ev)
    Xtr, Xev = as_matrix(tr, cols), as_matrix(ev, cols)
    ytr = tr["label"].astype(int).to_numpy()
    yev = ev["is_true_nes"].astype(str).eq("True").astype(int).to_numpy()
    folds = tr["fold"].astype(int).to_numpy()

    print(f"train {len(tr)} rows ({ytr.sum()} positive, {ytr.mean():.2%}), {len(cols)} features, "
          f"model {args.model}")
    print(f"eval  {len(ev)} windows over {ev['uniprot_accession'].nunique()} held-out proteins, "
          f"{yev.sum()} on an annotated NES\n")

    pred, per = tnt.eval_folds(Xtr, ytr, folds)
    print(f"1. cross-validation on the train table, at the decoy prior")
    print(f"   pooled window AUC {roc_auc_score(ytr, pred):.3f}   folds {np.nanmean(per):.3f} "
          f"± {np.nanstd(per):.3f}")
    print(f"   average precision {average_precision_score(ytr, pred):.3f}  "
          f"(a coin flip would give {ytr.mean():.3f})\n")

    # The original question, on the table's own rows: tell a proven NES from a segment that was tested and
    # failed. The test rows are always the labelled ones of the held-out fold; what changes is whether the
    # decoys of the OTHER folds are in the training set. Same rows, same features, so the difference is
    # the decoys and nothing else.
    lab = tr["is_decoy"].astype(str).eq("False").to_numpy()
    print("1b. the table's own rows only (proven NES vs tested-and-failed), by fold")
    print(f"    test rows: {lab.sum()} labelled ({ytr[lab].sum()} positive, "
          f"{(ytr[lab] == 0).sum()} negative)")
    for with_decoys in (False, True):
        p_lab = np.full(len(ytr), np.nan)
        fold_auc = []
        for k in sorted(set(folds)):
            te = lab & (folds == k)
            tr_mask = folds != k
            if not with_decoys:
                tr_mask = tr_mask & lab
            m = tnt._model().fit(Xtr[tr_mask], ytr[tr_mask])
            p_lab[te] = m.predict_proba(Xtr[te])[:, 1]
            fold_auc.append(roc_auc_score(ytr[te], p_lab[te]) if len(set(ytr[te])) > 1 else np.nan)
        sel = lab & ~np.isnan(p_lab)
        name = "with decoys in training" if with_decoys else "labelled rows only"
        print(f"    {name:26s} pooled AUC {roc_auc_score(ytr[sel], p_lab[sel]):.3f}   "
              f"folds {np.nanmean(fold_auc):.3f} ± {np.nanstd(fold_auc):.3f}   "
              f"AP {average_precision_score(ytr[sel], p_lab[sel]):.3f}")
    print()

    print("2. the held-out proteins: where does each protein's real NES rank among its own windows?")
    for base in ("frac_phi", "matches_loose_4phi"):
        if base in cols:
            report(f"baseline {base}", ev, np.nan_to_num(Xev[:, cols.index(base)]), yev)
    if args.by_fold:
        # Each protein is ranked by a model trained on the other folds only. The two files overlap under
        # --eval-all, so training on the whole train table would be training on the proteins being ranked.
        if "fold" not in ev.columns:
            raise SystemExit("the eval windows have no fold column; rebuild them with --eval-all")
        evf = ev["fold"].astype(int).to_numpy()
        s = np.full(len(ev), np.nan)
        for k in sorted(set(evf)):
            m = tnt._model().fit(Xtr[folds != k], ytr[folds != k])
            s[evf == k] = m.predict_proba(Xev[evf == k])[:, 1]
        report(f"model {args.model} (by fold)", ev, s, yev)
    else:
        model = tnt._model().fit(Xtr, ytr)
        s = model.predict_proba(Xev)[:, 1]
        report(f"model {args.model}", ev, s, yev)
    r = rank_hits(ev, s)
    print(f"\n   {r['windows_per_protein']:.0f} windows a protein on average, so top-1 by chance is "
          f"about {1 / r['windows_per_protein']:.1%} and top-10 about "
          f"{min(1.0, 10 / r['windows_per_protein']):.0%}.")

    if args.out:
        rows = []
        for acc, g in ev.groupby("uniprot_accession", sort=False):
            true = g["is_true_nes"].astype(str).eq("True").to_numpy()
            if not true.any():
                continue
            idx = g.index.to_numpy()
            order = np.argsort(-s[idx])
            rows.append({"uniprot_accession": acc, "windows": len(g),
                         "nes_rank": int(np.flatnonzero(true[order])[0]) + 1,
                         "best_nes_score": float(s[idx][true].max()),
                         "top_score": float(s[idx].max())})
        pd.DataFrame(rows).sort_values("nes_rank").to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\n   wrote {args.out}")


if __name__ == "__main__":
    main()
