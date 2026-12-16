"""A homogeneous Markov chain over the NES peptide - MEASURED, NOT ADOPTED, and kept so it is not re-run.

The chain of section 5i: `log P(x | foreground) - log P(x | background)`, the foreground a k-th order
chain fitted to the positive peptides of the training folds, the background fitted either to those folds'
whole protein sequences (the proteome-scan null) or to their label-0 peptides (the hard-task null).

Order 0 IS the composition model, so the whole question this script asks is whether order 1 beats
order 0. It does not, and the reason is worth keeping: a first-order chain has 400 parameters, and the
368 positive peptides a training fold can use hold 4320 transitions (~11 each) against the 149
negatives' 1618 (~4 each) - so the foreground is borderline and the background is hopeless. Order 2 is
8000 parameters and lands back at chance. A homogeneous chain is also position-blind by construction - a composition model with dipeptide
corrections - which is the part that matters: `nes_hmm.py` is the same family with the position kept, and
it reaches 0.652 against this one's 0.601.

Usage:
    python backend/scripts/nes_dataset/markov_nes.py <predictor table CSV> [--repeats 5] [--orders 0,1,2]
"""
from __future__ import annotations

import argparse
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

AAS = "ACDEFGHIKLMNPQRSTVWY"
IDX = {a: i for i, a in enumerate(AAS)}


class Chain:
    """A k-th order chain with interpolated backoff to every lower order.

    The backoff weight is Jelinek-Mercer by count - lambda = n / (n + beta) - so a context seen often is
    trusted and a rare one falls back towards the shorter context and finally to uniform. Without it an
    unseen context would make the whole peptide log(0), which on 400 parameters estimated from 5147
    transitions happens constantly."""

    def __init__(self, order: int, beta: float = 5.0):
        self.order = order
        self.beta = beta
        self.counts = [defaultdict(lambda: np.zeros(20)) for _ in range(order + 1)]

    def add(self, seq: str) -> None:
        seq = [c for c in str(seq).upper() if c in IDX]
        for i, c in enumerate(seq):
            for o in range(self.order + 1):
                if i >= o:
                    self.counts[o]["".join(seq[i - o:i])][IDX[c]] += 1

    def _dist(self, ctx: str) -> np.ndarray:
        o = min(len(ctx), self.order)
        p = np.full(20, 1.0 / 20)
        for k in range(0, o + 1):
            c = self.counts[k].get(ctx[len(ctx) - k:] if k else "")
            if c is None:
                break
            n = c.sum()
            if n == 0:
                break
            lam = n / (n + self.beta)
            p = lam * (c / n) + (1 - lam) * p
        return p

    def logp(self, seq: str) -> tuple[float, int]:
        seq = [c for c in str(seq).upper() if c in IDX]
        lp = sum(float(np.log(self._dist("".join(seq[max(0, i - self.order):i]))[IDX[c]]))
                 for i, c in enumerate(seq))
        return lp, len(seq)


def fit(seqs, order: int) -> Chain:
    m = Chain(order)
    for s in seqs:
        m.add(s)
    return m


def log_ratio(fg: Chain, bg: Chain, peptides) -> np.ndarray:
    return np.array([fg.logp(p)[0] - bg.logp(p)[0] for p in peptides])


def main():
    from sklearn.metrics import roc_auc_score
    import nes_hmm as H

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV (needs label, split, split_group)")
    ap.add_argument("--repeats", type=int, default=5, help="independent fold assignments (default 5)")
    ap.add_argument("--orders", default="0,1,2", help="chain orders to measure (default 0,1,2)")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).to_numpy()
    is_test = (t["split"] == "test").to_numpy()
    seen = ~is_test
    pep = t["nes_peptide"].astype(str).to_numpy()
    prot = t["protein_sequence"].astype(str).to_numpy()
    groups = t["split_group"].astype(str).to_numpy()
    orders = [int(o) for o in args.orders.split(",")]

    pos_tr = (pep[seen & (y == 1)])
    neg_tr = (pep[seen & (y == 0)])
    print(f"{len(t)} training rows, {y.sum()} positive, {is_test.sum()} held out as test")
    print(f"  {len(pos_tr)} positive peptides hold {sum(max(len(p) - 1, 0) for p in pos_tr)} transitions, "
          f"{len(neg_tr)} negatives hold {sum(max(len(p) - 1, 0) for p in neg_tr)} - against 400 "
          f"parameters at order 1 and 8000 at order 2")

    runs: dict[tuple[int, str], list[float]] = {}
    for rep in range(args.repeats):
        folds = H.assign_folds(groups, y, seed=rep)
        for order in orders:
            for bg_kind in ("protein", "negatives"):
                s = np.full(len(t), np.nan)
                for k in sorted(set(folds)):
                    te = folds == k
                    tr = (~te) & seen
                    fg = fit(pep[tr & (y == 1)], order)
                    bg = fit(pd.unique(prot[tr]) if bg_kind == "protein" else pep[tr & (y == 0)], order)
                    s[te] = log_ratio(fg, bg, pep[te])
                runs.setdefault((order, bg_kind), []).append(
                    roc_auc_score(y[seen], np.nan_to_num(s[seen])))

    print(f"\nout-of-fold AUC over {args.repeats} independent fold assignments")
    for (order, bg_kind), vals in runs.items():
        note = "  (= composition)" if order == 0 else ""
        print(f"  order {order}  bg={bg_kind:<10} {np.mean(vals):.3f} +/-{np.std(vals):.3f}{note}")
    print("\nSee section 5i: the transitions add nothing a chain of order 0 does not already have, and "
          "nes_hmm.py is this family with the position kept.")


if __name__ == "__main__":
    main()
