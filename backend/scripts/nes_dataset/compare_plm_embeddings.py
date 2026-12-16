"""Score several protein language models' embeddings of the same NESs against each other, and against ESM-2.

compare_embeddings.py answers "which representation", but its ESM branch is wired to one family: it globs
<table>_esm_*.npz and parses esm2_t\\d+_(\\d+M) out of the file name. This script takes any number of
embeddings as `name=path` and treats them alike, so ProtT5, ProstT5, Ankh, ProtBert and ESM-2 are compared
under one protocol. Produce the files with embed_nes_plm.py, which reads every model through the identical
window construction.

Three readings of each embedding, because section 4b found the reading matters more than the model:
  ctx   the NES read inside its protein, residue vectors averaged - what train_nes_tree.py --esm adds
  pep   the peptide read alone
  phi   the vectors at the four hydrophobic positions, concatenated (4 x dim), the consensus fitted by
        nes_positional_features.best_match; rows where no consensus fits are carried as a zero block with
        a flag, never dropped, since a window that cannot be fitted is a real state and not missing data
Each is scored on its own and added to the hand-made features, since a representation can be good on its
own and add nothing to what is already there - which is the question that decides whether to adopt it.

The protocol is compare_embeddings.py's, and is re-implemented here rather than imported because that file
parses its arguments at import time: logistic regression, the penalty chosen by a 3-fold inner sweep
inside each training fold, out-of-fold AUC over StratifiedGroupKFold(5) grouped by split_group, repeated
--repeats times with different shuffles -> mean and spread. Wide blocks (over --pca-above columns) are
PCA-reduced inside the training fold, the reducer fitted on train only.

Usage:
    python backend/scripts/nes_dataset/compare_plm_embeddings.py <predictor table CSV> \
        prot_t5=<table>_plm_prot_t5.npz esm2_8m=<table>_plm_esm2_8m.npz [...] \
        [--residues name=<table>_plmres_<name>.npz ...] [--repeats 5] [--pca 50] [--out report.csv]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.decomposition import PCA
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.stdout.reconfigure(encoding="utf-8")

CS = [0.001, 0.01, 0.1, 1.0]


def fit_best(X, yy, gg, seed):
    """Logistic regression whose penalty is chosen by an inner 3-fold sweep on the training rows only."""
    inner = StratifiedGroupKFold(n_splits=3, shuffle=True, random_state=seed)
    best, best_c = -1.0, CS[0]
    for c in CS:
        p = np.zeros(len(yy))
        for tr, te in inner.split(X, yy, gg):
            m = make_pipeline(StandardScaler(), LogisticRegression(C=c, max_iter=3000)).fit(X[tr], yy[tr])
            p[te] = m.predict_proba(X[te])[:, 1]
        a = roc_auc_score(yy, p)
        if a > best:
            best, best_c = a, c
    return make_pipeline(StandardScaler(), LogisticRegression(C=best_c, max_iter=3000)).fit(X, yy)


def score(X, y, groups, repeats=5, pca=0, pca_above=0):
    """(mean, sd) of out-of-fold AUC over `repeats` fold assignments. A block wider than pca_above is
    PCA-reduced to `pca` components, the reducer fitted inside the training fold."""
    X = np.nan_to_num(np.asarray(X, dtype=float), nan=0.0, posinf=0.0, neginf=0.0)
    aucs = []
    for seed in range(repeats):
        p = np.zeros(len(y))
        for tr, te in StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=seed).split(X, y, groups):
            Xtr, Xte = X[tr], X[te]
            if pca and pca_above and X.shape[1] > pca_above:
                red = PCA(n_components=min(pca, len(tr) - 1, X.shape[1]), random_state=0).fit(Xtr)
                Xtr, Xte = red.transform(Xtr), red.transform(Xte)
            p[te] = fit_best(Xtr, y[tr], groups[tr], seed).predict_proba(Xte)[:, 1]
        aucs.append(roc_auc_score(y, p))
    return float(np.mean(aucs)), float(np.std(aucs))


# --------------------------------------------------------------- the hand-made baseline

AA = "ACDEFGHIKLMNPQRSTVWY"


def simple(p: str) -> list[float]:
    """compare_embeddings.simple, minus its consensus-class flags, which nes_positional_features covers."""
    n = max(len(p), 1)
    return ([p.count(a) / n for a in AA] + [len(p), sum(p.count(a) for a in "LIVFM") / n,
            sum(p.count(a) for a in "DE") / n, sum(p.count(a) for a in "KR") / n])


def phi_block(mats: list[np.ndarray], peps: list[str], dim: int) -> np.ndarray:
    """(n, 4*dim + 1) - the residue vectors at the four Phi positions, plus a fitted/not-fitted flag."""
    import nes_positional_features as npf

    out = np.zeros((len(mats), 4 * dim + 1), dtype=np.float32)
    for k, (m, pep) in enumerate(zip(mats, peps)):
        if m is None or len(m) == 0 or not pep:
            continue
        hit = npf.best_match(pep)
        if hit is None:
            continue
        _start, offsets, _sp = hit
        if max(offsets) >= len(m):
            continue
        out[k, :4 * dim] = np.concatenate([m[o] for o in offsets])
        out[k, -1] = 1.0
    return out


def read_mean(path: Path, train_idx: np.ndarray) -> dict[str, np.ndarray]:
    """{'ctx': (n, dim), 'pep': (n, dim)} for the training rows, in table order; a row the file does not
    hold, or holds as NaN, becomes zeros (never dropped - which rows are missing differs per model and
    dropping them would make the comparison a comparison of row sets)."""
    z = np.load(path)
    pos = {int(r): k for k, r in enumerate(z["row"])}
    got = {}
    for key in ("ctx", "pep"):
        M = np.zeros((len(train_idx), z[key].shape[1]), dtype=np.float32)
        for k, i in enumerate(train_idx):
            j = pos.get(int(i))
            if j is not None and not np.isnan(z[key][j]).any():
                M[k] = z[key][j]
        got[key] = M
    return got


def read_residues(path: Path, train_idx: np.ndarray) -> tuple[list[np.ndarray], int]:
    z = np.load(path)
    vecs, offsets = z["vecs"], z["offsets"]
    pos = {int(r): k for k, r in enumerate(z["row"])}
    dim = vecs.shape[1]
    mats = []
    for i in train_idx:
        j = pos.get(int(i))
        mats.append(None if j is None else vecs[offsets[j]:offsets[j + 1]])
    return mats, dim


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("embeddings", nargs="*", metavar="name=path",
                    help="mean-vector npz files from embed_nes_plm.py or embed_nes_esm.py")
    ap.add_argument("--residues", nargs="*", default=[], metavar="name=path",
                    help="per-residue npz files, for the Phi-anchored reading")
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--pca", type=int, default=50, help="components for a wide block (0 switches it off)")
    ap.add_argument("--pca-above", type=int, default=400, help="a block wider than this is reduced")
    ap.add_argument("--out", type=Path, help="write the table as CSV as well")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    train_idx = df.index[df["use_for_training"] == "True"].to_numpy()
    d = df.loc[train_idx].reset_index(drop=True)
    y = (d["label"] == "1").astype(int).values
    groups = d["split_group"].values
    peps = list(d["nes_peptide"])

    S = np.array([simple(p) for p in peps])
    rows = [("hand-made peptide features", "-", S.shape[1], *score(S, y, groups, args.repeats))]
    print(f"training rows {len(y)} (1: {y.sum()}, 0: {(1 - y).sum()}), "
          f"split groups {len(set(groups))}, {args.repeats} fold assignments\n", flush=True)

    def add(name, reading, X):
        m, s = score(X, y, groups, args.repeats, args.pca, args.pca_above)
        rows.append((name, reading, X.shape[1], m, s))
        print(f"  {name:14s} {reading:16s} dim {X.shape[1]:5d}   {m:.3f} +/-{s:.3f}", flush=True)

    for spec in args.embeddings:
        name, _, path = spec.partition("=")
        got = read_mean(Path(path), train_idx)
        print(f"{name}:", flush=True)
        for key in ("ctx", "pep"):
            add(name, key, got[key])
        add(name, "ctx + hand-made", np.hstack([S, got["ctx"]]))

    for spec in args.residues:
        name, _, path = spec.partition("=")
        mats, dim = read_residues(Path(path), train_idx)
        P = phi_block(mats, peps, dim)
        fitted = int(P[:, -1].sum())
        print(f"{name} per residue ({fitted}/{len(y)} rows fit the consensus):", flush=True)
        add(name, "phi positions", P)
        add(name, "phi + hand-made", np.hstack([S, P]))

    print(f"\n{'model':14s} {'reading':16s} {'dim':>5s}   AUC (mean +/- sd)")
    for name, reading, dim, m, s in rows:
        print(f"{name:14s} {reading:16s} {dim:5d}   {m:.3f} +/-{s:.3f}")
    if args.out:
        pd.DataFrame(rows, columns=["model", "reading", "dim", "auc_mean", "auc_sd"]).to_csv(args.out,
                                                                                             index=False)
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
