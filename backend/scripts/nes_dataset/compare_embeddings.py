"""Compare NES representations: simple peptide features, AAindex, ESM-2 (each size, with and without context).
Logistic regression; the regularization strength is chosen inside each training fold (nested), so the score
is not tuned on its own test fold. Split: StratifiedGroupKFold(5) by split_group, repeated 5 times with
different shuffles -> mean and spread of out-of-fold ROC AUC.

With --kirli-eval, the best representation that can be computed for an arbitrary peptide is then refit on
every training row and used to score every window of the Kirli HeLa proteins, and the protein-level report
is printed after the comparison. That score is a SEPARATE measure and is never pooled with the
out-of-fold AUCs above it: see build_kirli_eval_set.py and evaluate_protein_level.py. ESM-2 is left out of
it - embedding ~600k windows is a job for its own run, not a step at the end of this one.

Usage:
    python backend/scripts/nes_dataset/compare_embeddings.py <predictor table CSV> \
        [--kirli-eval kirli_hela_protein_eval.csv] [--kirli-lengths 12,15,18] [--kirli-stride 1]
"""
import argparse
import csv
import glob
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))

sys.stdout.reconfigure(encoding="utf-8")

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("table", help="predictor table CSV")
ap.add_argument("--kirli-eval", type=Path, help="output of build_kirli_eval_set.py; adds the separate "
                                                "protein-level score at the end of the run")
ap.add_argument("--kirli-lengths", default="12,15,18", help="window lengths to score (default 12,15,18)")
ap.add_argument("--kirli-stride", type=int, default=1)
ap.add_argument("--kirli-scores", type=Path, help="where to write the window scores "
                                                  "(default beside the eval set)")
args = ap.parse_args()

table = args.table
df = pd.read_csv(table, dtype=str).fillna("")
train_idx = df.index[df["use_for_training"] == "True"].to_numpy()
d = df.loc[train_idx].reset_index(drop=True)
y = (d["label"] == "1").astype(int).values
groups = d["split_group"].values
CS = [0.001, 0.01, 0.1, 1.0]


def fit_best(X, yy, gg, seed):
    inner = StratifiedGroupKFold(n_splits=3, shuffle=True, random_state=seed)
    best, best_c = -1, CS[0]
    for c in CS:
        p = np.zeros(len(yy))
        for tr, te in inner.split(X, yy, gg):
            m = make_pipeline(StandardScaler(), LogisticRegression(C=c, max_iter=3000)).fit(X[tr], yy[tr])
            p[te] = m.predict_proba(X[te])[:, 1]
        a = roc_auc_score(yy, p)
        if a > best:
            best, best_c = a, c
    return make_pipeline(StandardScaler(), LogisticRegression(C=best_c, max_iter=3000)).fit(X, yy)


def score(X, yy=y, repeats=5):
    aucs = []
    for seed in range(repeats):
        p = np.zeros(len(yy))
        for tr, te in StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=seed).split(X, yy, groups):
            p[te] = fit_best(X[tr], yy[tr], groups[tr], seed).predict_proba(X[te])[:, 1]
        aucs.append(roc_auc_score(yy, p))
    return np.mean(aucs), np.std(aucs)


AA = "ACDEFGHIKLMNPQRSTVWY"
PHI = "[LIVFM]"
CLASSES = ["{p}.{{3}}{p}.{{2}}{p}.{p}", "{p}.{{2}}{p}.{{2}}{p}.{p}", "{p}.{{3}}{p}.{{3}}{p}.{p}",
           "{p}.{{2}}{p}.{{3}}{p}.{p}", "{p}.{p}.{{2}}{p}.{p}", "{p}.{{2}}{p}.{{3}}{p}.{{2}}{p}"]
CRE = [re.compile("(?=" + v.format(p=PHI) + ")") for v in CLASSES]


def simple(p):
    n = max(len(p), 1)
    return [p.count(a) / n for a in AA] + [len(p), sum(p.count(a) for a in "LIVFM") / n,
            sum(p.count(a) for a in "DE") / n, sum(p.count(a) for a in "KR") / n] + [int(bool(r.search(p))) for r in CRE]


results = []
# window_capable: representations whose features come from the peptide alone, so the same model can score
# an arbitrary window of an arbitrary protein. {name: (training matrix, peptide -> feature vector)}.
window_capable: dict[str, tuple[np.ndarray, callable]] = {}

SIMPLE_NAME = "Simple peptide features (composition, charge, consensus)"
S = np.array([simple(p) for p in d["nes_peptide"]])
results.append((SIMPLE_NAME, 29, *score(S)))
window_capable[SIMPLE_NAME] = (S, simple)

aai_path = table.replace(".csv", "_aaindex.csv")
try:
    a = pd.read_csv(aai_path, dtype=str).fillna("").loc[train_idx]
    aai_cols = [c for c in a.columns if c.startswith("aai_")]
    A = a[aai_cols].apply(pd.to_numeric, errors="coerce").fillna(0).values
    results.append(("AAindex (56)", A.shape[1], *score(A)))
    # The PCA basis is a deterministic function of the AAindex1 file and the component count, so it can be
    # rebuilt here and will match the one the table was embedded with. 7 blocks of k columns: mean, std,
    # min, max and the three thirds' means.
    import embed_nes_aaindex as eai

    k = len(aai_cols) // len(eai.STATS + eai.THIRDS)
    if k and len(aai_cols) == k * 7:
        _ids, _matrix = eai.read_aaindex(eai.DEFAULT_AAINDEX)
        _code, _ = eai.residue_components(_matrix, k)
        if eai.column_names(k) == aai_cols:
            def aaindex_features(pep, code=_code, kk=k):
                v = eai.embed(pep, code, kk)
                return np.zeros(kk * 7) if v is None else v

            window_capable["AAindex (56)"] = (A, aaindex_features)
        else:
            print(f"! the {len(aai_cols)} aai_ columns are not the {k}-component set this script rebuilds; "
                  f"AAindex is compared but will not be used to score windows")
except FileNotFoundError:
    pass

for f in sorted(glob.glob(table.replace(".csv", "_esm_*.npz")), key=lambda s: int(re.search(r"_(\d+)M_", s).group(1))):
    z = np.load(f)
    assert (z["row"] == train_idx).all(), f"{f}: rows do not match the training rows"
    name = re.search(r"esm2_t\d+_(\d+M)", f).group(1)
    pep = z["pep"]
    ctx = np.where(z["has_ctx"][:, None], z["ctx"], pep)   # 14 rows without a sequence: the peptide vector
    results.append((f"ESM-2 {name}, NES alone", pep.shape[1], *score(pep)))
    results.append((f"ESM-2 {name}, NES in its protein", ctx.shape[1], *score(ctx)))

print(f"training rows {len(y)} (1: {y.sum()}, 0: {(1 - y).sum()}), split groups {len(set(groups))}\n")
print(f"{'representation':52s} {'dim':>5s}   AUC (mean ± sd over 5 repeats)")
for name, dim, m, s in results:
    print(f"{name:52s} {dim:5d}   {m:.3f} ± {s:.3f}")
shuf = np.random.default_rng(0).permutation(y)
best = max(results[2:] or results, key=lambda r: r[2])
print(f"\nsanity: simple features with shuffled labels  AUC {score(np.array([simple(p) for p in d['nes_peptide']]), shuf, 2)[0]:.3f}")


# ------------------------------------------------------------------ the separate protein-level score

def score_kirli(eval_path, scores_path, lengths, stride, chunk_proteins=200):
    """Refit the best window-computable representation on every training row, score every window of the
    Kirli proteins, and print the protein-level report. Windows are built and scored a few hundred
    proteins at a time and only their scores are kept, so memory stays flat over ~600k windows."""
    import evaluate_protein_level as ep

    measured = {r[0]: r[2] for r in results}
    usable = {n: v for n, v in window_capable.items() if n in measured}
    if not usable:
        print("\n! no representation here can be computed for an arbitrary window; "
              "the protein-level score was skipped")
        return
    name = max(usable, key=lambda n: measured[n])
    X, featurize = usable[name]
    print("\n" + "=" * 78)
    print(f"Refitting the best window-computable representation on all {len(y)} training rows:")
    print(f"  {name}   (out-of-fold AUC {measured[name]:.3f})")
    skipped = [n for n in measured if n not in window_capable]
    if skipped:
        print(f"  not usable for windows, so not considered here: {', '.join(sorted(skipped))}")
    model = fit_best(X, y, groups, seed=0)

    ev = ep.load_eval_set(eval_path)
    print(f"  scoring {len(ev)} proteins of {eval_path.name} at lengths {lengths}, stride {stride} ...",
          flush=True)
    scores_path.parent.mkdir(parents=True, exist_ok=True)
    total = 0
    with scores_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["accession", "start", "length", "score"])
        for lo in range(0, len(ev), chunk_proteins):
            rows, feats = [], []
            for acc, seq in zip(ev["accession"][lo:lo + chunk_proteins], ev["sequence"][lo:lo + chunk_proteins]):
                for L in lengths:
                    for s in range(0, len(seq) - L + 1, stride):
                        pep = seq[s:s + L]
                        rows.append((acc, s, L))
                        feats.append(featurize(pep))
            if not rows:
                continue
            p = model.predict_proba(np.asarray(feats, dtype=float))[:, 1]
            for (acc, s, L), sc in zip(rows, p):
                w.writerow([acc, s, L, f"{sc:.6f}"])
            total += len(rows)
            print(f"    {min(lo + chunk_proteins, len(ev))}/{len(ev)} proteins, {total} windows",
                  flush=True)
    print(f"  wrote {scores_path}")
    sc = pd.read_csv(scores_path)
    ep.report(ev, ep.aggregate_scores(sc, top_k=5), top_k=5,
              out=scores_path.with_name(scores_path.stem + "_per_protein.csv"))


if args.kirli_eval:
    if not args.kirli_eval.exists():
        sys.exit(f"no such file: {args.kirli_eval}")
    score_kirli(args.kirli_eval,
                args.kirli_scores or args.kirli_eval.with_name(args.kirli_eval.stem + "_window_scores.csv"),
                tuple(int(x) for x in args.kirli_lengths.split(",") if x.strip()),
                max(1, args.kirli_stride))
