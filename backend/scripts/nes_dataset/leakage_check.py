"""Does any ScheMatiQ column give the label away? Steps 1-4 (+ label-shuffle sanity check).
All scores are out-of-fold ROC AUC with GroupKFold by split_group (NESs of one protein and similar NESs never on both sides)."""
import re
import sys

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import GroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.stdout.reconfigure(encoding="utf-8")
df = pd.read_csv(sys.argv[1], dtype=str).fillna("")
df = df[df["use_for_training"] == "True"].reset_index(drop=True)
y = (df["label"] == "1").astype(int).values
groups = df["split_group"].values
print(f"training rows {len(df)}  positives {y.sum()}  negatives {(1 - y).sum()}  split groups {len(set(groups))}\n")

TEXT_COLS = ["Full Name", "Alternative Names", "Organism", "Nes Peptide Sequence",
             "Nes Coordinates", "Distance To N Terminus", "Distance To C Terminus", "Protein Size  Kda ",
             "Nes Class", "Charged Residues Near Nes", "Phosphorylation Sites", "Nls In The Same Protein",
             "Nearby Nes Candidate Within 6 Residues", "Disorder Propensity",
             "Secondary Structure Of Export Signal", "Nes Buried In Protein Structure",
             "Evolutionary Conservation Of Nes", "Crm1 Binding Affinity", "Similarity To Other Ness",
             "Other Residues Important For Export"]
TEXT_COLS = [c for c in TEXT_COLS if c in df]
EMPTY = re.compile(r"^\s*(|not reported|none|n/?a|unknown)\s*$", re.I)
filled = pd.DataFrame({c: (~df[c].str.match(EMPTY)).astype(int) for c in TEXT_COLS})
gkf = GroupKFold(n_splits=5)


def oof(model, X, yy=y):
    p = np.zeros(len(yy))
    for tr, te in gkf.split(X, yy, groups):
        model.fit(X[tr] if not isinstance(X, pd.Series) else X.iloc[tr], yy[tr])
        p[te] = model.predict_proba(X[te] if not isinstance(X, pd.Series) else X.iloc[te])[:, 1]
    return roc_auc_score(yy, p)


# ---- 1. filled / empty only
lr = make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, C=0.5))
print(f"1. Model on filled/empty of all {len(TEXT_COLS)} columns:  AUC {oof(lr, filled.values):.2f}")
shuf = np.random.default_rng(0).permutation(y)
print(f"   same, labels shuffled (should be ~0.5):        AUC {oof(lr, filled.values, shuf):.2f}\n")

# ---- 2 + 3. per column: filled/empty alone, text content (all rows), text content (filled rows only)
print("2-3. Per column                               filled% 1/0   AUC filled   AUC text   AUC text (filled rows only)")
rows = []
for c in TEXT_COLS:
    f = filled[c].values
    auc_f = roc_auc_score(y, f) if 0 < f.sum() < len(f) else 0.5
    tf = make_pipeline(TfidfVectorizer(analyzer="char_wb", ngram_range=(2, 4), min_df=2, sublinear_tf=True),
                       LogisticRegression(max_iter=2000, C=1.0))
    txt = df[c].where(f == 1, "EMPTY")
    try:
        auc_t = oof(tf, txt)
    except ValueError:
        auc_t = float("nan")
    m = f == 1
    auc_tf = float("nan")
    if m.sum() > 40 and 5 < y[m].sum() < m.sum() - 5:
        sub, ys, gs = df.loc[m, c].reset_index(drop=True), y[m], groups[m]
        p = np.zeros(len(ys))
        for tr, te in GroupKFold(n_splits=5).split(sub, ys, gs):
            tf.fit(sub.iloc[tr], ys[tr])
            p[te] = tf.predict_proba(sub.iloc[te])[:, 1]
        auc_tf = roc_auc_score(ys, p)
    rows.append((c, f[y == 1].mean(), f[y == 0].mean(), auc_f, auc_t, auc_tf, m.sum()))
for c, a, b, af, at, atf, n in sorted(rows, key=lambda r: -max(abs(r[3] - .5), abs(r[4] - .5))):
    print(f"   {c[:42]:42s} {a:4.0%}/{b:4.0%}     {af:.2f}        {at:.2f}       "
          + (f"{atf:.2f}  (n={n})" if atf == atf else "  -"))

# ---- 4. sequence-only baseline (from the ScheMatiQ peptide and its place in the protein)
AA = "ACDEFGHIKLMNPQRSTVWY"
PHI = "[LIVFM]"
CLASSES = {"1a": "{p}.{{3}}{p}.{{2}}{p}.{p}", "1b": "{p}.{{2}}{p}.{{2}}{p}.{p}", "1c": "{p}.{{3}}{p}.{{3}}{p}.{p}",
           "1d": "{p}.{{2}}{p}.{{3}}{p}.{p}", "2": "{p}.{p}.{{2}}{p}.{p}", "3": "{p}.{{2}}{p}.{{3}}{p}.{{2}}{p}"}
CRE = {k: re.compile("(?=" + v.format(p=PHI) + ")") for k, v in CLASSES.items()}


def pep_feats(p):
    n = max(len(p), 1)
    f = [p.count(a) / n for a in AA]
    f += [len(p), sum(p.count(a) for a in "LIVFM") / n, sum(p.count(a) for a in "DE") / n,
          sum(p.count(a) for a in "KR") / n, p.count("P") / n]
    f += [int(bool(r.search(p))) for r in CRE.values()]
    return f


P = np.array([pep_feats(p) for p in df["nes_peptide"]])
num = lambda c: pd.to_numeric(df[c], errors="coerce")
plen = df["protein_sequence"].str.len().replace(0, np.nan)
ctx = np.column_stack([num("dist_to_n_terminus"), num("dist_to_c_terminus"), plen,
                       num("dist_to_n_terminus") / plen])
ctx_f = np.nan_to_num(ctx, nan=-1)
lr2 = make_pipeline(StandardScaler(), LogisticRegression(max_iter=3000, C=0.3))
print(f"\n4. Sequence-only baseline")
print(f"   peptide (composition, length, charge, consensus class):  AUC {oof(lr2, P):.2f}")
print(f"   + position in the protein (distances, length):          AUC {oof(lr2, np.hstack([P, ctx_f])):.2f}")
print(f"   same, labels shuffled (should be ~0.5):                  AUC {oof(lr2, np.hstack([P, ctx_f]), shuf):.2f}")

# ---- 5. AAindex embedding of the NES (embed_nes_aaindex.py)
aai = [c for c in df.columns if c.startswith("aai_")]
if aai:
    A = df[aai].apply(pd.to_numeric, errors="coerce")
    has = A.notna().all(axis=1).values
    A = A.fillna(0).values
    print()
    print(f"5. AAindex embedding of the NES ({len(aai)} columns; {has.sum()} of {len(df)} rows have a peptide)")
    print(f"   AAindex embedding alone:                                 AUC {oof(lr2, A):.2f}")
    print(f"   AAindex + position in the protein:                       AUC {oof(lr2, np.hstack([A, ctx_f])):.2f}")
    print(f"   AAindex + position + filled/empty of ScheMatiQ columns:  AUC {oof(lr2, np.hstack([A, ctx_f, filled.values])):.2f}")
    print(f"   same as line 2, labels shuffled (should be ~0.5):        AUC {oof(lr2, np.hstack([A, ctx_f]), shuf):.2f}")
