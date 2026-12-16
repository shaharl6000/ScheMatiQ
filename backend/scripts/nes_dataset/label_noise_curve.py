"""How much label noise does it take to drag this model down, and what that says about the suspicion that
0.70 IS noise. One set of fits per (noise level, repeat); two readings of it:
  * trained noisy, scored against the CLEAN labels - what noise costs the model
  * trained noisy, scored against the NOISY labels - the world we would be in if our labels were that bad
"""
import numpy as np
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.metrics import roc_auc_score
from augmented_stack import load, S
T, t, X, y, g = load()
rng = np.random.default_rng(0)
LEVELS = [0.0, 0.05, 0.10, 0.20, 0.30]
REPS = 3
print(f'{len(t)} rows, {int(y.sum())} positive. ens on the full 439-column stack, 4 grouped folds.\n')
print(f"  {'flipped':>8}  {'scored on clean labels':>24}  {'scored on the noisy labels':>28}")
rows = []
for eps in LEVELS:
    clean, noisy = [], []
    for rep in range(REPS):
        yn = y.copy()
        if eps > 0:
            k = int(round(eps * len(y)))
            flip = rng.choice(len(y), size=k, replace=False)
            yn[flip] = 1 - yn[flip]
        p = np.full(len(y), float('nan'))
        sk = StratifiedGroupKFold(n_splits=4, shuffle=True, random_state=rep)
        for tr, te in sk.split(X, yn, g):
            m = T._model().fit(X[tr], yn[tr])
            p[te] = m.predict_proba(X[te])[:, 1]
        clean.append(roc_auc_score(y, p))
        noisy.append(roc_auc_score(yn, p))
    c, n = np.array(clean), np.array(noisy)
    rows.append((eps, c.mean(), c.std(), n.mean(), n.std()))
    print(f'  {eps:>7.0%}   {c.mean():>14.3f} +/- {c.std():.3f}   {n.mean():>18.3f} +/- {n.std():.3f}')
e = np.array([r[0] for r in rows]); obs = np.array([r[3] for r in rows])
print('\nwhat the slope implies:')
print(f'  30% flipped labels cost {rows[0][3] - rows[-1][3]:.3f} AUC as measured '
      f'({rows[0][3]:.3f} -> {rows[-1][3]:.3f})')
if rows[0][3] - rows[-1][3] > 0.001:
    need = (0.90 - 0.718) / ((rows[0][3] - rows[-1][3]) / 0.30)
    print(f'  for a TRUE AUC of 0.90 to show up as our 0.718, the flip rate would have to be '
          f'about {need:.0%}')
