"""Score every row out of fold once, then read the AUC off four subsets. The gold rows are never in their
own training folds, and no split group is on both sides."""
import numpy as np, pandas as pd
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.metrics import roc_auc_score
from augmented_stack import load, S
T, t, X, y, g = load()
gs = pd.read_csv(S + 'gold_set.csv', dtype=str).fillna('')
gs = gs[gs['use_for_training'] == 'True'].reset_index(drop=True)
assert len(gs) == len(t), (len(gs), len(t))
gs.index = t.index
gp = (gs['gold_pos'] == 'True').to_numpy()
gn = (gs['gold_neg'] == 'True').to_numpy()
both = (gs['both_ev'] == 'True').to_numpy()
print(f'{len(t)} rows: {int(gp.sum())} gold positives ({int(both.sum())} with reporter AND mutation), '
      f'{int(gn.sum())} gold negatives, {int((~gp & (y==1)).sum())} ordinary positives, '
      f'{int((~gn & (y==0)).sum())} ordinary negatives\n')


def auc(p, pm, nm, label, reps):
    out = []
    for rep in range(reps):
        a = pm & ~np.isnan(p[rep]); b = nm & ~np.isnan(p[rep])
        s = np.r_[p[rep][a], p[rep][b]]
        lab = np.r_[np.ones(a.sum()), np.zeros(b.sum())]
        out.append(roc_auc_score(lab, s))
    out = np.array(out)
    print(f'  {label:<48} {int(pm.sum()):>4}+ / {int(nm.sum()):>4}-   AUC {out.mean():.3f} +/- {out.std():.3f}')
    return out.mean()


REPS = 3
pred = []
for rep in range(REPS):
    p = np.full(len(y), float('nan'))
    sk = StratifiedGroupKFold(n_splits=4, shuffle=True, random_state=rep)
    for tr, te in sk.split(X, y, g):
        m = T._model().fit(X[tr], y[tr])
        p[te] = m.predict_proba(X[te])[:, 1]
    pred.append(p)
print('out-of-fold over the whole table, then sliced (3 fold assignments):')
a_all = auc(pred, y == 1, y == 0, 'everything (the number we quote)', REPS)
a_gg = auc(pred, gp, gn, 'GOLD positives vs GOLD negatives', REPS)
a_g2 = auc(pred, both, gn, 'reporter AND mutation vs GOLD negatives', REPS)
a_go = auc(pred, gp, (y == 0) & ~gn, 'gold positives vs ORDINARY negatives', REPS)
a_og = auc(pred, (y == 1) & ~gp, gn, 'ordinary positives vs GOLD negatives', REPS)
a_oo = auc(pred, (y == 1) & ~gp, (y == 0) & ~gn, 'ordinary vs ordinary', REPS)
print(f'\n  gold/gold minus everything: {a_gg - a_all:+.3f}')
print(f'  what moves it: swapping only the positives {a_go - a_oo:+.3f}, only the negatives {a_og - a_oo:+.3f}')
np.save(S + 'oof_pred.npy', np.array(pred))
