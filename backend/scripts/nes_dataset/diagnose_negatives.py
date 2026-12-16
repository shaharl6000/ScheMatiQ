"""Is the gold-negative gain removed label noise, or easier negatives?

Reads the out-of-fold score vector saved by measure_gold_standard_set.py and splits the ordinary
negatives by WHY they failed the gold bar (the `UniProt Check` column). If the gain were cleaned
labels, the unverifiable negatives would be the ones scoring like positives; if it is difficulty,
the verified-but-ordinary ones score highest. README 4h, step 4.
"""
import os as _os
import numpy as np, pandas as pd

# See augmented_stack.py: NES_WORK points at the work directory. It must also hold gold_set.csv and
# oof_pred.npy, both written by measure_gold_standard_set.py.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'

t = pd.read_csv(S + 'nes_aug_v2.csv')
t = t[t['use_for_training'].astype(str) == 'True'].reset_index(drop=True)
gs = pd.read_csv(S + 'gold_set.csv')
gs = gs[gs['use_for_training'].astype(str) == 'True'].reset_index(drop=True)
assert len(gs) == len(t), (len(gs), len(t))

p = np.load(S + 'oof_pred.npy')
if p.ndim > 1:
    p = p.mean(axis=0)
y = (t['label'] == 1).values
pos_med = np.median(p[y])
gn = (gs['gold_neg'].astype(str) == 'True').values
on = (~y) & (~gn)

print(f'rows {len(t)}  positives {y.sum()}  gold_neg {gn.sum()}  ordinary_neg {on.sum()}')
print(f'median  positives {pos_med:.3f}   gold neg {np.median(p[gn]):.3f}   ordinary neg {np.median(p[on]):.3f}')
print(f'above the positive median: gold neg {100 * (p[gn] > pos_med).mean():.0f}%'
      f'   ordinary neg {100 * (p[on] > pos_med).mean():.0f}%')

c = 'UniProt Check'
reason = gs[c].fillna('(blank)')
print('\nordinary negatives by', c)
for v in sorted(reason[on].unique()):
    m = on & (reason == v).values
    print(f'  {v[:42]:44s} n={m.sum():3d}  median {np.median(p[m]):.3f}'
          f'  above pos median {100 * (p[m] > pos_med).mean():3.0f}%')
