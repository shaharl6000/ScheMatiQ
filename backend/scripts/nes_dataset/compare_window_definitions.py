"""Four definitions of the window the model sees, same rows, same labels, same folds. Accessibility is
unchanged (it keys off the coordinates, which none of these arms touch), so only the peptide-derived
blocks are rebuilt."""
import sys
from pathlib import Path
import numpy as np, pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import train_nes_tree as T
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.metrics import roc_auc_score
T.MODEL = 'ens'
import os as _os
# The 648-row augmented table and its feature files live in a work directory, not in the repo.
# Point NES_WORK at it (it holds nes_aug_v2.csv, nes_aug_v2_aaindex.csv,
# nes_aug_v2_esm_esm2_t6_8M_UR50D.npz, nes_aug_v2_accessibility.csv); defaults to the cwd.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
NAN = float('nan')
ARMS = [('A  the printed peptide (what we use now)', 'nes_aug_v2'),
        ('B  the coordinate window, always', 'nes_win_coords'),
        ("B' the coordinate window where it corroborates the peptide", 'nes_win_coords_corrob'),
        ('C  the printed peptide snapped to the protein sequence', 'nes_win_snapped')]
acc0 = pd.read_csv(S + 'nes_aug_v2_accessibility.csv', dtype=str).fillna('')
base = pd.read_csv(S + 'nes_aug_v2.csv', dtype=str).fillna('')
keep = base['use_for_training'] == 'True'
y = (base.loc[keep, 'label'] == '1').astype(int).to_numpy()
g = base.loc[keep, 'split_group'].to_numpy()
ACC = acc0.loc[base.index[keep], list(T.ACCESSIBILITY_COLS)].apply(pd.to_numeric, errors='coerce').to_numpy(float)
REPS = 3
folds = []
for rep in range(REPS):
    sk = StratifiedGroupKFold(n_splits=4, shuffle=True, random_state=rep)
    f = np.full(len(y), -1)
    for k, (_, te) in enumerate(sk.split(np.zeros(len(y)), y, g)):
        f[te] = k
    folds.append(f)
print(f'{len(y)} rows, {int(y.sum())} positive; ens, 439 columns, 3 fold assignments\n')
res = {}
for label, stem in ARMS:
    t = pd.read_csv(S + stem + '.csv', dtype=str).fillna('')
    t = t[t['use_for_training'] == 'True'].copy()
    feat = T.build_features(t)
    aai = pd.read_csv(S + stem + '_aaindex.csv', dtype=str).fillna('')
    A = aai.loc[t.index, [c for c in aai.columns if c.startswith('aai_')]].apply(pd.to_numeric, errors='coerce')
    z = np.load(S + stem + '_esm_esm2_t6_8M_UR50D.npz')
    pos = {int(r): k for k, r in enumerate(z['row'])}
    ctx = np.full((len(t), z['ctx'].shape[1]), NAN)
    for k, i in enumerate(t.index):
        j = pos.get(int(i))
        if j is not None:
            ctx[k] = z['ctx'][j]
    X = np.hstack([feat.to_numpy(float), A.to_numpy(float), ctx, ACC])
    aucs = []
    for f in folds:
        p = np.full(len(y), NAN)
        for k in range(4):
            te = f == k
            m = T._model().fit(X[~te], y[~te])
            p[te] = m.predict_proba(X[te])[:, 1]
        aucs.append(roc_auc_score(y, p))
    a = np.array(aucs)
    res[label] = a
    print(f'  {label:<58} AUC {a.mean():.3f} +/- {a.std():.3f}   per assignment {np.round(a, 3)}')
b = res[ARMS[0][0]]
print('\n  paired against the printed peptide:')
for label, _ in ARMS[1:]:
    d = res[label] - b
    print(f'    {label:<58} {d.mean():+.3f} +/- {d.std():.3f}  (better in {int((d > 0).sum())} of {REPS})')
