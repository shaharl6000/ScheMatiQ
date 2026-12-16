"""Shared loader: the adopted 439-column stack over the 648-row table."""
import sys
from pathlib import Path
import numpy as np, pandas as pd
sys.path.insert(0, str(Path(__file__).resolve().parent))
import train_nes_tree as T
import os as _os
# The 648-row augmented table and its feature files live in a work directory, not in the repo.
# Point NES_WORK at it (it holds nes_aug_v2.csv, nes_aug_v2_aaindex.csv,
# nes_aug_v2_esm_esm2_t6_8M_UR50D.npz, nes_aug_v2_accessibility.csv); defaults to the cwd.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
NAN = float('nan')

def load():
    T.MODEL = 'ens'
    df = pd.read_csv(S + 'nes_aug_v2.csv', dtype=str).fillna('')
    t = df[df['use_for_training'] == 'True'].copy()
    feat = T.build_features(t)
    aai = pd.read_csv(S + 'nes_aug_v2_aaindex.csv', dtype=str).fillna('')
    A = aai.loc[t.index, [c for c in aai.columns if c.startswith('aai_')]].apply(pd.to_numeric, errors='coerce')
    z = np.load(S + 'nes_aug_v2_esm_esm2_t6_8M_UR50D.npz')
    pos = {int(r): k for k, r in enumerate(z['row'])}
    ctx = np.full((len(t), z['ctx'].shape[1]), NAN)
    for k, i in enumerate(t.index):
        j = pos.get(int(i))
        if j is not None:
            ctx[k] = z['ctx'][j]
    acc = pd.read_csv(S + 'nes_aug_v2_accessibility.csv', dtype=str).fillna('')
    ACC = acc.loc[t.index, list(T.ACCESSIBILITY_COLS)].apply(pd.to_numeric, errors='coerce')
    X = np.hstack([feat.to_numpy(float), A.to_numpy(float), ctx, ACC.to_numpy(float)])
    y = (t['label'] == '1').astype(int).to_numpy()
    return T, t, X, y, t['split_group'].to_numpy()
