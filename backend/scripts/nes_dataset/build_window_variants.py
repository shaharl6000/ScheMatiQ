"""Two ways to define the window the model sees, against the one we use now:
  B  the coordinate window  - protein_sequence[start-1:end], the paper's residue numbers
  C  the snapped peptide    - the printed peptide moved onto its best-matching window in the protein,
                              which keeps the paper's boundaries and repairs transcription only
Neither touches a label, and dedupe is not re-run, so the only thing that changes is the residues."""
import re
import numpy as np, pandas as pd
import os as _os
# The 648-row augmented table and its feature files live in a work directory, not in the repo.
# Point NES_WORK at it (it holds nes_aug_v2.csv, nes_aug_v2_aaindex.csv,
# nes_aug_v2_esm_esm2_t6_8M_UR50D.npz, nes_aug_v2_accessibility.csv); defaults to the cwd.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
t = pd.read_csv(S + 'nes_aug_v2.csv', dtype=str).fillna('')
tr = t['use_for_training'] == 'True'
B = t.copy(); C = t.copy()
nb = nc = 0
cb = cc = []
changedB, changedC = [], []
for i in t.index[tr]:
    s = t.at[i, 'protein_sequence']
    p = t.at[i, 'nes_peptide']
    a, b = t.at[i, 'nes_start'], t.at[i, 'nes_end']
    if s and a and b:
        try:
            win = s[int(float(a)) - 1:int(float(b))]
        except ValueError:
            win = ''
        if 8 <= len(win) <= 25 and win != p:
            B.at[i, 'nes_peptide'] = win
            B.at[i, 'nes_length'] = str(len(win))
            nb += 1
            changedB.append((str(t.at[i, 'Full Name'])[:20], p, win))
    if s and p and p not in s and 8 <= len(p) <= 25:
        best, bi = 99, -1
        for k in range(len(s) - len(p) + 1):
            d = sum(1 for x, q in zip(s[k:k + len(p)], p) if x != q)
            if d < best:
                best, bi = d, k
        if 0 < best <= 2:
            C.at[i, 'nes_peptide'] = s[bi:bi + len(p)]
            nc += 1
            changedC.append((str(t.at[i, 'Full Name'])[:20], p, s[bi:bi + len(p)], best))
print(f'B - coordinate window: {nb} of {int(tr.sum())} trainable rows change')
for n, p, w in changedB[:6]:
    print(f'    {n:<20} {p[:24]:<24} -> {w[:24]}')
print(f'C - snapped peptide: {nc} rows change (1-2 letters each)')
for n, p, w, d in changedC[:6]:
    print(f'    {n:<20} {p[:24]:<24} -> {w[:24]}  ({d})')
B.to_csv(S + 'nes_win_coords.csv', index=False, encoding='utf-8-sig')
C.to_csv(S + 'nes_win_snapped.csv', index=False, encoding='utf-8-sig')
print('\nwrote nes_win_coords.csv and nes_win_snapped.csv')
