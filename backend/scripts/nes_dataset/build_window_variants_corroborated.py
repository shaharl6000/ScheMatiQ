"""B' and a guarded C.
B'  the coordinate window, but only where it overlaps the printed peptide - the two sources corroborate
    each other, so the paper's numbering is not imported blind.
C   the snapped peptide, refusing any change that turns an alanine back into the wild-type residue: those
    peptides are deliberate mutants and snapping them would erase the experiment."""
import numpy as np, pandas as pd
import os as _os
# The 648-row augmented table and its feature files live in a work directory, not in the repo.
# Point NES_WORK at it (it holds nes_aug_v2.csv, nes_aug_v2_aaindex.csv,
# nes_aug_v2_esm_esm2_t6_8M_UR50D.npz, nes_aug_v2_accessibility.csv); defaults to the cwd.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
t = pd.read_csv(S + 'nes_aug_v2.csv', dtype=str).fillna('')
tr = t['use_for_training'] == 'True'
Bp = t.copy(); C = t.copy()
nbp = nc = skipped = 0
ex_bp, ex_c, ex_skip = [], [], []
for i in t.index[tr]:
    s, p = t.at[i, 'protein_sequence'], t.at[i, 'nes_peptide']
    a, b = t.at[i, 'nes_start'], t.at[i, 'nes_end']
    if s and p and a and b:
        try:
            win = s[int(float(a)) - 1:int(float(b))]
        except ValueError:
            win = ''
        # corroborated: the window and the peptide share 6+ residues in a row, either way round
        shared = (p in win or win in p or
                  any(p[k:k+6] in win for k in range(max(1, len(p) - 5))))
        if win and 8 <= len(win) <= 25 and win != p and shared:
            Bp.at[i, 'nes_peptide'] = win
            Bp.at[i, 'nes_length'] = str(len(win))
            nbp += 1
            if len(ex_bp) < 5:
                ex_bp.append((str(t.at[i, 'Full Name'])[:20], p, win))
    if s and p and p not in s and 8 <= len(p) <= 25:
        best, bi = 99, -1
        for k in range(len(s) - len(p) + 1):
            d = sum(1 for x, q in zip(s[k:k + len(p)], p) if x != q)
            if d < best:
                best, bi = d, k
        if 0 < best <= 2:
            w = s[bi:bi + len(p)]
            restores_wt = any(x == 'A' and q != 'A' for x, q in zip(p, w))
            if restores_wt:
                skipped += 1
                if len(ex_skip) < 5:
                    ex_skip.append((str(t.at[i, 'Full Name'])[:20], p, w, t.at[i, 'label']))
                continue
            C.at[i, 'nes_peptide'] = w
            nc += 1
            if len(ex_c) < 5:
                ex_c.append((str(t.at[i, 'Full Name'])[:20], p, w, best))
print(f"B' - coordinate window where it corroborates the peptide: {nbp} rows change")
for n, p, w in ex_bp:
    print(f'    {n:<20} {p[:24]:<24} -> {w[:24]}')
print(f'C  - snapped peptide, mutant-safe: {nc} rows change, {skipped} refused as deliberate mutants')
for n, p, w, d in ex_c:
    print(f'    {n:<20} {p[:24]:<24} -> {w[:24]}  ({d})')
print('    refused (an alanine would have gone back to wild type):')
for n, p, w, lab in ex_skip:
    print(f'      label {lab}  {n:<20} {p[:24]:<24} -> {w[:24]}')
Bp.to_csv(S + 'nes_win_coords_corrob.csv', index=False, encoding='utf-8-sig')
C.to_csv(S + 'nes_win_snapped.csv', index=False, encoding='utf-8-sig')
print("\nwrote nes_win_coords_corrob.csv and rewrote nes_win_snapped.csv")
