"""A high-reliability subset, built from criteria that are independent of the model and of each other:
NESdb confirms the same NES by sequence, UniProt confirms the residues sit where the row says they do, and
the paper's own cells carry CRM1 evidence tied to the segment plus an export experiment."""
import pandas as pd
import os as _os
# The 648-row augmented table and its feature files live in a work directory, not in the repo.
# Point NES_WORK at it (it holds nes_aug_v2.csv, nes_aug_v2_aaindex.csv,
# nes_aug_v2_esm_esm2_t6_8M_UR50D.npz, nes_aug_v2_accessibility.csv); defaults to the cwd.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
D = _os.environ.get('NES_DATA', _os.path.expanduser('~/Downloads')).rstrip('/') + '/'
t = pd.read_csv(S + 'nes_aug_v2.csv', dtype=str).fillna('')
m = pd.read_csv(D + 'nes_merged_2026-12-13.csv', dtype=str).fillna('')
cmp_ = pd.read_csv(S + 'nesdb_regex/nes_merged_2026-12-13_vs_nesdb.csv', dtype=str).fillna('')
KEY = ['Source Document', 'Observation Unit']
cols = ['Crm1 Dependence Of This Nes', 'Reporter Sufficiency Test', 'Mutations In Nes Blocking Export',
        'Experimentally Validated Nes Sequence', 'Nes Verdict', 'Nesdb Classification']
j = t.merge(m[KEY + cols].drop_duplicates(KEY), on=KEY, how='left') \
     .merge(cmp_[KEY + ['NES Match', 'UniProt Check', 'Match']].drop_duplicates(KEY), on=KEY, how='left')
j.index = t.index
j = j.fillna('')
tr = j['use_for_training'] == 'True'
L = pd.to_numeric(j['nes_length'], errors='coerce')
ok_len = L.between(8, 25)
nesdb_seq = j['NES Match'].str.startswith('sequence:')
verified = j['UniProt Check'].eq('peptide at the stated residues')
crm1 = j['Crm1 Dependence Of This Nes'].ne('')
rep = j['Reporter Sufficiency Test'].str.strip().str.lower().str.startswith(('exported', 'partially exported'))
mut = j['Mutations In Nes Blocking Export'].ne('')
POS = {'NES - mutation only', 'NES - reporter', 'NES - reporter and mutation'}
kind = j['Nes Verdict'].str.split(' - ').str[0].str.strip()
notexp = j['Reporter Sufficiency Test'].str.strip().str.lower().str.startswith('did not export')

gold_pos = tr & j['label'].eq('1') & ok_len & nesdb_seq & verified & crm1 & (rep | mut) & j['Nesdb Classification'].isin(POS)
both_ev = gold_pos & rep & mut
gold_neg = tr & j['label'].eq('0') & ok_len & verified & (notexp | kind.eq('Proven not NES'))
print('criteria, one at a time, over the 648 trainable rows:')
for nm, c in [('NESdb confirms the same NES by sequence', nesdb_seq), ('UniProt: peptide at the stated residues', verified),
              ('CRM1 evidence tied to the segment', crm1), ('reporter result', rep),
              ('mutation blocks export', mut), ('length 8-25', ok_len)]:
    print(f'  {nm:<44} {int((tr & c).sum()):>4}')
print(f'\nGOLD POSITIVES (all of them together): {int(gold_pos.sum())}'
      f'   of which both reporter AND mutation: {int(both_ev.sum())}')
print(f'GOLD NEGATIVES (segment tested and did not export, residues verified): {int(gold_neg.sum())}')
g = j[gold_pos]
print(f'\n  gold positives span {g["split_group"].nunique()} split groups, {g["uniprot_accession"].nunique()} proteins; '
      f'median length {pd.to_numeric(g["nes_length"]).median():.0f}')
print('  first 12:')
for _, r in g.head(12).iterrows():
    print(f"    {str(r['Full Name'])[:24]:<24} {r['nes_peptide']:<20} {r['Nesdb Classification'][:24]:<24} "
          f"{r['Crm1 Dependence Of This Nes'][:22]}")
n = j[gold_neg]
print(f'\n  gold negatives: {n["split_group"].nunique()} groups, {n["uniprot_accession"].nunique()} proteins')
for _, r in n.head(12).iterrows():
    print(f"    {str(r['Full Name'])[:24]:<24} {r['nes_peptide']:<20} {kind[r.name][:18]:<18} "
          f"{r['Reporter Sufficiency Test'][:26]}")
j.assign(gold_pos=gold_pos, gold_neg=gold_neg, both_ev=both_ev).to_csv(S + 'gold_set.csv', index=False, encoding='utf-8-sig')
print('\nwrote gold_set.csv')
