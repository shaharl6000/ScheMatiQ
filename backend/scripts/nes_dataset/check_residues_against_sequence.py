"""Does each row's peptide sit where the row says it does, in the sequence WE hold?

Written to audit the `UniProt Check` column used as a gold-set criterion by build_gold_standard_set.py.
That column comes from compare_with_nesdb_regex_merged.py, which only runs the check on a row matched to a
NESdb entry and reads NESdb's copy of the protein - so an empty cell means "never checked", not
"uncheckable". This script asks the same question of every row against the `protein_sequence` column the
predictor table already carries, and cross-tabs the two answers. README 4h, the correction.
"""
import os as _os
import pandas as pd

# See augmented_stack.py: NES_WORK points at the work directory, which must also hold gold_set.csv.
S = _os.environ.get('NES_WORK', '.').rstrip('/') + '/'
TOLERANCE = 2  # papers often count from after the initiator Met


def check(row) -> str:
    """One of six verdicts for this row's peptide against the sequence the table carries."""
    pep, seq = row['nes_peptide'], row['protein_sequence']
    if not seq:
        return 'no sequence in our table'
    if not pep:
        return 'no peptide'
    i = seq.find(pep)
    if i < 0:
        return 'peptide not in our sequence'
    stated = pd.to_numeric(row['nes_start'], errors='coerce')
    if stated != stated:
        return 'in the sequence, no coordinates'
    return ('at the stated residues' if abs(i + 1 - stated) <= TOLERANCE
            else f'elsewhere (offset {int(i + 1 - stated):+d})')


def main() -> None:
    gs = pd.read_csv(S + 'gold_set.csv', dtype=str).fillna('')
    gs = gs[gs['use_for_training'] == 'True'].reset_index(drop=True)
    gs['own check'] = gs.apply(check, axis=1)
    neg = gs[gs['label'] == '0']
    ordinary = neg[neg['gold_neg'] != 'True']

    def tally(label, frame):
        counts = frame['own check'].str.replace(r'elsewhere \(offset .*\)', 'elsewhere in the sequence',
                                                regex=True).value_counts()
        print(f'\n{label} ({len(frame)} rows)')
        for k, v in counts.items():
            print(f'  {k:<36} {v:>4}')

    tally('all negatives, checked against our own protein_sequence', neg)
    tally('the ordinary (non-gold) negatives only', ordinary)

    print('\nwhy a row has no NESdb-based verdict:')
    blank = ordinary[ordinary['UniProt Check'] == '']
    print(blank['Match'].value_counts().to_string())
    print(f"  of those {len(blank)}: {(blank['protein_sequence'] != '').sum()} do carry a protein sequence "
          f"here, {(blank['uniprot_accession'] != '').sum()} an accession")

    print('\nthe NESdb-based verdict against ours, ordinary negatives:')
    print(pd.crosstab(ordinary['UniProt Check'].replace('', '(never ran)').str[:34],
                      ordinary['own check'].str.replace(r'elsewhere \(offset .*\)', 'elsewhere',
                                                        regex=True)).to_string())


if __name__ == '__main__':
    main()
