# Building the NES predictor dataset

Turns a ScheMatiQ NES table into a labelled training table, embeds each NES, and checks that no column
gives the label away. Everything about the NES comes from ScheMatiQ; from UniProt only the protein's
accession and its sequence are taken.

Run with the project venv (`.venv/Scripts/python`) from the repository root.

## 1. The table

```
python backend/scripts/nes_dataset/build_nes_predictor_table.py <ScheMatiQ table CSV> \
    --out <predictor table CSV> --offline \
    --mmseqs "C:/Users/hila amiaz/tools/mmseqs/bin/mmseqs.exe"
```

`--offline` uses only `nes_predictor_cache.json` beside the input table (UniProt answers from earlier runs);
leave it out for a table with proteins that are not in the cache yet. Without `--mmseqs`, `cluster_id` falls
back to the accession, and homologs from different species are no longer kept together.

**Train / test.** `split_group` joins the rows of one protein, of one MMseqs2 cluster (orthologs, paralogs),
and rows whose NES peptides are at least 70% identical. `split` is the fixed held-out set: whole split groups
go to `test` until it holds about `--test-frac` (default 0.2) of the training rows, with the same share of 1s
as train; `--seed` (default 0) fixes which. So no protein, homolog or near-identical NES of a test row is in
train. Fit and tune only on `split == "train"` (cross-validate there grouped by `split_group`), and score
`test` once at the end. On the 2026-12-09 table: 404 train rows (286 / 118) and 100 test rows (71 / 29),
largest split group 10 rows.

Labels, dedupe (one row per NES, a negative that is the positive NES mutated is dropped) and which ScheMatiQ
columns are kept are all in this script's docstring.

## 2. Embeddings of the NES

```
python backend/scripts/nes_dataset/embed_nes_aaindex.py <predictor table CSV>
python backend/scripts/nes_dataset/embed_nes_esm.py <predictor table CSV> \
    --model facebook/esm2_t6_8M_UR50D --training-only --threads 4
```

AAindex writes `<table>_aaindex.csv` (56 columns beside the table); ESM-2 writes `<table>_esm_<model>.npz`
with two vectors per row: the NES read inside its protein (`ctx`) and the peptide alone (`pep`).
`resources/aaindex1` is the AAindex1 database, from <https://www.genome.jp/ftp/db/community/aaindex/>.

## 3. Structural accessibility of each segment

```
python backend/scripts/nes_dataset/nes_accessibility.py <predictor table CSV> \
    --out <accessibility CSV> --models-dir ~/.cache/alphafold
python backend/scripts/nes_dataset/analyse_nes_accessibility.py <accessibility CSV> \
    --source <ScheMatiQ export CSV>
```

`nes_accessibility.py` measures every segment on its protein's AlphaFold model: pLDDT, relative solvent
accessibility, the accessibility of the Phi side chains alone (what CRM1 actually has to reach), a
sequence-separated contact number, and a geometric helix call. SASA is Shrake-Rupley, implemented in the
script, so no DSSP binary and no Biopython are needed. Models are cached one JSON per accession under
`--models-dir`, so a second run and the analysis need no network; `--offline` uses only that cache. A
segment is located by matching its peptide in the model's own sequence, never by the paper's
coordinates, which are numbered from whichever isoform the paper used.

`analyse_nes_accessibility.py` tests whether accessibility separates functional from non-functional
segments: first against the papers' own buried/exposed statements (calibration), then over the whole
corpus, then paired within each protein of the "paradox set" - proteins where a mutation inside the
annotated NES abolished export and that carry another NES-like motif elsewhere. It ends with the cost
of the filter: for each threshold, the presumed negatives it drops and the confirmed positives it drops
with them. Burial and disorder are nearly the same axis, so every test is also run over the ordered
segments alone (`--ordered-plddt`, default 70); only that run says anything beyond "folded regions are
less accessible".

## 4. The protein-level validation set (Kirli et al. 2015) - a separate score

An independent second measure, reported beside the held-out test AUC and **never pooled with it**. The
test split asks whether the model can tell a working NES from a tested segment that failed; this asks
whether, given a whole protein and nothing else, it ranks CRM1 binders above non-binders - the question
a proteome scan actually faces.

```
# the paper's supplementary archive (supp3 is the HeLa affinity table)
curl -o supp.zip "https://www.ebi.ac.uk/europepmc/webservices/rest/PMC4764573/supplementaryFiles"

python backend/scripts/nes_dataset/build_kirli_eval_set.py <elife-11466-supp3.xlsx> \
    --out kirli_hela_protein_eval.csv \
    --training-table <predictor table CSV> \
    --mmseqs "C:/Users/hila amiaz/tools/mmseqs/bin/mmseqs.exe"

python backend/scripts/nes_dataset/evaluate_protein_level.py kirli_hela_protein_eval.csv \
    --emit-windows windows.csv            # step 1: score these with your model
python backend/scripts/nes_dataset/evaluate_protein_level.py kirli_hela_protein_eval.csv \
    --scores scores.csv --out per_protein.csv   # step 2: the report
```

Kirli et al. ran CRM1+RanGTP affinity chromatography on a HeLa extract with SILAC quantitation, so the
readout is "did CRM1 hold this protein in a RanGTP-dependent way" - a binding assay, not a localization
assay. Positives are their `Cargo A` (543 proteins); negatives are their `Non-binder` (880), which is
defined as zero enrichment **and** abundant enough in the input for that zero to be a measurement rather
than a failure to detect. `Ambiguous` and `Low Abundant Cargo` are dropped, not treated as negative.
Also dropped: membrane / ER / mitochondrial proteins (a TM helix reads as NES-like but never meets
nuclear CRM1), nucleoporins and transport receptors (they bind CRM1 through interfaces that are not
NESs), non-binders with a CRM1 interaction reported in the literature, and every protein in the same
MMseqs cluster as a protein of the training table. On the 2026-11-30 table that leaves **465 binders vs
767 non-binders**, with 90 proteins removed as training homologs.

Nothing here carries a window-level label, so nothing here may enter the labelled table: one measurement
per protein would otherwise label hundreds of windows, and a per-window loss would just learn which
proteins are abundant in a HeLa lysate.

**The confound this set has, and the guard against it.** The binders' median length is 539 aa and the
non-binders' is 320 aa, and a max-over-windows score rises with the number of windows. Sequence length
alone gives ROC AUC 0.697 here, and amino-acid composition alone 0.757. `evaluate_protein_level.py`
therefore prints those model-free baselines, names the highest as "the bar to beat", and repeats every
AUC within each length quartile. It also reports four aggregates: `max` and `top5_mean` carry the length
confound, while `max_minus_median` and `max_z` ask whether the protein has a standout segment rather
than whether it is long. A loose NES-consensus baseline reaches only 0.54 overall and 0.39-0.49 within
length quartiles, so the set is hard and a motif alone does not solve it.

Read any result with two sentences attached: some `Cargo A` positives ride out in a complex and carry no
NES of their own, so the AUC is pessimistic; and a non-binder is strong evidence against an accessible
NES, not proof against a cryptic one.

Tests: `backend/tests/test_kirli_eval_set.py`.

## 5. Checks

```
python backend/scripts/nes_dataset/leakage_check.py <predictor table CSV with the aaindex columns>
python backend/scripts/nes_dataset/compare_embeddings.py <predictor table CSV>
python backend/scripts/nes_dataset/esm_protein_control.py <predictor table CSV> [model]
python backend/scripts/nes_dataset/score_control.py <predictor table CSV> [model short name]
```

- `leakage_check.py`: can a model tell the label from which cells are filled, or from a single column?
- `compare_embeddings.py`: out-of-fold ROC AUC of every representation, grouped by `split_group`.
- `esm_protein_control.py` + `score_control.py`: the control that the ESM gain comes from the NES in its
  context and not from the protein's identity (it embeds the whole protein, and a random stretch of the
  same length from the same protein).

Tests: `backend/tests/test_build_nes_predictor_table.py` (`cd backend && ../.venv/Scripts/python -m pytest
tests/test_build_nes_predictor_table.py`).
