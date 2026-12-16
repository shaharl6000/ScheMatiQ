# Building the NES predictor dataset

Turns a ScheMatiQ NES table into a labelled training table, embeds each NES, and checks that no column
gives the label away. Everything about the NES comes from ScheMatiQ; from UniProt only the protein's
accession and its sequence are taken.

Run with the project venv (`.venv/Scripts/python`) from the repository root. These are offline research
scripts, so their extra dependencies are not in `backend/requirements.txt`: `pip install scikit-learn
xgboost` (and `torch` + `transformers`, already there, for the ESM embeddings).

## 0. Merging two exports

Two extraction runs over much the same papers do not produce the same rows, so the union of two exports
holds far more experiments than either. Run this before building the table:

```
python backend/scripts/nes_dataset/merge_nes_tables.py OLD.csv NEW.csv \
    --prefer-labelled --out merged.csv
```

The dedupe key is one paper's statement about one segment of one protein (source document + protein +
peptide, falling back to coordinates then observation unit). Cells are never blended: a merged row is a
row one run really wrote. On a shared key the later table's row wins - except, with `--prefer-labelled`,
when the later row carries **no** label and the earlier one does, since a cell the later run left empty is
usually an extraction miss and taking its row would discard an experiment that was read correctly once.
That exception itself has an exception: a later row whose `Source Of Nes Boundaries` names a prediction
tool, or whose class is `Predicted only`, wins anyway, because such a segment may never enter training
whatever the experiment showed.

On the 12-09 and 12-10 exports (1574 and 1622 rows, 708 and 728 labelled): **2618 merged rows with 1153
labelled (832 / 321)**, a 58% gain in labelled rows over either export. Only 555 keys were shared, and of
the 265 keys labelled in both, 263 agreed - so a row only one run found is a missing experiment, not noise.
`--prefer-labelled` rescues 18 labels plain "later wins" loses and refuses 9 on the prediction-tool rule.

Two things it prints and does not fix. **Opposite labels**: 3 segments that one run calls a proven NES
and the other calls proven not an NES - Huntingtin `IIISLARLPL`, PKC-zeta `GLGLQDFDLI`, and HTLV-1 bZIP
`LLVEELVDGLLSL`, which prints twice because one export holds both a positive and a negative row for it.
The later row wins, but one run misread the paper and only the paper settles it.
**Nested peptides**: 130 pairs where one peptide contains the other - the same NES with different
boundaries. Both rows survive; `add_split_groups` puts each pair in one split_group so they cannot
straddle the split, but they do count twice in training.

Tests: `backend/tests/test_merge_nes_tables.py`.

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
rows whose NES peptides are at least 70% identical, and - since 2026-12-13 - rows whose **protein
sequences** share an ungapped stretch of 20 residues at 90% identity (`--local-window`, `--local-identity`;
0 switches it off). That fourth rule exists because the first three missed real homologs: MMseqs clusters
at 30% identity over 80% coverage, so an ortholog whose alignment covers too little of either protein gets
a singleton cluster, and the peptide rule only ever compares the annotated NESs to each other. On the
merged table it found 263 qualifying protein pairs, 13 of them in different groups, and merged 13 groups
(305 -> 297). What it caught: human **PBX1** `P40424` (test) and its Drosophila ortholog **Extradenticle**
`P40427` (train), sharing a 95% identical 20-mer that an annotated NES sits on; two **HCV core proteins**
from different isolates (`P27954`, `Q68865`) at 95% in different groups; fly **Cycle** and mouse **BMAL1**
at 90%. Verify with `split_identity_check.py`, which reports the same criterion and counts hits that are
harmless (inside one group), that cross a group, and that straddle the split.

**How much it mattered:** almost nothing, which is the reassuring answer. Over 5 independent fold
assignments, before -> after: simple features 0.660 +/-.006 -> 0.650 +/-.015, AAindex 0.626 -> 0.619,
ESM-2 8M peptide 0.615 -> 0.614, ESM-2 8M in protein 0.685 +/-.009 -> 0.694 +/-.013. Three of four fall
slightly, as closing a leak should, and every change sits inside the spread. A single-fold-assignment run
appeared to jump from 0.622 to 0.689 out-of-fold; that was the reshuffling of folds caused by merging the
groups, not the leak - which is why the comparison has to hold the fold protocol fixed. `split` is the fixed held-out set: whole split groups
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

`compare_embeddings.py --kirli-eval kirli_hela_protein_eval.csv` runs this automatically at the end of a
comparison: it refits the best representation whose features come from the peptide alone (so `simple` or
AAindex, never ESM-2 - embedding ~1.8M windows belongs in its own run) on every training row, scores all
windows, and prints the protein-level report below the out-of-fold table. On the 2026-12-09 table the
winner was the simple peptide features (out-of-fold AUC 0.643) and it reached **max AUC 0.662 on this
set, under the 0.753 composition bar**, 0.51-0.70 within length quartiles: it does not yet pass this test.

**Rebuild this set whenever the training table changes**, with `--training-table` pointing at the new one:
the homolog filter is relative to the training proteins, and the merged table (section 0) drops 123 eval
proteins as homologs where 12-09 dropped 90. On that rebuilt set (1199 proteins, 441 binders / 758
non-binders) the merged table's model scores:

| | 12-09 table | merged table |
|---|---|---|
| out-of-fold AUC of the refitted representation | 0.643 | 0.660 |
| composition bar to beat | 0.753 | 0.757 |
| `max` | 0.662 | 0.656 |
| `top5_mean` | - | 0.667 |
| `max_minus_median` | - | 0.568 |
| `max_z` | - | 0.502 |
| within length quartiles | 0.51-0.70 | 0.53-0.67 |

**26% more labelled training rows moved this by -0.006.** The set size is not what is holding the model
back, and no further extraction run will fix it. The diagnostic is the bottom of that column: `max_z` is
at chance (0.502) and `max_minus_median` is 0.568, so almost all of `max`'s apparent signal is the
length/composition confound rather than the model finding a standout segment. The two aggregates that ask
"does this protein have an unusual window" say close to nothing, which is the same position-agnostic
failure section 4b measures from the other direction.

Tests: `backend/tests/test_kirli_eval_set.py`.

## 4b. Tested mutants, and representations that keep the position

`build_nes_variant_rows.py` unpacks `NES Variants Tested` - which no script read until now - into one row
per mutant the papers assayed: the most informative labelled rows in the corpus, since a mutant that
abolished export is a negative matched to a positive by construction.

```
python backend/scripts/nes_dataset/build_nes_variant_rows.py <predictor table CSV> \
    --source <ScheMatiQ export CSV> --out nes_variants.csv [--widen 3] [--include-reduced]
```

`Abolished export` becomes label 0, `No change` and `Increased export` label 1, `Reduced export` is left
out. A variant is only as good as its parent NES, so all of its records are dropped when the parent's
`Source Of Nes Boundaries` names a prediction tool, when it is `Predicted only`, or when it is not a
labelled positive - on the 2026-12-09 export that prediction guard is the **largest** exclusion, 456 of
1783 records. Sequences the paper did not print are rebuilt from `protein_sequence` and the rebuild checks
itself against the residue the notation names. `--widen N` recovers a mutation up to N residues outside the
placed window, adding the parent read over the same window so the pair stays matched. Result: 454 rows
(525 with `--widen 3`), inheriting `split_group` from the parent so a mutant is never scored by a model
trained on its own wild type. Tests: `backend/tests/test_build_nes_variant_rows.py`.

**Measured, and negative.** Adding these rows did not move the hard task (proven NES vs tested-and-failed):
out-of-fold AUC 0.628 table only, 0.633 with decoys, 0.618 with variants, 0.626 with both - all inside a
per-fold sd of 0.03-0.11. The features are not too coarse (median 16 of 36 differ between a parent and its
mutant, none identical); they are **position-agnostic**, and they move as much for a mutation that
abolished export (median 15) as for one with no effect (median 16).

**Re-measured 2026-12-14 under the adopted config, and it is worse.** The question was whether `--model
ens` (section 5e) and the accessibility block (5f) change the verdict. Variants rebuilt against the merged
12-13 v2 table come to 886 rows (636 label 0, 250 label 1; 763 trainable with `--widen 3`, 664 without),
nearly twice the 525 measured above. Trained with
`--aaindex --esm --accessibility --model ens --variants`, scored on the same 517 train / 117 test rows:

| model | variants | CV table alone | CV + variants | test alone | test + variants |
|---|---|---|---|---|---|
| ens | `--widen 3` (763) | 0.644 | 0.580 | 0.641 | 0.592 |
| ens | `--widen 0` (664) | 0.644 | 0.585 | 0.641 | 0.590 |
| xgb | `--widen 3` (763) | 0.599 | 0.573 | 0.603 | 0.598 |
| xgb | `--widen 0` (664) | 0.599 | 0.578 | 0.603 | 0.621 |

The ensemble lifts the baseline (0.599 -> 0.644) and takes nothing off the penalty: four runs out of four
lose by 0.03-0.06 out-of-fold. **Read one limit with these numbers**: the comparison runs on the 47 base
features alone - `train_nes_tree.py` sets `Xr = feat.values`, because an extra row has no AAindex, ESM or
accessibility value, so the accessibility half of the question is still open and would need those three
files built for the variant rows and a `train_nes_tree.py` that accepts blocks for extra rows. Note also
that a mutant's accessibility can only be read off its parent's structure, which makes it constant within
a parent-mutant pair - the one place the pair is supposed to differ.

Running `--model ens` with importances needed a fix first: `_Vote` was a plain class, and sklearn >= 1.7
raises `'_Vote' object has no attribute '__sklearn_tags__'` inside `permutation_importance`. It now
inherits `ClassifierMixin, BaseEstimator`, keeps its `__init__` arguments under their own names and sets
`classes_` in `fit`.

Two attempts to fix that, both kept here because the negative results are worth not repeating:

- `nes_positional_features.py` fits the consensus Phi1-X(1-3)-Phi2-X(1-3)-Phi3-X(1-2)-Phi4 to the window
  and describes each slot separately. It buys at most +0.009. The reason it cannot do more: the consensus
  fits 76% of table rows but only 16% of the mutants, because the standard experiment alanine-scans
  exactly those positions. Among mutants whose parent did fit, **85% of the abolished-export ones lose the
  fit against 41% of the no-change ones** - a strong signal, but one that is relative to the wild type, and
  at prediction time there is no wild type to compare against. Tests:
  `backend/tests/test_nes_positional_features.py`.
- `embed_nes_esm_residues.py` keeps ESM-2's vectors **per residue** instead of averaging them, which is
  what `embed_nes_esm.py` stores (`residue_vectors(...).mean(0)`) and what throws the position away.
  Matrices are stored ragged, so the alignment can be chosen without a second pass through ESM:
  `read_residue_npz()` returns one `(length, dim)` array per row.

```
python backend/scripts/nes_dataset/embed_nes_esm_residues.py <table CSV> \
    --model facebook/esm2_t6_8M_UR50D --threads 4
```

  Measured over 5 independent fold assignments (split groups kept whole) on the 902 hard rows, each wide
  block PCA-reduced inside the training fold:

  | representation | variants >=2 changed (268) | all variants (525) | table rows (377) |
  |---|---|---|---|
  | base features (36) | 0.682 +/-.023 | **0.766** +/-.012 | 0.635 +/-.009 |
  | one-hot residues, centred window | 0.705 +/-.020 | 0.710 +/-.016 | 0.571 +/-.017 |
  | one-hot at the Phi positions | 0.714 +/-.021 | 0.675 +/-.006 | 0.533 +/-.009 |
  | ESM-2 8M mean (what embed_nes_esm.py stores) | 0.713 +/-.015 | 0.727 +/-.013 | **0.658** +/-.021 |
  | ESM-2 8M full per-residue window | 0.713 +/-.028 | 0.727 +/-.018 | 0.633 +/-.018 |
  | **ESM-2 8M at the Phi positions** | **0.758** +/-.007 | 0.700 +/-.013 | 0.643 +/-.010 |
  | ESM-2 35M at the Phi positions | 0.752 +/-.025 | 0.691 +/-.021 | 0.638 +/-.014 |
  | ESM-2 150M at the Phi positions | 0.740 +/-.016 | 0.723 +/-.010 | 0.639 +/-.008 |

  The whole sequence of vectors, padded and aligned, comes out **exactly equal to their mean**: it is not
  the fix. Anchoring on the hydrophobic positions is, and only on multi-substitution mutants, where the
  gain splits in two - position alone (one-hot at Phi) is worth +0.032 over the hand-made features, and
  the language model a further +0.044 on top, so ESM is doing more than supplying an anchor. **A bigger
  ESM is not better here**: at the Phi positions the score falls monotonically with size, 8M 0.758 >
  35M 0.752 > 150M 0.740, and 150M over the full per-residue window (0.680) is the only representation
  that loses to the hand-made features.
  Nothing beats the hand-made features on the full variant set, so this is task-dependent.

  Watch the feature list when adding a bookkeeping column to a table: a leave-one-column-out sweep found
  no base feature that hurts, but it did catch `n_mut` (how many residues a mutant differs by, zero for
  every non-variant row) being used as a feature because `feature_columns` keeps any numeric column.
  It was worth 0.039 on the >=2 slice. Prefix such columns `prov_` and exclude them by name.

## 4c. Negatives that were measured, not inferred - SWITCHED OFF, and what they proved

Two sources of label-0 rows that need no argument about why they are negative. **Both were measured and
both are off as of 2026-12-13**: neither file belongs in a `train_nes_tree.py --decoys` run. The scripts
and their flags are kept, not deleted, so the measurement can be repeated rather than rediscovered - each
one's docstring opens with why it is off and what would justify coming back to it. The specificity test
built on the same carriers (below) is the part that **is** in use.

**`Non Functional Tested Segment` - exhausted.** `build_nes_nonfunctional_rows.py` unpacks the column no
script had read: segments a paper put in the assay and that did not export.

```
python backend/scripts/nes_dataset/build_nes_nonfunctional_rows.py <predictor table CSV> \
    --source <merged export CSV> --out nes_nonfunctional.csv [--allow-predictor-rows]
```

It holds 348 peptide-shaped strings, 271 distinct - but **228 are already rows of the predictor table**
(150 already labelled 0), because for most rows the column restates the row's own non-functional NES,
which `Not an NES` + `Proven not NES` already labels. The yield is **14 new rows, 20 with
`--allow-predictor-rows`**. Nine are refused as contradictions: the same peptide carries label 1 on
another row (`FEALMRMLDWLGYRT` in beta-adducin and adducin 3, `LQLRL` in myocardin, `VKKQFEELTL` in
survivin). Training on the 16 trainable rows moved out-of-fold 0.567 -> 0.562 and test 0.553 -> 0.601,
which at 16 rows is noise in both directions. **The column is spent; do not revisit it.**

**Reporter carriers - a good measurement, a useless training set.** `build_reporter_decoys.py` cuts
windows from the carriers every assay in the corpus uses as its negative control. The fusion exports, the
carrier alone does not, hundreds of times over, so no window of a carrier holds a functional NES.
Sequences are fetched from UniProt and each entry's name is checked against what it is supposed to be, so
a wrong accession is refused rather than cut up: GFP `P42212`, GST `P08515`, MBP `P0AEX9`,
beta-galactosidase `P00722`, pyruvate kinase `P00548`, DsRed `Q9U6Y8`. Nucleoplasmin is deliberately
absent - papers fuse the NPc **core**, while the full entry carries an NLS and a tail the control never
tested.

```
python backend/scripts/nes_dataset/build_reporter_decoys.py <predictor table CSV> \
    --out nes_reporter_decoys.csv [--per-protein 40] [--shuffle-control]
```

Windows do not overlap, lengths are drawn from the positives' distribution, and each carrier gets its own
`split_group` and no accession the table knows, so `train_nes_tree.py` gives them fold -1: trainable in
every fold, **never scored**.

Measured over five seeds at `--per-protein 10` (60 rows):

| trained on | out-of-fold | test |
|---|---|---|
| the table alone | 0.567 | 0.553 |
| + carrier windows | 0.577 +/-.005 | 0.585 +/-.008 |
| + the same windows **shuffled** (`--shuffle-control`) | 0.573 +/-.006 | 0.579 +/-.020 |

`--shuffle-control` permutes the residues inside each window: identical composition, no motif, no
position. It reproduces almost the whole gain, so **the carriers' real sequence order is worth +0.004
out-of-fold and +0.006 on test**. What they actually teach is that jellyfish and bacterial composition is
not human composition - no use at all, since every window the model will ever score is human. Do not put
them in training.

**Where they do belong: `score_reporter_specificity.py`.** The same proteins answer the question the AUC
cannot - how many false NESs the model calls in protein proven to hold none. The model is fitted on
`split == "train"`, the threshold read off the HELD-OUT positives, and all 7641 windows of the six
carriers scored at lengths 12/15/18:

| threshold admits | carrier windows called NES | false calls per true one |
|---|---|---|
| 50% of real NESs | 13.7% | ~148 |
| **80% of real NESs** | **43.9%** | ~296 |
| 90% of real NESs | 56.5% | ~339 |
| 95% of real NESs | 61.8% | ~351 |

At a useful recall the model calls an NES in **nearly half of all windows of protein that has none**. Per
carrier at 80% recall: GST 61.9%, pyruvate kinase 55.5%, MBP 46.4%, DsRed 43.6%, beta-galactosidase
36.2%, GFP 31.0%. MBP's top window `FSASALAKIEEGKLVIWI` scores **0.993**, above the median held-out real
NES (0.830). One NES sits in roughly 540 windows of a real protein, so this is ~300 false calls for each
true one.

This is the same failure as the `max_z` of 0.502 in section 4, now with a number attached and no length
confound to argue about: the features are **sensitive and not specific**. Nothing that only adds negatives
of a different composition will fix it.

Tests: `backend/tests/test_nes_negative_sources.py`.

## 4d. Every row the predictor table ignores, and why (audit, 2026-12-14)

2618 rows; **634 train (438 label 1, 196 label 0) and 1984 are ignored**, in two layers.

**Layer 1 - 1465 rows never got a label** (`label_group`, written by `label_row`):

| why | rows | with a peptide | proteins | verdict |
|---|---|---|---|---|
| source is a prediction tool | 512 | 383 | 227 | by design - never trainable |
| predicted only | 299 | 170 | 130 | by design |
| negative candidate: not CRM1 export - check by hand | 260 | 33 | 37 | needs a hand check; 88% have no peptide |
| **verdict Proven NES, class does not agree** (70 `NES in doubt + Proven NES` + 55 `no class + Proven NES`) | 125 | 80 | 63 | **the largest recoverable positive pool** |
| no class + Not tested | 94 | 20 | 15 | untested |
| NES in doubt + Contradicted | 33 | 27 | 25 | contradicted |
| exported, no CRM1 evidence | 32 | 23 | 24 | exported by some route, CRM1 unproven |
| the rest (12 groups, each <= 20) | 110 | ~25 | - | untested, contradicted, empty |

**Layer 2 - 519 rows carry a label and `dedupe` still drops them:**

| why | rows | 1 / 0 | proteins | can it be recovered |
|---|---|---|---|---|
| no NES peptide in ScheMatiQ | 222 | 155 / 67 | 68 | **95 yes** - they have both a protein sequence and ScheMatiQ coordinates (69 with a coordinate span inside 8-25); the other 127 have no UniProt match at all (Rev, nucleophosmin, viral proteins) |
| duplicate of row N | 185 | 148 / 37 | 133 | no - the same NES twice |
| overlaps row N with the same label | 93 | 81 / 12 | 64 | no - one NES, two papers' boundaries |
| conflicting labels for the same NES | 16 | 10 / 6 | 6 | by hand (FEALMRMLDWLGYRT, VKKQFEELTL, LALKLAGLDI, LPSPLASLTL, MVLTREELVI, QQQQLFLQLQILS) |
| the NES of row N with a mutation | 3 | 0 / 3 | 3 | no, by design (section 4b) |

**What an empty `NESdb Classification` means** (checked 2026-12-15 against the schema that produced the
export, `nes_table_schema_v9_nes_variants.json`). First, "no class" is **ours, not the extraction's**:
`label_row` ends with `f"other: {cls or 'no class'} + ..."`, so the string exists only in `label_group`;
the export's cell is simply empty. Second, the schema gives that column **no way to say "unknown"** -
column 27 asks "How this NES would be classified by NESdb's criteria, using **exactly one label**" and
lists six, and unlike nearly every other column it carries no "leave empty if..." clause. The only rule
that reaches it is the global one in `query`: "If the paper does not report a value, leave the cell empty
- do not write 'not mentioned' ... The one exception is NES Verdict, which is never left empty."

232 rows (8.9%) have the cell empty, and the verdicts say what happened: `Not tested` 96,
**`Not CRM1 export (protein level)` 62**, `Proven NES` 56, no verdict 18. It is not a merge artefact and
not an older schema - all 56 carry v9's `Nes Verdict`, and the empties are scattered (114 documents have
only some rows empty; the 29 wholly-empty documents hold 40 rows).

**Two thirds of it is a gap in the label set, not a careless miss:**

* the 62 protein-level negatives have **no label that fits**. `query` explicitly asks for "a row for a
  protein the paper shows is not exported by CRM1 even when no specific segment was tested", but all six
  labels describe a segment. Empty is the only honest answer.
* of the 56 `Proven NES`, **20 rest on binding alone** - "binds to CRM1 in vitro", "segment bound CRM1 in a
  pull-down binding assay" (snurportin-1, Rev, nucleophosmin, RanBP1). All three positive NESdb labels
  require *export* evidence, reporter or mutation, so none of them fits either.
* only **10** of the 56 mention an export experiment in the verdict text ("exported EYFP2-SV40NLS
  reporter", "directed nuclear export of a fused GST-Flag reporter").

**Judged row by row against the evidence cells, not the verdict text** (2026-12-15,
`no_class_proven_rows_judged.csv`), the picture is better than that keyword count suggested. The three
positive labels need `CRM1 Dependence of This NES` (which the schema says to leave empty unless the
dependence was tied to *this segment*) together with export evidence - `Reporter Sufficiency Test` reading
Exported, `Mutations in NES Blocking Export`, or `Experimentally Validated NES Sequence`, a column the
schema fills only for "the exact NES segment that this paper tested experimentally and showed to work".
Of the 56:

| | rows | are they positives? |
|---|---|---|
| **A. CRM1 dependence + export evidence** - 23 `NES - reporter`, 2 `NES - reporter and mutation`, 1 `NES - mutation only` | **26** | **yes, and the empty class is a true miss** |
| B. CRM1 binding or LMB only, no export experiment | 9 | no - and no label fits (the gap above) |
| C. export shown but CRM1 not tied to the segment | 10 | no - `NES in doubt` fits exactly and was not written |
| D. verdict asserts Proven NES, no evidence cell filled at all | 11 | unsupported; 10 of them have no peptide either |

Within A the evidence is uneven: 8 carry an explicit reporter result, 2 a mutation result, and **17 rest on
`Experimentally Validated NES Sequence` alone** - which implies an export experiment by that column's own
definition but does not name it. 23 of the 26 have a peptide, over 17 proteins, and only 1 has boundaries
from a prediction tool. So the recoverable positive pool here is **26 rows, 23 of them usable**, not the 10
the verdict text suggested - and the remaining 30 are correctly refused, 9 of them only because the label
set has no room for binding-only evidence.

A further wrinkle worth knowing: `NES Verdict`'s own definition makes 'Proven NES' true when "it exported a
reporter protein ..., **or** mutations ... blocked export ..., **or the segment itself binds CRM1**", while
the NESdb labels accept only the first two. The two columns are held to different standards **by design**,
so a binding-only row carrying `Proven NES` with an empty class is the extraction obeying both definitions
at once, not contradicting itself.

The consequence is systematic: `label_row` makes a positive only when `cls in POSITIVE_CLASSES`, so **an NES
proven by CRM1 binding without an export assay can never become a training positive**, whatever its verdict
says. 165 table rows carry a `label_group` starting `other: no class`, 52 of them with a peptide. The repair
belongs in the schema - a seventh label for binding-only evidence and one for a protein-level negative - not
in a patch to `label_row`, which is reading the cell correctly.

**The four rules doing the work**, in `label_row` and `dedupe`: boundaries must not come from a prediction
tool; the experimental verdict must agree with the NESdb class; a positive needs CRM1 evidence (the NES's
own column or the protein-level one); and the peptide must be **read from the paper**, not sliced out of the
protein sequence by the coordinates - because the coordinates may be numbered on another isoform and, unlike
a variant record, nothing names a residue to check the slice against.

Biggest thing left on the table: the 95 coordinate-rebuildable rows plus the 80 peptide-bearing
`Proven NES` rows = **~175 labelled rows, about +28% on the 634**, two thirds of them positive.

## 4e. How accurate are the ScheMatiQ coordinates, and can the missing peptides be rebuilt (2026-12-14)

Section 4d counted 95 labelled rows that are refused only because no peptide was printed, although they
carry ScheMatiQ coordinates and a protein sequence. Whether they can be let in turns on one number nobody
had measured: how often do those coordinates point at the right residues. Three measurements, all
read-only - `coord_accuracy.py`, `uniprot_nes_check.py`, `rebuild_from_coordinates.py`, none of which
touches the pipeline.

**1. Graded against the verified peptide.** 1377 rows have both a peptide that `place_in_sequence`
confirmed and ScheMatiQ coordinates, so the coordinates can be marked:

| | rows | share |
|---|---|---|
| exact on both ends | 1011 | **73.4%** |
| start within 1 residue | 1158 | 84.1% |
| overlap >= 8 aa | 1199 | **87.1%** |
| overlap >= 4 aa | 1295 | 94.0% |
| no overlap at all | 77 | **5.6%** |

Median start offset 0, and 0 at the upper quartile too; the mean (-17.8) is dragged by a tail of 3.3% with
an offset over 50 residues. **That tail is one identifiable class: numbering inside a mature viral chain.**
Flavivirus NS5 is off by -2490, potyvirus NIb by -2357, nonstructural protein 2 by -535, dystrophin by
-3081 (short isoform against long). The paper numbers the mature protein, UniProt numbers the polyprotein.

**2. Cross-checked against UniProt's own NES annotations** (`ft_motif` + `ft_region`, descriptions matching
nuclear export; 131 of 724 accessions carry one, 18.1%). Read the calibration row first:

| graded | overlap >= 8 aa | 95% CI |
|---|---|---|
| the verified peptide itself - the ceiling | 247/387 = **64%** | [59%, 68%] |
| the same rows by ScheMatiQ coordinates | 194/332 = 58% | [53%, 64%] |
| the 95 rows, coordinates only | 12/23 = 52% | [33%, 71%] |

**UniProt is not ground truth here**: even a peptide verified in the sequence misses its annotation 36% of
the time. Every no-overlap case inspected is either a *second* NES in the same protein (topoisomerase II
alpha 1054-1066 against UniProt's 1018-1028, ABL 1109-1118 against 1090-1100, SENP2 143-155 against
317-332) or one of our own wide regions (169-662, 315-488). So the 52% is 81% of the ceiling and its
interval covers the verified rows' 58%: no difference is measurable, and UniProt can adjudicate only 24% of
the rows anyway.

**3. Rebuilding the peptide.** Slicing `protein_sequence[start-1:end]` for the 1372 known-peptide rows
reproduces the printed peptide **exactly in 67.1%** of them, and in 77.1% one string contains the other.
Applied to the 95:

| outcome | rows | label 1 / 0 |
|---|---|---|
| rebuilt, span inside 8-25 | 69 | 49 / 20 |
| dropped: span over 25 aa - a region, not an NES | 22 | 13 / 9 |
| dropped: span under 8 aa | 4 | 2 / 2 |

Of the 69, **24 overlap a row already in training** by >= 4 aa (21 with the same label - `dedupe` would drop
them as duplicates - and 3 with the opposite label, which would need a hand verdict). **45 are genuinely new
segments** (30 positive, 15 negative) on 33 proteins and 31 split groups, and 31 of them are on proteins
with no training row at all, which is the valuable kind. At the measured 67% / 77% that is roughly 30 right,
10 partly right and 10 wrong windows.

**The polyprotein worry does not apply to these rows.** Exactly **1 of the 95** sits on a multi-chain UniProt
entry (HCV core protein P27954), so the class that produces the -2490 offsets is absent here. A remap that
matches the row's protein name to a UniProt `Chain` feature was written and measured: it touched 13 of the
1372 validation rows and moved exact matches from 3 to 5, and it changed none of the 95. **Not worth
building into the pipeline** - the one HCV row is a hand check or a deletion, not a mechanism.

Phi content of the rebuilt peptides (median 5, >= 3 in 93%) is recorded as a **diagnostic only**. It must
never become the acceptance filter: the model is trained on the hydrophobic pattern, so accepting rows for
looking hydrophobic would inject the label.

Files: `rebuilt_95_rows_checked.csv` (every row with its rebuilt window, provenance and overlap with
training), `coord_graded_rows.csv` (the 1377 graded rows), `uniprot_features_cache.json`,
`uniprot_chains_cache.json`.

**4. Measured: the rebuilt rows put in the table as ordinary rows.** They are ordinary rows - a paper's
verdict on a segment, the same population as every other row - so they go into the table itself and not
into the `--decoys` / `--variants` side channel, which exists for synthetic windows and for mutants (a
different question). `make_augmented_table.py` fills `nes_peptide`, marks
`prov_peptide_from_coordinates = 1`, sets `nes_confirmed_by_peptide = 0` (it was sliced, not read), and
then hands the frame to the pipeline's **own** `dedupe()`, which judges them by the rules it applies to
everything else. `dedupe()` reproduces the current table's 634 exactly, and on the filled frame it accepts
**38 of the 69**: 17 are duplicates of a row already in and 14 overlap one with the same label. 672
trainable rows (390/162 train, 73/47 test), 12 split groups that were not represented before.
`embed_nes_aaindex.py`, `embed_nes_esm.py` and `nes_accessibility.py --offline` were re-run on the new
table so the new rows carry the same blocks - a row missing a block would make missingness itself a signal.

| ens, pooled out-of-fold | 634-row table | 672-row table |
|---|---|---|
| sequence + position (47) | 0.644 | 0.651 |
| + AAindex (103) | 0.647 | 0.660 |
| + ESM-2 (423) | 0.695 | 0.708 |
| + accessibility (439) | **0.716** | **0.722** |
| held-out test | 0.745 `[0.652, 0.828]` (117 rows) | 0.741 `[0.649, 0.823]` (120 rows) |

Those two columns score different sets of rows, so the provenance column earns its keep: train with and
without the 38, score **only the original 634** either way. On the table's own folds that is CV
0.715 -> 0.720 and test 0.745 -> 0.741; over 5 independent fold assignments the paired difference is
**+0.007 +/- 0.004, positive in 5 of 5**. So the rows help, slightly and consistently, and that gain is
already net of the ~1 in 3 of them whose window is wrong. A test set of 117 rows cannot resolve a move of
0.007 in either direction.

Not adopted into `build_nes_predictor_table.py`: +0.007 does not pay for a second way of deciding what a
peptide is, and the scripts above reproduce the table whenever the question is reopened.

**5. Which slices the +0.007 came from** (`gain_by_cluster.py`: the same two arms, paired over 5 fold
assignments, each slice its own before/after; the scored set is always the original 517 train rows):

| slice | n | without | with | paired difference |
|---|---|---|---|---|
| exposed, 0-30% buried | 223 | 0.746 | 0.747 | +0.001 +/- 0.002 (2/5) |
| **30-60% buried** | 100 | 0.647 | 0.667 | **+0.020 +/- 0.006 (5/5)** |
| 60-100% buried | 99 | 0.586 | 0.599 | +0.013 +/- 0.011 (4/5) |
| **no AlphaFold structure** | 95 | 0.686 | 0.707 | **+0.021 +/- 0.020 (4/5)** |
| ESM cluster 2 (the easy one, 0.79) | 125 | 0.791 | 0.791 | +0.000 (3/5) |
| ESM cluster 1 (the bulk) | 287 | 0.663 | 0.671 | +0.008 +/- 0.005 (5/5) |
| AAindex clusters 0 / 4 / 6 | 80/99/77 | 0.718/0.672/0.650 | 0.739/0.694/0.668 | +0.021 / +0.022 / +0.018 |
| AAindex cluster 3 | 69 | 0.645 | 0.637 | **-0.008 +/- 0.004 (0/5)** |
| sequence+position cluster 1 / 0 | 257/260 | 0.693/0.705 | 0.708/0.705 | +0.015 (5/5) / -0.000 (2/5) |

**The gain lands where the model was weakest and nowhere else.** Every slice already above 0.74 - the
exposed rows, ESM cluster 2 - moves by 0.000 to 0.001, while the middling and structureless slices move by
0.020. AAindex cluster 3 is the only slice that consistently loses, and 0.008 over 69 rows is the size of
one or two misplaced windows. The 38 rows themselves are spread (15 exposed, 3 middle, 5 buried, 15 with no
structure; 25 positive), so this is not a slice being fed its own kind - with one exception worth noting:
the rows with no AlphaFold structure gained the most, and 15 of the 38 are exactly that.

## 4f. Rows the label rule refused but the evidence cells support (2026-12-15)

Two refusals in `label_row()`/`dedupe()` turn out to be recoverable from cells the pipeline does not read.

**An empty class with the evidence present.** 23 of the 26 rows judged in 4d - `NES Verdict` = Proven NES,
`NESdb Classification` empty, `CRM1 Dependence of This NES` filled, and export evidence in a cell - carry a
peptide already. What they lack is only the class, so they were given label 1.

**A peptide that sits in the next column.** `peptide_of()` reads `Nes Peptide Sequence` and nothing else. Of
the 222 labelled rows refused for having no peptide, **21 carry a usable sequence in `Experimentally
Validated NES Sequence`** - the column the schema fills only for "the exact NES segment that this paper
tested experimentally and showed to work". Five are longer than 25 residues (whole constructs, up to 58) and
were left out; 16 were taken, 15 positive and one negative. All 11 of their proteins are `no UniProt match`,
so these are precisely the rows the coordinate rebuild of 4e could never reach - mostly viral: capsid, HBV
X, matrix protein, NS2, HTLV-1 bZIP, BRO-D.

Nothing entered from a predictor. Three tests were applied to all 39: the pipeline's own `FROM_PREDICTOR`
rule, the `Predicted only` class, and a wider net of tool names (NetNES, LocNES, NESmapper, Wregex, ELM,
PSORT, "predict", "in silico"). **All three caught nothing.** 22 of the 39 do name an experimental boundary
(`Reporter-tested segment`, `Structure`, `Mapped by truncations`); the other 17 rest on `Earlier report`,
`Consensus match` or an empty cell - not a predictor, but not a boundary measured in that paper either.
Three are `Consensus match` alone.

`dedupe()` then accepted **20 of the 39** (8 duplicates, 11 same-label overlaps) - 19 positive, 1 negative -
for **648 trainable rows**, 10 new split groups. Six previously trainable rows left, each displaced by its
own twin under a different name (Snurportin 1, Survivin, nucleophosmin, RanBP1, PLC-delta 1, SBP2), same
label and nearly the same peptide: a swap, not a loss.

| | peptide only | + AAindex | + ESM-2 | + accessibility | held-out TEST |
|---|---|---|---|---|---|
| 648 rows | 0.652 | 0.648 | 0.700 | **0.718** | 0.745 [0.647, 0.831] |
| 634 rows (adopted) | 0.644 | 0.647 | 0.695 | 0.716 | 0.745 [0.652, 0.828] |

Scoring only the 628 original rows in both arms: CV 0.711 -> 0.715, TEST 0.740 -> 0.744, and over 5
independent fold assignments **+0.002 +/- 0.004, positive in 4 of 5**. Real, tiny, and the same per-row size
as the 38 rebuilt rows of 4e.

### Held out, they score like ordinary positives - which is why they add so little

Each new row scored by a model trained without any row from its split group, against the original rows
scored out of fold by the same pipeline:

| | new positives (19) | original positives (~440) |
|---|---|---|
| median score | 0.508 | 0.498 |
| AUC against the 196 original negatives | 0.776 [0.649, 0.903] | 0.712 |
| above the 80%-recall cut (0.324) | 18 of 19 (95%) | 80% by construction |

The interval overlaps the yardstick, so the honest reading is *indistinguishable from the positives the
model already has*, not better. Highest: beta-arrestin2 `IVFEDFARLRLKKGM` 0.731, `VDEVARQLERSAL` 0.688,
RanBP1 `HAEKVAEKLEALSVKEET` 0.676. Lowest: COP9 `LSYIGSKVLC` 0.318, HBV X `LPKLLHKRTLGL` 0.375, Neurogenin 3
`YIWALTQTLRIA` 0.389. The one new negative, E4 34 kDa `LYPELRRILTITEDGQGL`, scored 0.403 - the 62nd
percentile of the original negatives.

95% of them clear the model's working threshold without being seen. They are not new information, they are
more of the same, which is 5i's point from the other side: the ceiling is the near-miss task, and more
easy positives do not touch it.

## 4g. Does an older export hold NESs the current one lost? (2026-12-15)

The 2026-11-30 export (1388 rows, 689 documents, the pre-v9 schema) against the merged 12-13 table (2618
rows, 818 documents). Only **18 documents** are in the old one and not the new - 30 rows, 18 of them
`Predicted only`, one positive and that one without a peptide.

Of its **460** rows that are a positive class with a proven verdict and a peptide: 396 appear verbatim in the
merged table, 36 contain or are contained by a row already there, 13 share 8+ residues - **445 already
represented, 15 nowhere at all.**

Those 15 were then arbitrated against the real protein sequence, the one source neither extraction wrote:
cut the window at the coordinates the old run gave and see what is actually there. **13 of the 15 are wrong
in the 11-30 run** - `LVVLPLKLKL` for the true `LVVLPLELKL` (Fbxo7), `PHKTFRKRL` for `PHKTFRKLRL` (Wee1),
`SRDLVVSYVNTNMGL` for `SRDLVVNYVNTNVGL` (HBV core), or a sequence from somewhere else entirely (N-WASP, NIb,
RdRp, capsid, PP2A B56alpha, E1). Two are right:

* **SENP2 317-332 `LEPDLSEEVSARLRLG`** - the merged table already holds this row, label 1, coordinates and
  all, with no peptide. It is one of 4e's 95 rebuildable rows, and the old export **independently confirms
  the residues the rebuild produced**.
* **Spastin 195-204 `LEKMQPVLPF`** - `NES - mutation only`, matches the sequence exactly, and genuinely
  absent from the merged table, which carries only spastin 124-133 unlabelled. One real positive, not added.

So an older export is not a source of missed NESs; it is the noisier of the two. The newer extraction
reproduces 86% of its positives verbatim and corrects most of the rest.

### A by-product worth more than the search: 8% of training peptides are a letter or two off

SENP2 row 1228 - trainable, label 0 - carries `MYRWLVRIIGTIFRF` where the protein reads `MYRWLVRILGTIFRF`.
Measured over the whole table, of the **602** trainable rows that have both a peptide and a protein
sequence:

| | rows | |
|---|---|---|
| peptide found verbatim in the protein | 533 | 88.5% |
| not found, but a window differs by 1-2 letters | **48** | **8.0%** |
| neither | 21 | 3.5% (isoform, paralog or species) |

Examples: Rev `CLPPLERLTL` for `QLPPLERLTL`, AMPK `...LITTLAR` for `...LITALAR`, septin-2, APC, BID. This is
transcription noise in the model's central feature, and it can be repaired label-blind by snapping each
peptide to its best-matching window in the UniProt sequence - the sequence is not an extraction product at
all. The one hazard is a row whose peptide is a deliberate mutant (two of the examples are label 0), so any
such repair has to refuse changes that restore an alanine. Not done.

## 4h. Is the 0.70 label noise hiding a better model? (2026-12-16)

Put to us as a hypothesis: *"if I had 30% labelling errors I would have no chance of passing 70%"* - with the
suggestion to build a small, high-reliability set of 30-40 NESs, with hard evidence that they bind at the
right site, and see what the model scores on those alone. Three measurements answer it, and the third one
corrects a claim this README made earlier.

Scripts: `label_noise_curve.py`, `build_gold_standard_set.py`, `measure_gold_standard_set.py`,
`diagnose_negatives.py` and `check_residues_against_sequence.py`, on the 648-row table of 4f via the
shared loader `augmented_stack.py`. All of them read their inputs from `$NES_WORK`.
A self-contained write-up of 4h and 4i together, readable without this README, is in
`label_reliability_report.md`.

### 1. What label noise actually costs, measured

Flip a given fraction of the 648 labels at random and re-run the whole pipeline (`ens`, 439 columns, 4
grouped folds, 3 repeats). Two readings each time: score the predictions against the *clean* labels (how much
real signal the model lost) and against the *noisy* labels (what a noisy table would report).

| flipped | scored on clean labels | scored on the noisy labels |
|---|---|---|
| 0% | 0.717 +/- 0.005 | 0.717 +/- 0.005 |
| 5% | 0.714 +/- 0.008 | 0.689 +/- 0.010 |
| 10% | 0.689 +/- 0.012 | 0.632 +/- 0.006 |
| 20% | 0.653 +/- 0.004 | 0.566 +/- 0.011 |
| 30% | 0.623 +/- 0.014 | 0.576 +/- 0.016 |

30% flips cost **0.142** as measured (0.717 -> 0.576), a slope of 0.0047 AUC per 1% flipped. Inverted
linearly, a true 0.90 would have to be buried under about **39%** wrong labels to surface as our 0.718. The
honest range is lower - 15-25% - for two reasons that pull in opposite directions: a stronger underlying
signal loses *more* per flip, and random flips are a **lower bound**, because real extraction noise is
correlated (one bad paper, one misread figure, a whole protein) and correlated noise is more damaging than
the same amount scattered. Either way the hypothesis is testable, not rhetorical: we need to know whether our
error rate is nearer 5% or nearer 30%.

### 2. The high-reliability set, built both ways

Not just "proven NES" - a row enters the gold set only if the residues themselves can be checked. The six
criteria over the 648 trainable rows, and how many rows each one admits:

| criterion | rows |
|---|---|
| NESdb lists this sequence for this protein | 208 |
| UniProt: the peptide is at the stated residues | 317 |
| CRM1 evidence tied to this segment, not the protein | 402 |
| reporter assay | 283 |
| mutation of the segment changes localisation | 336 |
| length 8-25 | 606 |

**Gold positives: 133** (97 of them with reporter *and* mutation), 97 split groups, 112 proteins, median
length 11. The advisor asked for 30-40; the table supports four times that, which is itself a result.

**Gold negatives: 82** - the side nobody asks for and the side that turns out to matter. A segment the paper
actually tested, which did not export, with the residues verified against UniProt. 47 groups, 54 proteins.

### 3. What it scores - and where the gain really comes from

One out-of-fold score vector over all 648 rows (the model never sees a gold flag), then sliced. Same folds,
3 fold assignments:

| comparison | n | AUC |
|---|---|---|
| everything (the number we quote) | 451+ / 197- | 0.717 +/- 0.005 |
| **GOLD positives vs GOLD negatives** | 133+ / 82- | **0.757 +/- 0.011** |
| reporter AND mutation vs GOLD negatives | 97+ / 82- | 0.752 +/- 0.010 |
| gold positives vs ORDINARY negatives | 133+ / 115- | 0.673 +/- 0.015 |
| ordinary positives vs GOLD negatives | 318+ / 82- | 0.771 +/- 0.003 |
| ordinary vs ordinary | 318+ / 115- | 0.686 +/- 0.003 |

Gold against gold is **+0.040** over the headline. Decomposed: swapping only the positives is **-0.013**,
swapping only the negatives is **+0.085**. The whole gain, and more, is on the negative side. Our best
positives are not better classified than our ordinary ones - if anything slightly worse, which fits 5i: the
well-documented NESs are the canonical ones, and canonical is not the same as easy.

### 4. And the +0.085 is selection, not corrected labels

The tempting reading - "the gold negatives are cleaner, so this is noise we removed" - does not survive 4i's
arm C, which repaired 43 transcription slips and moved the AUC by **-0.003**. If fixing residues is worth
nothing, residue noise cannot be what the +0.085 recovers. What it is instead:

| | median out-of-fold score | above the positive median (0.493) |
|---|---|---|
| positives | 0.493 | - |
| gold negatives | 0.305 | 15% |
| ordinary negatives | 0.367 | 26% |

The ordinary negatives split by *why* they failed the bar:

| reason | n | median | above pos. median |
|---|---|---|---|
| the check never ran (protein absent from NESdb) | 75 | 0.357 | 25% |
| peptide not in the protein at all | 22 | 0.353 | 23% |
| peptide in the protein, elsewhere | 6 | 0.414 | 33% |
| peptide at the stated residues (excluded on another criterion) | 5 | 0.477 | 40% |
| numbering differs | 5 | 0.297 | 40% |
| only a residue range, no peptide | 2 | 0.435 | 0% |

The gold negatives are simply **easier**: a segment somebody cut out deliberately and watched fail. The
ordinary negatives are the hard ones. Their labels are sound: 111 of 115 carry verdict `Proven not NES`, 106
carry class `Not an NES`.

**Correction, 2026-12-16, on what "verified" meant here.** The `UniProt Check` column is produced by
`compare_with_nesdb_regex_merged.py`, and it only runs on a row that was matched to a NESdb entry - the
sequence it reads is NESdb's copy of the protein, or a FASTA fetched by that entry's accession. So the gold
filter was in part *"is this protein in NESdb"*, and the 75 blanks are rows the check **never ran on**, not
rows that cannot be checked: 46 are `not in NESdb`, 28 are `name only - not scored`. 70 of the 75 carry a
protein sequence and an accession in our own table.

Re-checking every negative against the `protein_sequence` column we already hold:

| | all 197 negatives | the 115 ordinary |
|---|---|---|
| peptide at the stated residues (within 2) | **129** | 64 |
| peptide in the sequence, no coordinates to compare | 13 | 13 |
| peptide elsewhere in the sequence | 24 | 7 |
| peptide not in our sequence | 26 | 26 |
| no sequence in our table | 5 | 5 |

So 53 of the 75 "never ran" rows do have their peptide at the stated residues. The same applies to the 22
`peptide not in the protein`: that verdict was reached against NESdb's copy, and against ours 3 of them sit
at the stated residues and 8 match verbatim - one (APC `KQAAVNAAVQRVQLPDA`, 4 residues from wild type with an
alanine among them) is a deliberate mutant, which is a correct negative whose peptide *should* not match.

**What this does and does not change.** The gold set is what it is, so the AUCs above stand. The reading of
them sharpens rather than reverses: the +0.085 is even more clearly selection, because one of the filters
turns out to have been NESdb membership. What has to be withdrawn is the stronger claim that most of our
negatives are unverifiable - **129 of 197 verify against the sequence we hold**. The real gap is narrower and
differently shaped: 26 negatives whose peptide is nowhere in our sequence, 24 at a different position, and no
column anywhere that records which of those a row is.

So the five rows that are verified and still ordinary score **highest of all** (0.477, 40% above the positive
median) - which is the cleanest statement of the point. Reliability of the label is not what separates these
groups. Difficulty is.

### What this says to the hypothesis

| | |
|---|---|
| the highest-reliability subset, both sides | **0.757** |
| what the noise curve says cleaning 8-10% would buy | +0.04 to +0.08 |
| what repairing the residues actually bought (4i, arm C) | **-0.003** |
| best window redefinition tried (4i, arm B') | **+0.002** |

The suspicion is sound as reasoning and fails as measurement. There is no 30% error rate: the verifiable
fraction is ~5-10%, and it sits where the model is not looking. 0.757 on the gold set is a real improvement
over 0.717 and nowhere near 0.85-0.90, so "0.70 is noise masking a 0.90" is not supported. What is supported
is the narrower claim: **the negatives are the weak side of the table.** That is 5i again - the ceiling is the
near-miss task - reached from the label-quality direction instead of the feature direction.

The actionable residue is not a cleaning pass. It is that the table has **no column that records whether a
row's residues were checked, or against what** - which is how a check that never ran on 75 negatives was
read, for a day, as 75 negatives that cannot be checked. Hence the `Residue Verification` column proposed at
the end of 4i: not because it would raise the score, but because without it we cannot say what the score was
measured on, and 50 of those 75 turned out to verify fine.

## 4i. Which window do we train on - the printed peptide, the coordinates, or the sequence (2026-12-16)

The table gives three different answers to "where is the NES": the peptide as the paper prints it, the
coordinates in the paper's numbering, and the protein sequence those coordinates index into. We train on the
first. Four arms, identical rows, labels and folds, 3 fold assignments:

Scripts: `build_window_variants.py` (B, C), `build_window_variants_corroborated.py` (B', mutant-safe C),
`compare_window_definitions.py`.

| arm | definition | AUC | paired vs A |
|---|---|---|---|
| A | the printed peptide (what we use now) | 0.717 +/- 0.005 | - |
| B | the coordinate window, always | 0.694 +/- 0.011 | **-0.024 +/- 0.009** (better in 0 of 3) |
| B' | the coordinate window where it corroborates the peptide | **0.720 +/- 0.004** | +0.002 +/- 0.001 (better in 3 of 3) |
| C | the printed peptide snapped to the protein sequence | 0.715 +/- 0.003 | -0.003 +/- 0.003 (better in 1 of 3) |

B changed 166 rows, B' 110, C 43.

**B is refused outright.** Importing the paper's numbering blind costs 0.024 - the coordinates are in the
paper's own numbering, which may be an isoform, a construct or a different species, and cutting UniProt at
them produces a different peptide. The example that made us build B' in the first place: a row whose printed
peptide is `ERLPPIGLL` and whose coordinate window reads `GTDDQLRFA`. Not a near miss - a different place in
the protein.

**B' is real and negligible.** Use the coordinate window only where it already agrees with the printed
peptide, i.e. only to *extend* a peptide the coordinates confirm: +0.002, positive in 3 of 3 assignments.
Consistent, and the size of noise. Not adopted; the complexity is not worth 0.002.

**C is the one that teaches something.** Snapping each printed peptide to its best-matching window in the
UniProt sequence repairs the 8% transcription slips of 4g - Rev `CLPPLERLTL` -> `QLPPLERLTL`, AMPK, septin-2,
APC - and moves the model by **-0.003**. Three rows were refused as deliberate mutants, where snapping would
have restored the wild-type residue from an engineered alanine (Dapper1, STAT, Ret finger protein).

4g called those slips "transcription noise in the model's central feature". **That framing was wrong and this
measurement is the correction:** the model is not sensitive to one or two residues inside an 11-mer, because
its features are position-agnostic - composition, AAindex means, and an 8M ESM-2 that does not distinguish a
conservative substitution. The slips are a genuine quality defect that costs **zero AUC**: they damage
agreement with NESdb, any future positional feature, and anyone reading a row as a fact - but not this score.
Which is also the warning on 5e/5h from a new direction: a repair that does not move the number is not
thereby worthless, and a repair that does is not thereby real.

### What to change in the extraction schema

Nothing here is an extraction bug - the model reads what the paper printed, and the paper printed it. The
schema can still ask for more than it does. Proposed for v10, in order of what the measurements support:

1. **`NES Peptide Sequence`** - add: *verify the sequence against the protein record before writing it; if the
   residues as printed are not found, write them as printed and record the discrepancy rather than correcting
   it.* This keeps the paper's claim and the protein's truth distinguishable, which is exactly what 4g had to
   reconstruct after the fact.
2. **`NES Coordinates`** - add: *state whose numbering, and whether the peptide at those residues in the
   canonical sequence matches the peptide reported.* B's -0.024 is the cost of not knowing this.
3. **A new column, `Residue Verification`** - one of `Verified` / `Found elsewhere` / `Not found` /
   `Deliberate mutant` / `Coordinates only` / `No reference sequence`, with the position or the closest
   match written out. This is the highest-value item on the list, and 4h's correction is the argument for
   it: a check that silently only ran on NESdb proteins was read as a property of the rows. The column makes
   the four cases that look identical in the cells as they stand - right, misplaced, wrong, and mutant on
   purpose - say which they are, and it is the only way to report what a score was measured on.
   **Written: `nes_table_schema_v10_residue_verification.json`.**
4. **`Source of NES Boundaries`** - the 17 rows of 4f that rest on `Earlier report` or `Consensus match` need
   the PMID of the earlier report, and `Consensus match` needs to say which consensus. As written, the value
   cannot be audited.
5. **Two class labels that do not exist** - `NES - binding only` and `Not CRM1 cargo (protein level)`. 4d
   found 9 rows with proven CRM1 binding and no export assay and 11 protein-level negatives, which the
   current enumeration cannot express, so they can never become positives. See
   `nesdb-class-empty-is-schema-gap`.

All five were written into `nes_table_schema_v10_residue_verification.json` (44 columns; v9's 43 kept
unchanged except for the four whose definitions these items extend, plus the query sentence, which had to
name the new column or it would never be filled).

### The trial run that broke item 3, and what replaced it (2026-12-16)

Four papers whose answers we already know, extracted with v10 before anything was run on the corpus:
`An3_10454574` (Rev `CLPPLERLTL`, where UniProt reads `QLPPLERLTL`), `SENP2_16738331` (`MYRWLVRIIGTIFRF`
for `...LGTIFRF`), `Fbxo7_21378169` (one peptide verbatim, one absent from the protein) and
`Bach1_15175654` (coordinates, no peptide). 13 rows, 94 Gemini calls, 12 minutes.

**`Residue Verification` cannot be an extraction field.** Three findings, in order of how final they are:

1. *The pipeline refuses it by construction.* Every answer needs an excerpt from the source text, and a
   check against a reference sequence can never have one: `Nulling ungrounded answer for column 'Residue
   Verification' (no excerpt found in source text): 'Verified'`. 4 of 13 rows were nulled for exactly that.
2. *Where it did answer, it guessed.* Of three `Verified` claims, one was true - Fbxo7 `LVVLPLELKL` really is
   at 332. One asserted a peptide sat at its stated residues when **the peptide is not in the protein at
   all**: Fbxo7 `LTPDSLGFEL` 199-208, where Q9Y3I1 reads `LIVLIHLLML`. One claimed `Verified` for a row with
   **no peptide to verify** (SENP2 143-155). Two further rows answered `No reference sequence` for proteins
   that have one (PKI alpha P61925, Fbxo7). The model has no sequence lookup, so it produced the kind of
   error the column was meant to catch.
3. *44 columns crossed Gemini's schema limit.* 20 of the 94 calls came back `too many states for serving`
   and fell back to uncontrolled generation - the guard added in `llm_backends.py` carried the run, but it
   is a real cost of adding columns, not a free one.

**What replaced it: `Peptide As Printed`** - `Wild type` / `Engineered variant` / `Extra residues added` /
`Not stated`, in `nes_table_schema_v10_peptide_as_printed.json`. This asks only what the paper can ground,
and it is the one fact a mechanical check cannot recover: **a deliberate mutant and a transcription error
look identical when all you have is the mismatch.** The residue check itself is a pipeline step -
`check_residues_against_sequence.py` - not a question for the extractor.

So the honest version of item 3 is narrower than it was: the schema records provenance, the pipeline records
verification, and 4h's correction stands - what was missing was never a thing a reader of the paper could
have written down.

Nothing has been re-extracted with either file.

## 5. A tree model on the hydrophobic pattern

```
python backend/scripts/nes_dataset/train_nes_tree.py <predictor table CSV> \
    --aaindex <table>_aaindex.csv --esm <table>_esm_esm2_t6_8M_UR50D.npz \
    --out test_scores.csv [--model xgb|hgb] [--no-test]
```

XGBoost (or sklearn's HistGradientBoosting) on features computed only from the NES peptide and its protein
sequence: where the first and last hydrophobic (Phi: LIVFMWC) residue sit, how many there are, the gaps
between them and the longest run, the 3- and 4-residue spacings a class-1a NES has, Kyte-Doolittle of the
peptide and of the whole protein, the distances to both termini, the protein's length, and the peptide's
amino-acid composition. **No ScheMatiQ cell is a feature**: `leakage_check.py` shows that which cells a
paper filled in predicts the label, so those indicators would leak it.

Cross-validation and every choice happen on `split == "train"` (StratifiedGroupKFold by `split_group`);
`--no-test` stops there, and without it the `test` rows are scored once at the end.

Measured 2026-12-13, xgb, same command on three tables (see section 0 for the merge):

| table | train rows (1/0) | seq+pos | +AAindex | +ESM-2 8M `ctx` | held-out test | test n |
|---|---|---|---|---|---|---|
| 12-09 export | 407 (292/115) | 0.553 | 0.587 | **0.670** | 0.702 `[0.587, 0.812]` | 97 |
| 12-10 export | 413 (294/119) | 0.551 | 0.579 | **0.704** | 0.679 `[0.559, 0.795]` | 103 |
| merged | 515 (364/151) | 0.567 | 0.577 | **0.622** | 0.737 `[0.639, 0.826]` | 119 |

The first four columns are pooled out-of-fold AUC on train; the test column is that best model scored once
on the held-out rows, with a 95% bootstrap CI. Read the table with its CIs: the merge buys 26% more
training rows and the best test point estimate of the three, but **every test interval overlaps every
other**, so it is not evidence that the merged model is better - only that none of these is clearly worse.
The out-of-fold figure moves the other way (0.670 / 0.704 -> 0.622), and a test set of ~100 rows cannot
settle a difference of that size. What does reproduce across all three: ESM-2 `ctx` is worth +0.05 to
+0.13 over AAindex, and the hand-made hydrophobic features on their own barely clear 0.55.

A shuffled-label control runs beside every row of that table and scores 0.47-0.53, as it should.

Tests: `backend/tests/test_train_nes_tree.py`.

## 5b. Looking at the features with your own eyes

```
python backend/scripts/nes_dataset/pca_nes_features.py <predictor table CSV> \
    [--aaindex <table>_aaindex.csv] [--esm <table>_esm_<model>.npz]
```

Projects the labelled rows onto their first **three** principal components and writes a **self-contained
HTML page** (open it from disk - no server, no internet) plus a CSV of the coordinates. Drag the cloud to
turn it; the preset buttons look straight down one axis (PC1-PC2, PC1-PC3, PC3-PC2), and `spin` turns it
on its own. Hover a point for the protein, the peptide, its label, its split and fold. Points nearer the
eye are drawn larger and more opaque, which is the only depth cue a flat screen has. The strip under the
cube is the share of each class along PC1; there is a table view, a dark mode, and a 1-99 percentile cube
so a handful of outliers do not squash everything else into a blob - rows outside it are left out and
counted under the plot rather than drawn squashed against a wall.

It is a **picture, not a measurement**. The PCA never sees a label, but it is fitted on every labelled row,
test rows included, so nothing it prints is a held-out estimate and none of it may be quoted as model
performance. For each feature set it prints the variance each component carries, their one-axis ROC AUC,
and - as the bar the projection has to clear - the best single original feature by the same measure. On
`nes_merged_2026-12-13_predictor_v2.csv` (634 rows, 438/196):

| feature set | variance in the cube | PC1 AUC | PC2 AUC | PC3 AUC | best single feature |
|---|---|---|---|---|---|
| sequence + position (47) | 28.8% | 0.568 | 0.547 | 0.529 | `hyd_spacing_3` 0.608 |
| + AAindex (103) | 26.2% | 0.540 | 0.603 | 0.535 | `hyd_spacing_3` 0.608 |
| + ESM-2 in protein (423) | 19.1% | 0.574 | **0.630** | **0.613** | `esm_ctx_7` 0.660 |

No component beats the best single column, and the two classes overlap almost completely on every one of
the three feature sets. That is the honest picture of the problem, and it is consistent with the
out-of-fold numbers in section 5: the signal is real but thin, and it is not a direction two or three
components can hold. Worth noting what each axis is made of: PC1 of the hand-made set is pulled by
`hyd_frac`, `kd_mean` and `nes_kd_mean_minus_prot` - the table's main axis is *how hydrophobic the
peptide is*, not whether it is an NES, which is the same failure the reporter-carrier specificity test
measured in section 4c. PC3 is almost pure charge (`net_charge` +0.51, `n_pos` +0.34, `n_neg` -0.30) and
carries the least label signal of the three. Only in the ESM set do two components (PC2 0.630, PC3 0.613)
come close to a single column. Tests: `backend/tests/test_pca_nes_features.py`.

## 5c. Clustering - the test behind "the two classes overlap"

```
python backend/scripts/nes_dataset/cluster_nes_features.py <predictor table CSV> \
    [--aaindex ...] [--esm ...] [--kmax 8] [--pca 20] [--out <clusters CSV>]
```

The argument runs backwards from the usual one. If a working NES and a tested segment that failed were
two kinds of thing under our features, then a method that never sees a label should still find that
boundary, because it would be the dominant structure in the data. So: k-means at k = 2..8, Ward at the
same k, silhouette and inertia for whether there is any cluster structure at all, and the adjusted Rand
index and adjusted mutual information between the clusters and the label - both chance-corrected, with a
shuffled-label run printed as the floor. The wide blocks are clustered on 20 principal components,
because Euclidean distance in 423 dimensions is nearly uniform and k-means there measures little.

On `nes_merged_2026-12-13_predictor_v2.csv` (634 rows, 438/196, base rate 69.1% positive):

| feature set | best k by silhouette | silhouette | ARI vs label | ARI vs shuffled | positives per cluster at k=2 |
|---|---|---|---|---|---|
| sequence + position | 2 | 0.104 | +0.002 | +0.002 | 65% / 73% |
| + AAindex | 7 | 0.096 | +0.003 | -0.002 | 66% / 72% |
| + ESM-2 in protein | 4 | 0.161 | +0.012 | +0.013 | 65% / 80% |

Every ARI sits inside the shuffled-label floor, and the silhouettes (0.10-0.16) say the rows are one
cloud that k-means cut into k pieces, not k groups that were there. Ward agrees (ARI 0.006-0.012). **The
clusters are not the label.**

What they *are* is worth recording. The one grouping k-means lines up with at all is **peptide length**
(ARI 0.109 at k=2 on the hand-made features, versus 0.002 for the label): the biggest real structure in
our feature table is how long the peptide is. That is the same failure the carrier-window specificity
test measured in section 4c, seen from the unsupervised side.

**One lead, not a result.** In the ESM block at k=4, cluster 3 (65 rows, 49 distinct proteins, 41 split
groups - so not one family) is 43.1% positive against a 69.1% base rate, Fisher p = 6.5e-06, still
2.6e-05 after Bonferroni over the four clusters. It is not an artefact of one paper or one organism. But
the clustering was fitted on these same rows and this cluster was picked for being the most extreme, so
the p-value is optimistic; before believing it, the cluster assignment has to be computed on the training
folds alone and the enrichment checked on the held-out rows. Tests:
`backend/tests/test_cluster_nes_features.py`, which includes the control that the method DOES recover a
split that is really there - otherwise a null result would say nothing about the data, only about the code.

`pca_nes_features.py` runs the same k-means (k = `--clusters`, default 2) and the page can paint it
instead of the label, so the two splits can be laid over each other by eye.

## 5d. Testing a cluster the only way that counts

```
python backend/scripts/nes_dataset/cluster_holdout_check.py <predictor table CSV> \
    --esm <table>_esm_<model>.npz [--accessibility <accessibility CSV>] [-k 4] [--perms 2000]
```

Section 5c found one k-means cluster in the ESM block that looked enriched for negatives (43.1% positive
against a 69.1% base rate, Fisher p = 6.5e-06). That number could not be believed, for two reasons that
compound: the clustering was fitted on the same rows the enrichment was measured on, and the cluster was
picked for being the most extreme of four. This script removes both - the clustering (imputer, scaler,
PCA, centroids) is fitted on the training folds alone, the held-out rows are only transformed, the choice
of which cluster counts is made from the training folds' labels, and the null is a permutation that keeps
the clusterings fixed and reshuffles only the labels, so the "pick the most extreme of k" selection is
inside the null too.

**It did not replicate.**

| evaluation | rows | marked | positives inside | outside | verdict |
|---|---|---|---|---|---|
| pooled out-of-fold (train) | 517 | 85 | 77.6% | 69.9% | enriched the WRONG way; permutation p = 0.92 |
| held-out test rows | 117 | 16 | 25.0% | 65.3% | Fisher p = 0.0046, but contradicted by the above |

Out of fold, the cluster chosen for having the fewest positives on train comes back with *more* positives
than the rest, and the permutation null puts the observation at p = 0.92. The per-fold breakdown shows
why: three folds marked 3-7 rows each, one marked 69. The 16 test rows pointing the other way are one
small sample contradicted by the larger one. **The original p = 6.5e-06 was the selection effect**, and
section 5c's caution was right.

What the exercise did show is worth keeping. The marked set differs from the rest almost entirely in
*structure*, not in label:

| | in the set | the rest | Mann-Whitney p |
|---|---|---|---|
| `plddt_mean` | 87.6 | 75.4 | 4.6e-06 |
| `rsa_mean` | 0.295 | 0.404 | 1.9e-05 |
| `contacts_mean` | 78.2 | 52.0 | 8.2e-05 |
| `phi_rsa_mean` | 0.251 | 0.365 | 1.4e-04 |
| positives | 69.3% | 69.0% | - |

All four survive Bonferroni over the 22 columns tested. So ESM-2's `ctx` vector carries burial and
secondary structure - the cluster is "confidently folded, buried, contact-rich segments" - and that
grouping is orthogonal to whether the segment exports. That is independent support for reading the
AlphaFold accessibility columns of section 3 as a *feature* rather than as a filter, and it is consistent
with the burial result already recorded in memory. Tests:
`backend/tests/test_cluster_holdout_check.py`, including the control that a split which really is there
IS recovered out of fold.

## 5e. The 10 residues each side of the NES - built, measured, NOT adopted

```
python backend/scripts/nes_dataset/build_nes_flanks.py <predictor table CSV> \
    [--width 10] [--model facebook/esm2_t6_8M_UR50D]
python backend/scripts/nes_dataset/train_nes_tree.py <table> --esm ... \
    --flanks <table>_flanks_<model>.npz
```

Writes `nes_flank_left` and `nes_flank_right` - the 10 residues on each side of the NES, cut from
`protein_sequence` with the table's own coordinates - and with `--model` their ESM-2 vectors, read inside
the protein (the same `nes_window` the `ctx` vector uses, one ESM pass per row for both). On the merged
table: 547 rows with both flanks full, 87 short, 32 with no protein match.

**One caveat the output measures:** in 23.8% of rows a flank covers another row's annotated NES (23.5% of
positives, 24.5% of negatives - balanced, so not a label leak, but it hands the model a real NES as a
feature of a different row). `flank_overlaps_other_nes` counts it.

Measured over 5 independent fold assignments, pooled out-of-fold on the 517 train rows:

| block | dim | out-of-fold AUC |
|---|---|---|
| base (sequence + position) | 47 | 0.600 ± 0.013 |
| base + both flanks | 687 | 0.629 ± 0.022 |
| base + left flank only | 367 | 0.602 ± 0.020 |
| base + right flank only | 367 | 0.636 ± 0.020 |
| base + AAindex + ESM | 423 | **0.680 ± 0.023** |
| base + AAindex + ESM + flanks | 1063 | 0.656 ± 0.022 |
| flanks ALONE, no NES features | 640 | 0.615 ± 0.023 |

**Not adopted.** On the full model the flanks cost -0.024 ± 0.007, paired by fold assignment and
consistent across all five - 640 more columns on 517 rows, carrying information `ctx` already has
(self-attention lets the NES residues absorb their neighbours, which is what `ctx` is).

Two things worth keeping from it:

- **The flanks alone, never shown the NES, reach 0.615** - above the hand-made features computed on the
  NES itself (0.600), and level with ESM-2 on the isolated peptide (0.614). Folds are grouped by
  `split_group`, so this is not protein identity leaking: NESs sit in a characteristic *kind* of
  neighbourhood. Together with 5d (ESM's clusters are burial and structure) that points at the same
  place - the accessibility columns of section 3, as features.
- **The left/right asymmetry did not survive its control.** On all rows the right flank looked like the
  whole story (+0.036 vs +0.003 for the left). Restricted to the 395 rows whose flanks hold no other
  annotated NES, the two are the same within noise: right +0.026 ± 0.024, left +0.019 ± 0.022. The
  asymmetry was largely the 23.8% contamination. Do not quote it.

Tests: `backend/tests/test_nes_flanks.py` - the coordinate arithmetic (an off-by-one would put the first
NES residue in its own flank), the short-flank cases at either terminus, and the overlap counter.

## 5e-bis. Which clusters the model gets right, and the one it does not (2026-12-14)

Scores: the adopted run (`--aaindex --esm --accessibility --model ens --out`), so every train row carries
its out-of-fold score and every test row the score from the single fit on train. Sliced by the k-means
clusters `cluster_nes_features.py` wrote (they never saw a label, so slicing by them leaks nothing) and by
the MMseqs clusters of the split.

| ESM-2 cluster | n | positives | median pLDDT | median RSA | out-of-fold AUC (train) | pooled |
|---|---|---|---|---|---|---|
| 2 | 140 | 78% | 47.7 | 0.632 | **0.813** | 0.795 |
| 0 | 67 | 78% | 92.2 | 0.469 | 0.766 | 0.747 |
| 1 | 362 | 69% | 91.0 | 0.292 | 0.669 | 0.680 |
| 3 | 65 | 43% | 94.2 | 0.184 | **0.558** | 0.610 |

Cluster 2 is disordered and exposed - pLDDT 47.7 is below AlphaFold's own confidence floor - and it is the
easiest. Cluster 3 is the mirror: well-ordered, buried, short (median 10 aa), the only cluster where
negatives outnumber positives, and **the model is at chance inside it**. It does not score it randomly: it
pushes the whole cluster down (positives 0.365, negatives 0.305), so it has learned that these segments
are unlike an NES and cannot then tell which of them is one.

The clusters only name the effect; burial measures it, with no clustering in the way. Pooled AUC by the
fraction of the segment's residues that are buried:

| buried fraction | n | positives | AUC |
|---|---|---|---|
| 0.0-0.3 | 264 | 77% | 0.752 `[0.675, 0.817]` |
| 0.3-0.6 | 131 | 60% | 0.692 `[0.598, 0.778]` |
| 0.6-1.0 | 123 | 58% | **0.579** `[0.474, 0.681]` |

The 116 rows with no AlphaFold structure at all score 0.725, so this is burial, not missing data. Read it
against section 5f: accessibility was adopted because it is a strong feature, and this is the other face of
the same fact - the model's discrimination largely **is** exposure, so where every candidate is buried it
has little left to say. This is [[nes-burial-hypothesis-tested]] arriving from the other direction.

What does *not* separate: the AAindex clusters (k=7) run 0.665-0.742 out-of-fold, the sequence+position
clusters (k=2) 0.690 vs 0.723 - both inside the fold spread (per-fold 0.735 / 0.766 / 0.700 / 0.661, test
0.745), so nothing below about 0.07 should be read as a difference. Nor does family size: MMseqs singletons
score 0.705, clusters of 2-3 0.651, clusters of 4 and up 0.750 - a protein family the model has never seen
is not harder, and the big families are slightly easier because that is where the measured negatives sit.

Per protein, 36 split groups have >= 4 rows and both labels; the median within-group AUC is 0.764. Ordered
worst first: Phosphoprotein 0.000 (4 rows), MoKA 0.000 (6), BMAL1 0.333 (4), ZO-2 0.333 (4),
selenocysteine-specific elongation factor 0.500 (5), huntingtin 0.625 (6), alpha-tubulin 0.650 (12). Perfect
on DNA topoisomerase II alpha (14 rows, 3 positive), APC, NRF2, E2F4, RIP3. MoKA sits in cluster 3.

Reproduce with `cluster_perf.py` / `slice_perf.py` as run on 2026-12-14; both are short scripts over the
`--out` CSV joined to `<table>_clusters.csv` and `<table>_accessibility.csv`.

## 5e-ter. Trying to fix the buried slice - and what 99 rows cannot settle (2026-12-14)

Section 5e-bis found the model at chance on the buried segments. The slice holds **99 train rows, 59 of
them positive**. Everything below is 5 independent fold assignments (split groups whole) over those rows,
every arm scored on the same buried held-out rows. `xgb` and `ens` were both run, because they disagree.

| trained on | features | xgb | ens |
|---|---|---|---|
| generalist, every train row | 439 | 0.615 +/- 0.022 | 0.579 +/- 0.025 |
| generalist, every train row | 47 base | 0.597 +/- 0.029 | 0.610 +/- 0.018 |
| specialist, buried rows only | 47 base | 0.535 +/- 0.059 | **0.648 +/- 0.051** |
| specialist, buried rows only | 47 + accessibility | 0.538 +/- 0.082 | 0.640 +/- 0.037 |
| generalist + the buried NESs' mutants (107) | 47 base | **0.672 +/- 0.012** | 0.624 +/- 0.013 |
| specialist + the buried NESs' mutants | 47 base | 0.609 +/- 0.013 | 0.644 +/- 0.026 |
| generalist + every variant (886) | 47 base | 0.608 +/- 0.008 | 0.594 +/- 0.013 |
| buried rows duplicated 4x | 439 | 0.624 +/- 0.022 | 0.583 +/- 0.024 |

**Where the two models agree** - take these: the 16 accessibility columns *hurt inside the slice* (they are
near-constant there: every candidate is buried), so the base 47 beat the full 439 for `ens` and the
accessibility arm loses in both; throwing in **all** 886 variants does not help, as section 4b already
found; the slice tops out near 0.62-0.67 however it is trained, against 0.75 on the exposed rows; and the
best arm per model beats that model's own full generalist by 0.04-0.07.

**Where they disagree** - do not build on these: a specialist on the buried rows is the best thing `ens`
can do (+0.069 over its generalist) and the worst thing `xgb` can do (-0.062); the buried NESs' 107 mutants
are worth +0.075 to `xgb` and +0.014 to `ens`. Combining the two helps neither. With 74 buried rows in a
training fold and a per-arm sd that reaches 0.08, the choice of model is worth as much as the choice of
training set, which is what a slice this small looks like.

**The scarcity hypothesis, tested directly.** A learning curve - every exposed row kept, a growing fraction
of the 99 buried ones added:

| buried train rows given | xgb | ens |
|---|---|---|
| 0% | 0.580 +/- 0.026 | 0.595 +/- 0.023 |
| 25% | 0.593 +/- 0.047 | 0.597 +/- 0.035 |
| 50% | 0.591 +/- 0.037 | 0.583 +/- 0.028 |
| 75% | 0.611 +/- 0.019 | 0.583 +/- 0.020 |
| 100% | 0.614 +/- 0.017 | 0.582 +/- 0.019 |

`xgb` rises and has not flattened; `ens` is flat, with a slight downward drift. A matched-count control -
hold out 99 buried and 99 non-buried rows, then give one group back - says the same thing twice over: xgb
0.568 base / 0.599 with the buried / 0.586 with as many non-buried; ens 0.574 / 0.572 / 0.593. **So "there
are not enough NESs that look like this" is not established under the model we use**, and a buried training
row is not demonstrably worth more than any other row.

**Where more such rows could come from**, counted on the 2026-12-13 corpus, in case the question is reopened:
107 variant rows sit on 40 of the 123 buried NESs (30 positive, 77 negative) and need no curation;
116 trainable rows carry no AlphaFold measurement at all (83 have no model in the database, 32 no UniProt
match), which at the measured 23.7% buried rate hides perhaps 28 more - labels we already own, waiting on a
structure from ESMFold or the PDB; 177 curated papers with a local PDF have not been extracted
(0.77 rows/paper, so ~26 buried, ~15 of them positive); 1148 more local PDFs are unverified PubMed
candidates, only 42 with NES in the title. Of the 109 buried table rows with no label, 20 of the 27 in a
positive NESdb class come from a prediction tool and are refused by design, leaving about 7; the 519
labelled-but-untrainable rows hold 38 buried rows and every one is a duplicate or an overlap of a buried
NES already in. Reporter carriers would add buried *negatives*, which is not the short side, and the Kirli
set is the only protein-level evaluation there is - training on it would spend the measurement.

Scripts as run: `buried_experiment.py`, `buried_experiment2.py`, `buried_variants.py`, `buried_combo.py`.

## 5f. AlphaFold accessibility as a FEATURE - adopted

```
python backend/scripts/nes_dataset/nes_accessibility.py <predictor table> --out <table>_accessibility.csv
python backend/scripts/nes_dataset/train_nes_tree.py <table> --aaindex ... --esm ... \
    --accessibility <table>_accessibility.csv
```

Section 3 computed these columns; until now they were only ever read in analysis. `--accessibility` adds
sixteen of them to the model: `plddt_*`, `rsa_*`, `frac_rsa_lt25`, `sidechain_sasa_mean`,
`n_phi_in_segment`, `helix_frac`, `contacts_mean`, and the same over the Phi residues alone
(`ACCESSIBILITY_COLS` in `train_nes_tree.py`). The `af_*` columns are **not** in the whitelist: they say
how a segment was located, which is provenance, and provenance standing in for a label is the mistake
`prov_*` was written to avoid.

**Checked for a leak first.** 18.3% of trainable rows have no AlphaFold measurement (19.6% of positives,
15.3% of negatives, Fisher p = 0.22). A model given *only which accessibility cells are empty* scores
**AUC 0.499 ± 0.002** - emptiness says nothing about the label, so the NaNs are safe to hand the boosters.

Measured over 5 independent fold assignments, pooled out-of-fold on the 517 train rows:

| block | dim | out-of-fold AUC | paired gain |
|---|---|---|---|
| base (sequence + position) | 47 | 0.600 ± 0.013 | |
| base + accessibility | 63 | 0.645 ± 0.015 | **+0.046 ± 0.012** |
| base + AAindex + ESM | 423 | 0.680 ± 0.023 | |
| **base + AAindex + ESM + accessibility** | 439 | **0.699 ± 0.021** | **+0.019 ± 0.004** |
| base + AAindex + ESM + **Phi-only** accessibility | 428 | 0.682 ± 0.018 | +0.001 ± 0.008 |
| accessibility ALONE | 16 | 0.596 ± 0.018 | |

Positive in all five seeds both times, and the full-model gain has a spread of 0.004 - the most consistent
result in this file. Sixteen explicit columns beat 640 flank dimensions (section 5e, -0.024) and add to
320 ESM dimensions that section 5d showed already encode burial: saying it in sixteen numbers is what the
517 rows can use. **The Phi-only subset is worth nothing on its own** - it is the whole segment's
exposure that carries the signal, not the pockets'.

**And it does what it was chosen for - the specificity.** Same model, same carriers, with and without the
block (both on `_predictor_v2`, so the 43.9% recorded earlier against an older table is not the
comparison):

| threshold admits | carrier windows called NES, without | with | false calls per true one |
|---|---|---|---|
| 50% of real NESs | 22.7% | **9.4%** | 245 -> 101 |
| 80% of real NESs | 47.0% | **34.0%** | 317 -> 230 |
| 90% of real NESs | 66.6% | **45.9%** | 400 -> 276 |
| 95% of real NESs | 80.4% | 73.4% | 457 -> 417 |

Held-out test: ROC AUC 0.734 -> **0.744** [0.649, 0.827].

**The caveat to carry with it.** The carriers are globular folded proteins - over their windows
`rsa_mean` is 0.221 and `phi_rsa_mean` 0.117, against 0.406 and 0.371 over our NES rows. So accessibility
separates them partly because they are structurally unlike the human proteins NESs live in, which makes
them an easy negative on this one axis. The out-of-fold gain on held-out *human* rows, grouped by
`split_group`, is the independent evidence that the feature is not only that. A fair next test would be
human windows matched for accessibility.

### Which of the sixteen columns works, and what the feature really is

Three readings over the same 5 fold assignments (`base` 0.600 ± 0.013, `base + all 16` 0.645 ± 0.015):

| column | univariate AUC | mean, label 1 | mean, label 0 | base + it alone | all 16 minus it |
|---|---|---|---|---|---|
| `plddt_min` | 0.626 | 65.8 | 77.1 | **+0.045 ± 0.010** | +0.003 |
| `plddt_mean` | 0.627 | 73.9 | 84.0 | **+0.044 ± 0.012** | +0.004 |
| `frac_plddt_lt50` | 0.605 | 0.226 | 0.090 | **+0.044 ± 0.011** | +0.003 |
| `frac_plddt_lt70` | 0.617 | 0.377 | 0.188 | **+0.044 ± 0.009** | +0.002 |
| `sidechain_sasa_mean` | 0.625 | 67.4 | 53.9 | +0.036 ± 0.016 | +0.006 |
| `phi_rsa_max` | 0.618 | 0.566 | 0.460 | +0.035 ± 0.011 | +0.002 |
| `phi_contacts_mean` | 0.628 | 60.4 | 89.5 | +0.028 ± 0.012 | +0.002 |
| `phi_rsa_mean` | 0.621 | 0.387 | 0.283 | +0.027 ± 0.015 | +0.003 |
| `rsa_mean` | 0.613 | 0.416 | 0.337 | +0.024 ± 0.014 | +0.005 |
| `rsa_min` | 0.599 | 0.197 | 0.138 | +0.023 ± 0.011 | +0.006 |
| `contacts_mean` | 0.629 | 48.1 | 71.3 | +0.022 ± 0.010 | +0.002 |
| `frac_rsa_lt25` | 0.602 | 0.294 | 0.416 | +0.022 ± 0.016 | +0.000 |
| `phi_sidechain_sasa_mean` | 0.625 | 64.9 | 46.4 | +0.015 ± 0.014 | +0.001 |
| `phi_frac_rsa_lt25` | 0.603 | 0.384 | 0.537 | +0.014 ± 0.018 | -0.000 |
| `helix_frac` | 0.530 | 0.455 | 0.416 | -0.003 ± 0.014 | +0.002 |
| `n_phi_in_segment` | 0.508 | 5.13 | 5.25 | +0.000 ± 0.015 | +0.002 |

Read the last column first: **no single column is necessary** - removing any one costs at most 0.006,
inside the spread. They are near-interchangeable because they measure one thing. And four of them,
each **on its own**, recover the entire +0.046 of all sixteen: the four pLDDT columns. So the block is a
**disorder feature**. A positive sits where AlphaFold is unsure (pLDDT 73.9 vs 84.0), exposed (RSA 0.416
vs 0.337) and under-packed (48 contacts vs 71). `helix_frac` and `n_phi_in_segment` contribute nothing.

**The limit this puts on it, measured.** The disorder difference is **between proteins, not within one**:

| | positives | negatives | test | p |
|---|---|---|---|---|
| all 518 measured rows | pLDDT 74.0 | 83.9 | Mann-Whitney | 2.3e-05 |
| the 65 proteins holding **both** labels | 79.2 | 82.9 | Wilcoxon signed-rank | **0.54** (31/65) |

Within a protein it says nothing - RSA likewise (p = 0.90). So the feature answers "is this the kind of
region NESs live in", not "which segment of this protein is the NES". It helps a scan that ranks
segments across proteins, which is what the carrier specificity measures and what improved; it will not
localize an NES inside a protein that has one. This matches the burial result already in memory, and it
is also why the carrier gain must be read with care: carriers are globular (pLDDT high, `rsa_mean`
0.221), so they are rejected by the same between-protein rule.

Carrier windows are measured by their own run (`nes_carrier_windows.csv` ->
`nes_carrier_windows_accessibility.csv`, 7641 of 7641 measured, no missing models), and
`score_reporter_specificity.py` matches rows to measurements on accession + peptide + position rather
than on row order; `--accessibility` and `--carrier-accessibility` are refused unless given together.
Tests: `backend/tests/test_nes_accessibility_block.py`.

## 5g. The published NES predictors - run on our data, refitted on our data, and the control that undid it

```
python backend/scripts/nes_dataset/benchmark_published_predictors.py <predictor table CSV> \
    [--aaindex ...] [--esm ...] [--accessibility ...] [--repeats 5] \
    [--profiles resources/nes_predictors/NES_profiles.txt] [--out <scores CSV>]
```

Two published CRM1-NES predictors can be reproduced exactly, and both are *trainable*, so both can be
asked the question this section exists for: does our table make them better?

- **NESmapper** (Kosugi et al. 2014) - four 20 x 14 activity profiles (class 1a/3, 1b, 1c, 2) whose cells
  are export activities measured for mutants of a template NES, scored over 14-residue windows with a
  spacer-hydrophobicity penalty and a flanking-region factor.
- **Wregex** (Prieto et al. 2014 / 2016) - a regular expression whose capturing groups are the motif's
  slots, plus a PSSM with one column per group; six published definitions, each with its own matrix.
- **NetNES** (la Cour et al. 2004) is **not** here: its network weights were never published, the DTU
  server is out of commission, and the downloads are binaries for SunOS / IRIX. There is nothing to
  reimplement from.

`published_nes_predictors.py` holds both, transcribed from the authors' own source (NESmapper.pl;
Wregex.java, PssmBuilder.java, Trainer.java), with only the matrices read from
`resources/nes_predictors/` - see its `PROVENANCE.md` for where each file came from and under what
licence. The transcription is checked the sharpest way available: **each profile is built around a
template NES whose every cell IS that class's standard score, so feeding the template back must score
exactly 8, 4, 8 or 3** - which pins the row order, the column offset, the centring and the window
boundaries at once. A numpy scan does the real work and is asserted equal to the statement-by-statement
transcription of the Perl loop. Two quirks are reproduced on purpose: a peptide under 14 residues is
padded with leading S (so a bare 10-mer is read out of register), and `$charge` starts at -100 in the
released program, making the charge half of the flanking factor the constant 1.8 for every window - a
bug, but one that cannot change a ranking, and a comparison with the published tool has to be with the
published tool.

Each row is read twice, because the two answer different questions: `_pep` is the peptide alone, what you
get by pasting a sequence into the tool, and `_ctx` is the whole protein scanned, keeping the best window
covering the annotated segment - which is how both are meant to be run, since NESmapper's flanking factor
needs real neighbours and Wregex's regex needs the acidic residues just outside a tightly drawn peptide.
Segments are placed by matching the peptide in `protein_sequence` (coordinates only as a fallback, for
nes_accessibility.py's reason): 597 of 634 rows.

### 1. As published

| score | train, matched rows | all rows | hit | test, matched rows | all rows |
|---|---|---|---|---|---|
| NESmapper best, peptide | 0.596 | 0.596 | 100% | 0.386 | 0.386 |
| **NESmapper best, in protein** | **0.671** | 0.638 | 95% | 0.566 | 0.504 |
| NESmapper class-1a, in protein | 0.682 | 0.648 | 95% | 0.622 | 0.550 |
| Wregex "Recommended", peptide | 0.359 | 0.515 | **3%** | 0.750 | 0.501 |
| Wregex "Recommended", in protein | 0.489 | 0.550 | 17% | 0.583 | 0.516 |
| Wregex "Relaxed", in protein | 0.568 | 0.595 | 62% | 0.649 | 0.529 |

"all rows" counts a sequence the motif does not match as the lowest score, because that IS the tool's
prediction. **Read in protein, NESmapper is a real signal on this task** (0.671 on the rows it scores,
class-1a alone 0.682 - level with our 423-feature block). Read as a bare peptide it is barely above
chance, which is the padding quirk, not the method. **Wregex's regex is the binding constraint**: its
recommended definition matches 3% of our peptides and 17% of our segments in context, because our
boundaries rarely include the acidic residues it requires. Only the Relaxed definition reaches a useful
hit rate, and it ranks at 0.568.

### 2. Recalibrated on our data

A logistic regression on the predictor's own scores, fitted on the training folds, scoring the held-out
fold. Pooled out-of-fold over the 517 train rows, 5 independent fold assignments:

| the scores given to it | out-of-fold AUC |
|---|---|
| NESmapper, 4 class scores (peptide) | 0.617 ± 0.008 |
| **NESmapper, 4 class scores (in protein)** | **0.692 ± 0.002** |
| NESmapper, both readings (8) | 0.691 ± 0.005 |
| Wregex, 6 definitions (peptide) | 0.571 ± 0.006 |
| Wregex, 6 definitions (in protein) | 0.572 ± 0.006 |
| both tools, every score (20) | 0.659 ± 0.008 |

**Four numbers from a 2014 Perl script, reweighted on our rows, reach 0.692 ± 0.002** - what our 439
column block reaches (0.699 ± 0.021), at a spread ten times smaller. Hold that thought until subsection 6
below.

### 3. Refitted on our data, by the authors' own procedure

**Wregex: no.** The PSSM rebuilt inside each training fold exactly as `Trainer.buildPssm` does (log10 of
the weighted residue frequency per group, each column shifted so its best residue is 0), with the
published regex untouched:

| definition | reading | published matrix | ours | theirs + ours | rows matched |
|---|---|---|---|---|---|
| Recommended | in protein | 0.550 | 0.552 ± 0.001 | 0.552 ± 0.001 | 17% |
| Relaxed | peptide | 0.594 | 0.598 ± 0.003 | 0.596 ± 0.002 | 57% |
| Relaxed | in protein | 0.595 | 0.595 ± 0.004 | 0.595 ± 0.002 | 62% |

Every cell moves by at most 0.004. **The matrix was never the bottleneck - the regex is**, and no amount
of data changes a regex. A segment it does not match cannot be rescued by rescoring.

**NESmapper: yes, modestly.** Its cells are assay readings, so there is no frequency rule to refit; what
`fit_nesmapper_profiles` does instead is move each cell toward the log-odds our training folds give it,
`new = (1 - w) * published + w * scale * log-odds`, with cells no training window touched left alone:

| blend weight | peptide | in protein |
|---|---|---|
| 0.00 (the published matrix) | 0.596 | 0.638 |
| 0.25 | 0.632 ± 0.004 | 0.642 ± 0.004 |
| **0.50** | **0.642 ± 0.008** | **0.655 ± 0.007** |
| 0.75 | 0.630 ± 0.008 | 0.614 ± 0.006 |
| 1.00 (our data only) | 0.614 ± 0.009 | 0.597 ± 0.002 |

The curve has an interior maximum in both readings: **our 517 rows refine their matrices but cannot
replace them** - at weight 1 the model is worse than the matrix it started from. That is the clearest
"more data helps, up to a point" result in this file, and it is worth +0.046 (peptide) / +0.017 (in
protein) at the optimum.

### 4. Added to our model, and the control that undid most of it

With the trained profiles the tools look like the best feature block the project has found:

| block | dim | out-of-fold | paired gain | same, with the UNTRAINED profiles |
|---|---|---|---|---|
| base (sequence + position) | 47 | 0.600 ± 0.012 | | |
| published scores alone | 22 | 0.667 ± 0.013 | +0.067 ± 0.019 | 0.599 ± 0.017 (**-0.001**) |
| base + NESmapper | 57 | 0.668 ± 0.010 | +0.067 ± 0.008 | +0.028 ± 0.006 |
| base + Wregex | 59 | 0.611 ± 0.012 | +0.011 ± 0.008 | +0.010 ± 0.009 |
| full (base + AAindex + ESM + accessibility) | 439 | 0.700 ± 0.019 | | |
| full + NESmapper | 449 | 0.728 ± 0.018 | +0.028 ± 0.008 | **+0.007 ± 0.005** |
| **full + both** | 461 | **0.736 ± 0.016** | +0.035 ± 0.007 | +0.013 ± 0.004 |

Shuffled-label control 0.512. 0.736 is the highest out-of-fold figure in this file, and the gain is
positive in all five fold assignments.

**And it is mostly not real.** NESmapper ships two profile files: `NES_profiles.txt`, the activities as
assayed on mutants of four template NESs, and `NES_profiles_trained.txt`, the same profiles after the
authors **optimised them on experimentally confirmed NESs** - drawn from the same literature our table is
extracted from. A score built on the second can encode *membership in their positive set*, and our task
is exactly "proven NES versus tested segment that failed", so membership separates it perfectly. Our
folds cannot protect against this: the leak is through the external tool's training set, not through our
split. The last column of that table is the control - the same run with the assay-only matrix, which has
no database in it to memorise. **Two thirds to three quarters of every gain disappears**, and on the full
block what survives is +0.007 ± 0.005, the size this file elsewhere calls nothing.

The specificity test says the same thing more sharply. Carrier windows called NES at the threshold
admitting 80% of held-out real NESs, xgb, all on `_predictor_v2` with the accessibility block:

| profiles used | 50% recall | **80% recall** | 90% | 95% |
|---|---|---|---|---|
| no published block | 5.5% | 27.5% | 46.3% | 65.6% |
| + published, **trained** profiles | 2.4% | **16.9%** | 36.7% | 64.8% |
| + published, **assay-only** profiles | 3.1% | **26.5%** | 45.4% | 65.0% |

The trained matrix nearly halves the false calls (185 -> 114 per true one); the assay-only matrix leaves
them where they were. GFP, GST and MBP are certainly not in anyone's NES database, so a
membership signal would lift our positives and leave the carriers alone - which is precisely the shape of
these three rows. With `--model ens` (section 5), which already halves the false calls on its own, the
published block adds nothing at 80% recall either (14.4% -> 14.2%).

**What can and cannot be concluded.** The trained-versus-untrained difference cannot be fully resolved
with what is here: the authors trained those profiles because training improved them, so some of the
difference is genuine quality, and separating the two would need ValidNESs itself to ask whether the gain
is larger on rows that are in it. What the control does establish is a **leak-free lower bound** - a
matrix that never saw an NES database is worth +0.007 ± 0.005 on the full block and nothing measurable
on carrier specificity. **Do not adopt the published scores as features on the strength of the 0.736.**
Any number quoted from the trained profiles has to carry this paragraph with it.

### 5. How much of our data is new, relative to what they trained on

```
curl -o nesbase_db.html https://services.healthtech.dtu.dk/datasets/NESbase-1.0/db.html
python backend/scripts/nes_dataset/nes_training_overlap.py <predictor table CSV> \
    --nesbase nesbase_db.html --nesdb <nesdb_entries.json> --ignore-accession
```

The leak argument above rests on a claim about overlap, so the overlap is worth measuring rather than
asserting. **ValidNESs itself could not be obtained** - validness.ym.edu.tw does not answer, the Wregex
training FASTAs named in the headers of the shipped PSSMs (`ValidNES-DUBs-Ligases.fasta`, 410 input
motifs, and the rest) are in neither the repository nor the live server, and NESmapper's twelve
supplementary files turn out to be eleven figures and a copy of the program. Two reachable proxies
bracket it: **NESbase 1.0** (57 annotated NESs over 54 proteins, and ValidNESs states its entries "were
directly imported from NESbase"), and **NESdb** (238 NESs over 192 proteins, already in this project's
cache - a contemporaneous sibling of ValidNESs, which held 221 proteins).

Matching a row to a reference NES of the same protein on an identical ungapped stretch of 8 residues -
`compare_with_nesdb_regex_merged.py`'s criterion, where a shifted boundary is fine and a different
peptide is not:

| | positives | negatives | all rows |
|---|---|---|---|
| the protein is in a reference at all | 59.1% | 54.1% | 57.6% |
| **the NES itself is in a reference** | **31.5%** | **3.6%** | 22.9% |
| ...or in one on another protein | 43.6% | 4.6% | 31.5% |

Two things come out of it, pointing opposite ways.

**The data really is largely new: 68% of our positive rows are NESs neither reference holds** (300 of
438), even though 59% of their proteins are known. Extraction is finding segments in papers these
databases did not record, which is the thing the corpus was built to do.

**And the asymmetry is exactly the leak.** Membership separates our labels by +27.9 points - 31.5% of
positives against 3.6% of negatives - because a curated database records *validated* NESs and our
negatives are segments that were tested and failed. **The bare indicator "is this NES in a curated
database", used as a predictor on its own, scores ROC AUC 0.640 on these rows** - which is the
neighbourhood of NESmapper's own published 0.671, and far above the +0.007 its assay-only matrix is
worth. That is the mechanism, with a number on it. Both figures are LOWER bounds, since the real
training sets are larger than either proxy.

Tests: `backend/tests/test_nes_training_overlap.py` - the NESbase record layout (all sequence rows, then
all annotation rows, each with a running position that has to come off before the two are aligned),
TrEMBL and GenBank citations, and what counts as the same NES.

### 6. The one result here that stands on its own

The recalibration of section 2 does not depend on any of this being settled, and it is the finding worth
keeping: **NESmapper's four class scores, read in protein and reweighted on our training folds, reach
0.692 ± 0.002 out of fold from four columns**, against 0.699 ± 0.021 from 439. Even if a part of that is
their training set overlapping ours, the comparison it invites is about *shape*, not about who wins - a
model with 4 parameters and a spread of 0.002 is doing something our 439 columns are doing badly, and
section 5f already named what that is: the 14-residue window with the Phi pockets at fixed offsets is a
positional representation, and ours is not. That is the same conclusion section 4b of this file reached
from tested mutants (85% of abolished-export mutants lose the consensus fit) and section 5c reached from
clustering (the dominant structure in our features is peptide length). A 2014 activity matrix encodes
*which position* a residue sits at; `aa_L` does not.

**The obvious next move was tried and failed - see 5h.** Anchoring our own features on the frame that
matrix picks buys +0.003 to +0.006, and the diagnostic there says why: the frame is well determined
(two different matrices agree on the window for 87.2% of rows) but the negatives have it too (all four
Phi pockets filled in 46.0% of them against 55.4% of positives). So whatever those four columns are
doing, it is not simply "the residues are in the right places", and this paragraph should be read as a
question still open rather than as a direction already validated.

Tests: `backend/tests/test_published_nes_predictors.py` - the template identities, the numpy scan against
the transcribed loop, the strict-versus-inclusive spacer threshold, the constant charge term, Wregex's
score formula by hand, every PSSM against its regex's group count, both fitters, and the cached
`PublishedScorer` against the uncached methods cell for cell.

## 5h. Positional features anchored on the clean assay matrix - built, measured, NOT adopted

```
python backend/scripts/nes_dataset/nes_anchor_features.py <predictor table CSV> [--profiles ...]
python backend/scripts/nes_dataset/train_nes_tree.py <table> ... --anchor
python backend/scripts/nes_dataset/benchmark_published_predictors.py <table> ... --anchor
python backend/scripts/nes_dataset/score_reporter_specificity.py <table> --carriers ... --anchor
```

Section 5g ended on a conclusion with an obvious next move. Four NESmapper class scores reach
0.692 ± 0.002 where our 439 columns reach 0.699 ± 0.021, and what the matrix has that we do not is a
**register** - a 14-residue frame with the Phi pockets at fixed offsets. So: let NESmapper's matrix pick
the frame, and put our own features into it. Use the **assay-only** matrix (`NES_profiles.txt`), never
the program's default, so the anchor carries none of the database membership 5g measured; the anchor
reads no label, so it may be computed for a held-out row as freely as for a training one.

Four blocks, each priceable on its own: `cells` (14 - the chosen window's own profile values, NESmapper's
sum taken apart, so a window that is mildly wrong everywhere can be told from one that is badly wrong at
one pocket), `phi` (84 - one-hot of the residue in each of the four pockets of the winning class),
`chem` (42 - hydropathy, volume and charge at each frame position) and `frame` (10 - which class won,
where it sits, the spacer penalty, the margin over the runner-up).

**It does not work, on any reading of the data.** Pooled out-of-fold over the 517 train rows, 5
independent fold assignments, xgb:

| block | dim | out-of-fold | paired gain |
|---|---|---|---|
| base (sequence + position) | 47 | 0.600 ± 0.012 | |
| base + anchor: `cells` only | 61 | 0.603 ± 0.011 | +0.003 ± 0.006 |
| base + anchor: `phi` only | 131 | 0.607 ± 0.014 | +0.006 ± 0.006 |
| base + anchor: `chem` only | 89 | 0.582 ± 0.013 | **-0.018 ± 0.004** |
| base + anchor: `frame` only | 56 | 0.605 ± 0.015 | +0.004 ± 0.009 |
| base + anchor (all blocks) | 196 | 0.583 ± 0.015 | **-0.017 ± 0.011** |
| full (base + AAindex + ESM + accessibility) | 439 | 0.700 ± 0.019 | |
| full + anchor | 588 | 0.698 ± 0.022 | -0.003 ± 0.006 |

Carrier specificity goes the same way - at the threshold admitting 80% of held-out real NESs, carrier
windows called NES rise **27.5% -> 34.9%** with the block added to the accessibility model.

**Width is not the explanation, and that is what makes this interesting.** `cells` is 14 columns, the
same shape as the 16 accessibility columns that bought +0.046, and it buys +0.003. So the block is not
failing because 517 rows cannot carry it.

**Nor is the anchor unreliable.** Two independent checks: the assay-only and the database-trained
matrices pick the same window start for **87.2%** of rows (and the same class for 77.8%), and the margin
between the best class and the second best has a median of 4.0, under 1.0 for only 7.5% of rows. The
frame is a well-determined thing.

**The reason is that the negatives have the frame too.** All four Phi pockets come back filled by a
hydrophobic in **55.4% of positives and 46.0% of negatives** - a nine-point gap. Our negatives are
segments a paper put in the assay because they looked like NESs, so "the most NES-like frame in this
segment" lands on a plausible four-pocket motif in both classes. The register is real; *which residue
sits in which pocket* is not what separates a working NES from a tested one that failed. That is the
same sensitive-not-specific result as 4c and 5f, now shown to survive being made positional.

**Including where it should have worked.** Section 4b's positional gain was on multi-substitution
mutants, so the same blocks were measured on the variant rows, which is the task that compares a segment
against its own wild type:

| block | all 886 variants | the 454 with >=2 substitutions |
|---|---|---|
| base features (47) | 0.743 ± 0.014 | 0.700 ± 0.015 |
| base + anchor: `cells` | -0.003 ± 0.007 | +0.001 ± 0.005 |
| base + anchor: `phi` one-hot | +0.001 ± 0.010 | +0.001 ± 0.003 |
| base + anchor (all) | -0.013 ± 0.010 | +0.002 ± 0.002 |
| `phi` one-hot ALONE | 0.585 ± 0.005 | 0.604 ± 0.017 |

Nothing, on either slice.

**The tension with 4b, stated rather than smoothed over.** Section 4b reported one-hot at the Phi
positions at 0.714 ± 0.021 against 0.682 ± 0.023 for the hand-made features on its >=2 slice - the Phi
representation *ahead*. Here the same idea is far behind (0.604 against 0.700). Three things differ and
the comparison cannot separate them: 4b anchored on the consensus regex fit of
`nes_positional_features.py` rather than on NESmapper's matrix, 4b measured the Phi one-hot as a
standalone representation on a 268-row slice of an older table where this is a 454-row slice, and 4b's
gain came with ESM-2 supplying a further +0.044 on top of the anchor. What this section establishes is
narrower and is the part that bears on building a predictor: **anchoring on the published assay matrix
does not add to our features, on the table rows or on the mutants.**

Kept, not deleted: `--anchor` on `train_nes_tree.py` and `score_reporter_specificity.py`,
`--anchor-profiles` to swap the matrix, and the blocks switchable in `anchor_features`, so the
measurement can be repeated rather than rediscovered. Tests:
`backend/tests/test_nes_anchor_features.py` - the templates read from the profile file, the four Phi
pockets derived from them, and the identity that pins the frame (the 14 cell values plus the spacer
penalty plus the standard score must equal NESmapper's own score for that window).

## 5i. Markov models - the chain re-derives composition, the HMM does not

Two models in the same family, with opposite results. The point of keeping both is that the difference
between them is the whole lesson: what matters is not that the model is Markov, it is whether it keeps
the position.

### The chain - tested, not kept

A homogeneous k-th order chain over the peptide, scored as `log P(fg) - log P(bg)`, the foreground fitted
to the positive peptides of the training folds and the background either to those folds' whole protein
sequences or to their label-0 peptides. Over 5 independent fold assignments:

| | alone | added to the base features (0.595 +/-.020) |
|---|---|---|
| order 0 (= composition), bg = protein | 0.585 +/-.002 | -0.001 |
| order 1, bg = protein | 0.601 +/-.007 | +0.006 |
| order 2, bg = protein | 0.567 +/-.011 | |
| order 0 (= composition), bg = negatives | 0.617 +/-.009 | -0.003 |
| order 1, bg = negatives | 0.549 +/-.015 | -0.002 |
| order 2, bg = negatives | 0.507 +/-.017 | |

One number alone matches the whole 36-feature block, which is one more demonstration that this task is
being solved by composition - but **the transitions themselves add nothing**. Order 1 gains only against
the broad protein null and collapses against the measured negatives, which is a counting problem: a
first-order chain has 400 parameters, and the 368 positive peptides a training fold can use hold 4320
transitions (~11 each) against the 149 negatives' 1618 (~4 each). Order 2 is 8000 parameters and lands
back at chance, 0.507 +/-.017 against the negatives. A homogeneous
chain is also **position-blind by construction** - it is a composition model with dipeptide corrections -
and position is where everything measured in 4b says the signal is. Do not re-run it.

### The HMM - `nes_hmm.py`

The consensus itself as the state graph, which is the Markov model that does keep the position:

```
N* - Phi1 - X(1-3) - Phi2 - X(1-3) - Phi3 - X(1-3) - Phi4 - C*
```

the same `(a, b, c)` grid `PATTERNS` enumerates, with the spacers as insert states and free background
extension at either end. Fifteen states, eight emission distributions (four Phi pockets, three spacer
regions tied across their one to three positions, and one background shared by both flanks and **never
re-estimated**, which is what keeps the score a log-odds against a real null). Fitted by Baum-Welch on the
positive peptides of the training folds only, initialised towards LIVFMWC so EM refines the consensus
rather than hunting a permutation of the states - and so the fit is deterministic.

```
python backend/scripts/nes_dataset/nes_hmm.py <predictor table CSV> [--repeats 5] [--out <scores CSV>]
python backend/scripts/nes_dataset/nes_hmm.py <table> --windows <windows CSV> --window-out <CSV>
```

**What it learned, which is a result on its own.** All four pockets came out dominated by leucine
(Phi1 L 0.57, Phi2 L 0.51, Phi3 L 0.66, Phi4 L 0.54) with I, V, F, M behind it - the Phi set, recovered
from our rows and not put in. The spacers converged on `Phi-X(3)-Phi-X(2)-Phi-X(1)-Phi`: region 2 is
almost always exactly 2 (sp2_2 = 0.93, sp2_3 = 0.10) and region 3 almost always 1 (sp3_2 = 0.15), so the
tight spacer is **last** - the canonical forward class-1a arrangement, learned rather than assumed.

**The score beats composition, which nothing else here has done standalone.** All three fitted per fold
against the identical protein background, same folds, 5 fold assignments:

| standalone score | out-of-fold AUC |
|---|---|
| chain order 0 (= composition) | 0.585 +/-.002 |
| chain order 1 | 0.601 +/-.007 |
| **HMM log-odds** | **0.652** +/-.004 |

So the positional structure is worth **+0.067 over composition** and +0.051 over the dipeptide chain, as
one number with no classifier around it - above the base feature block's own 0.595 +/-.020. Baselines on
the same rows, for scale: peptide length 0.573, leucine count 0.567, whether the regex consensus fits at
all 0.527, mean hydropathy 0.428. On the **held-out test split, scored once: 0.620** (117 rows).

Summing over placements (`best_path=False`) gives 0.654 +/-.004, the same number: on a motif this sharp
the alternative placements contribute nothing, so which of the two is used does not matter here.

**It aligns the rows the regex cannot.** Viterbi placed the four pockets in **96.1%** of the table's rows
against the regex consensus's **75.6%** (99.1% against 77.8% on the test split). That was the stated
reason for building it - 4b's finding that the consensus fits 76% of table rows but only 16% of the
tested mutants, because the standard experiment alanine-scans exactly those positions.

**But the alignment is not where the value is.** Reading the slots off the Viterbi path - the same
columns as `nes_positional_features.py`, under an `hmm_` prefix, with no NO_MATCH state - *hurts*:

| feature block | out-of-fold AUC |
|---|---|
| base features | 0.595 +/-.020 |
| base + regex consensus | 0.599 +/-.012 |
| **base + HMM log-odds** | **0.602** +/-.020 |
| base + HMM Viterbi features | 0.582 +/-.017 |
| base + both consensuses | 0.595 +/-.019 |
| HMM Viterbi features alone | 0.563 +/-.009 |

+0.007 as an added column, inside the spread - the same wall every other representation has hit. The
likelihood is worth something; re-describing the slots it aligned is not.

**This lands on 5h's conclusion from the other side, which is what makes it worth trusting.** Section 5h
took its register from NESmapper's assay matrix and found `base + anchor (all blocks)` at 0.583 ± 0.015
against a 47-column base of 0.600 ± 0.012. Here the register is *fitted on our own positives* rather than
read off a published matrix, and `base + HMM Viterbi features` comes out at 0.582 ± 0.017 against a base
of 0.595 ± 0.020 - the same number, the same sign, from an anchor that shares nothing with that one. Two
independent ways of placing the four pockets, both of them well determined (87.2% agreement between the
two matrices there, 96.1% of rows aligned here), and describing what sits in the pockets hurts either
way. 5h's sentence stands as written: *the register is real; which residue sits in which pocket is not
what separates a working NES from a tested one that failed.*

What 5i adds to it is where the signal did turn out to be. Not in the register's contents but in the
**graded likelihood of the whole motif** - one number, 0.652 ± 0.004, above every standalone
representation 5h measured (`phi` one-hot alone, 0.585 ± 0.005) and above the base block itself. It
survives as a standalone score and is then absorbed to +0.007 when added to features that already
measure composition and Phi spacing, which is the honest reading of why both results are true at once.

### On the Kirli set it is the first model above chance where it counts

Same eval set (`kirli_eval_merged_2026-12-13.csv`), same script, against the tree model's window scores
as they stand on disk:

| aggregate | tree model | HMM |
|---|---|---|
| max | 0.656 | 0.617 |
| top5_mean | 0.667 | 0.617 |
| **max_minus_median** | 0.568 | **0.680** |
| max_z | 0.502 | 0.617 |

and within length quartiles, on `max_minus_median` - the number section 4 says to believe:

| quartile | tree model | HMM |
|---|---|---|
| 58-229 aa | 0.511 | 0.595 |
| 230-394 aa | 0.483 | 0.549 |
| 395-640 aa | 0.501 | 0.636 |
| 644-2799 aa | 0.520 | 0.629 |

The tree model sits at chance in every quartile and gets its 0.667 from length and composition; the HMM
is **above chance in all four**. Neither clears the 0.757 composition bar on `max` or `top5_mean`, and the
HMM structurally cannot: its flanks emit the background distribution itself, their length is geometric
with a fixed parameter, and `_null` takes that parameter back out, so the score is deliberately neutral to
both window length and composition (`test_the_score_does_not_move_when_the_window_is_padded` asserts the
padding invariance to 1e-9). It is measuring a different thing - whether a protein holds a standout
segment - and on the de-confounded question it is the first thing in this project that works. 1.78 million
windows score in 24 seconds.

It is also **NetNES's own model class** (la Cour et al. 2004), the one published predictor missing from
5g because its weights were never released - except that this one is fitted on our rows, so unlike
NESmapper and Wregex its score carries no training-set overlap with them.

Tests: `backend/tests/test_nes_hmm.py`. The central one plants a known motif in filler and asks the
fitted model for it back - its emissions, its spacer lengths, and the alignment Viterbi puts on a
held-out sequence - because a likelihood model is easy to write and hard to trust.

**Next, and not done here:** the two models disagree about which proteins rank high, so adding
`hmm_score` as a column to `score_windows.py` and re-running the protein level is the test that would say
whether they combine. On the table task it is worth +0.007, so expect little there.

## 5i. Why the model stalls at 0.70 while extraction keeps finding new data

```
python backend/scripts/nes_dataset/why_the_model_stalls.py <predictor table CSV> \
    [--aaindex ...] [--esm ...] [--accessibility ...] [--repeats 5]
```

Section 5g.5 found that 68% of our positive rows are NESs no curated database holds, and section 0 found
that 26% more labelled rows moved the protein-level score by -0.006. Put together those are a puzzle: the
corpus is genuinely growing and the model is not. Three explanations make different predictions, so this
script tells them apart rather than arguing about them.

### It is not that there are too few rows

Split groups sampled down, folds rebuilt inside each sample, 5 fold assignments per point, on the full
439-column block:

| share of split groups | rows | out-of-fold AUC |
|---|---|---|
| 25% | 125 | 0.637 ± 0.057 |
| 50% | 249 | 0.659 ± 0.054 |
| 75% | 387 | 0.694 ± 0.015 |
| 100% | 517 | 0.700 ± 0.019 |

The curve climbs and then flattens: the last step added 130 rows (+34%) for **+0.007**, about +0.005 AUC
per 100 rows at the right-hand end, against roughly +0.018 to +0.025 per 100 rows over the first two
steps. Read the small-sample points with their spreads (±0.05) rather than as precise values; what the
shape says is that the marginal row is worth about a quarter of what it was worth at 250 rows. Getting to
0.75 this way needs something on the order of a thousand more rows of the same kind, and section 0's
measured +26% -> -0.006 is the same statement from the other direction.

### It is not that the features cannot see an NES

Positives held fixed, the fold assignment held fixed, and the negatives swapped for the same number of
**ordinary windows of the same proteins** - drawn at the positives' own lengths, avoiding every annotated
segment, so nobody tested them and almost none can be a functional NES. Sequence + position features
only (47 columns), because arbitrary windows have no AAindex, ESM or AlphaFold columns; these two rows
are comparable with each other and not with the 439-column figures elsewhere.

| the negatives are... | out-of-fold AUC | false calls at 80% recall |
|---|---|---|
| the tested-and-failed segments (**the real task**) | 0.599 ± 0.013 | 66.7% |
| ordinary windows of the same proteins | **0.942 ± 0.010** | 7.5% |

**A gap of +0.343 on identical features.** The hand-made block is not blind to what an NES looks like -
given an ordinary window it is nearly perfect. What it cannot do is tell a working NES from a segment a
paper thought was worth putting in the assay. Those are two different problems, and the table measures
only the second.

### What the table is actually asking

That is the answer, and it is a property of how the corpus is built rather than a defect in it. A
negative in this table is a segment someone selected **because it looked like an NES** - the right
length, the hydrophobic spacing, often an alanine scan of a real one. So "proven NES versus
tested-and-failed" is a near-miss discrimination by construction, and the easy half of the problem, which
is most of a proteome scan, has already been solved by features that existed on day one.

It also explains the rest of this file in one sentence each: why accessibility helps (5f - it is a
between-protein feature, and the between-protein part is the easy half), why the published motif tools
only appeared to help (5g - a database-membership signal separates validated NESs from tested failures
exactly), why anchoring on a motif frame fails (5h - 46% of the negatives fill all four Phi pockets too),
and why clustering finds length (5c).

### And why the new rows do not land where the shortage is

| | positives | negatives |
|---|---|---|
| rows | 368 | 149 |
| distinct proteins | 291 | 99 |
| distinct split groups | 221 | 86 |
| distinct source documents | 258 | 87 |

Papers report what worked. **Extraction therefore returns positives**, and the merge was 72% positive
too, so a corpus that grows grows on the side that was never the constraint. The negative class is
learned from 86 independent groups and 87 papers, and the ten papers contributing the most negatives
account for 28% of them.

What it is **not**: label noise. No row is flagged as overlapping a segment with the opposite label, only
3 peptides carry both labels anywhere in the table (6 rows), and exactly 1 negative is a positive of the
same protein with 3 or fewer substitutions. The ceiling is not contradiction.

### The caution this puts on the 0.942

A balanced AUC flatters a scan. At the threshold admitting 80% of positives, the easy task still calls
**7.5%** of ordinary windows an NES - and one real NES sits in roughly 540 windows of a real protein, so
that is about **51 false calls for each true one**, the same order as the carrier-window figures of 5f.
So even the half of the problem that looks solved is not solved to the standard a proteome scan needs.
Both halves are open; they are just open for different reasons, and only one of them is short of data.

Tests: `backend/tests/test_why_the_model_stalls.py` - the easy negatives must avoid every annotated
segment of their protein (a random window that landed on a real NES would be a mislabelled positive and
would quietly deflate the contrast this section rests on), take their lengths from the positives, and
carry their protein's split group so the grouped folds still hold.

## 5j. Refilling a rejected column: phosphorylation, and which of the others could follow

```
python backend/scripts/nes_dataset/nes_phospho_features.py <predictor table CSV> \
    --uniprot --cache phospho_cache.json --evaluate --repeats 5 [--aaindex ... --esm ... --accessibility ...]
```

`leakage_check.py` rejected the ScheMatiQ columns as features because *how full a cell is* predicts the
label. That is a statement about where a value came from, not about what it means, which raises a fair
question: could a rejected column be **refilled from a label-blind source** until its blanks carry
nothing? This section answers it for one column and sorts the rest.

### What the blanks are actually worth

Filled-ness alone, over the 1153 labelled rows of the export, as a predictor of the label:

| column | filled, positives | filled, negatives | AUC of emptiness alone |
|---|---|---|---|
| Crm1 Dependence Of This Nes | 88% | 4% | **0.919** |
| Experimentally Validated Nes Sequence | 75% | 5% | 0.850 |
| Contradictory Evidence | 7% | 73% | 0.828 |
| Non Functional Tested Segment | 2% | 65% | 0.814 |
| Mutations In Nes Blocking Export | 68% | 5% | 0.813 |
| Experimental Evidence For Crm1 Mediated Export | 99% | 43% | 0.778 |
| Evolutionary Conservation Of Nes | 45% | 18% | 0.634 |
| Nearby Nes Candidate Within 6 Residues | 29% | 55% | 0.628 |
| Nes Buried In Protein Structure | 17% | 3% | 0.566 |
| **Phosphorylation Sites** | **19%** | **13%** | **0.533** |

14 of 40 columns have an emptiness that beats AUC 0.60 on its own. The rejection was right.

### The three kinds, because only one of them can be refilled

**Properties of the candidate.** True of the segment whoever looks, so an outside source can supply them
for every row and for a peptide nobody has seen. These are the refillable ones - and one has already
been done: `Nes Buried In Protein Structure` was 17%/3% filled and is now the AlphaFold accessibility
block of 5f, computed for every row, worth **+0.019 AUC and 47% -> 34% carrier false positives**. That is
the proof the idea works, and the reason the rest were worth checking. `Disorder Propensity` is also
already covered, since pLDDT is in that same block.

**Properties of the experiment** - `Crm1 Dependence Of This Nes`, `Reporter Sufficiency Test`,
`Nes Variants Tested`, `Mutation Experiment Level`, `Variant Numbering Basis`. These describe what the
experimenters did. **At prediction time there is no experiment**, so there is nothing to fill them from
and no value they could take; they are unusable whatever their blanks look like, and the top of the table
above shows what happens if that is forgotten.

**The label, restated** - `Nes Verdict`, `Nesdb Classification`, `Experimentally Validated Nes Sequence`,
`Non Functional Tested Segment`, `Contradictory Evidence`, `Crm1 Binding Affinity`. Never, under any
filling.

A column is safe when **the same label-blind procedure produces its value for every candidate** - not
when the blanks are gone. Imputing one of the bottom two kinds would remove the emptiness signal and
leave the worse one.

### Phosphorylation, done both ways

`Phosphorylation Sites` is the least leaky column in the table (0.533) and the most plausible biologically
- phosphorylation around a CRM1 NES modulates export both ways, blocking it from inside the hydrophobic
core and often helping it from just outside (NFAT, p53, FOXO, Cdc25). It is also filled for only 19% of
rows, so as reported it is useless. Two sources refill it, kept apart because their safety differs:

**Kinase consensus motifs** (CK2, CDK, proline-directed, PKA, AKT, GSK3, CK1, tyrosine) are a pure
function of the sequence - available for any novel peptide, identical at training and inference,
label-blind by construction, no network. They give up truth: a consensus match is a site a kinase *could*
use.

**UniProt curated MOD_RES**, 401 accessions fetched and cached, 230 of them (57%) carrying at least one
phosphosite. Real evidence, but annotation density measures how hard a protein has been studied, which is
the shape of thing that scored AUC 0.640 in 5g.5. So the script prints the study-bias check before it
prints any gain:

| indicator, used alone | AUC |
|---|---|
| protein has ANY annotated phosphosite | 0.514 |
| number of annotated phosphosites | 0.513 |
| annotated sites within 30 aa of the NES | 0.547 |

**Clean** - and worth understanding why, since it is the one leak check in this file that passes. Our
negatives come from the same NES papers as our positives, so both classes sit on equally well-studied
proteins and the study bias is shared rather than split. That is the difference from database membership,
where a curated entry means *validated* and the asymmetry is the whole point.

Each feature is the distance to the nearest site on the N side and on the C side kept apart (they do
opposite things, so one unsigned distance would average them away), counts within 5, 15 and 30 residues,
sites inside the segment, and site density over the protein. Every column is filled for every row whose
peptide can be located - 19% becomes 100%, which was the thing to test.

### And it does not help

| block | dim | out-of-fold | paired gain |
|---|---|---|---|
| base (sequence + position) | 47 | 0.600 ± 0.012 | |
| base + phospho: kinase motifs only | 121 | 0.587 ± 0.018 | **-0.013 ± 0.013** |
| base + phospho: UniProt only | 56 | 0.605 ± 0.014 | +0.004 ± 0.010 |
| base + phospho: both | 130 | 0.587 ± 0.017 | -0.013 ± 0.014 |
| full (439) | 439 | 0.700 ± 0.019 | |
| full + phospho: UniProt only | 448 | 0.697 ± 0.029 | -0.004 ± 0.010 |
| full + phospho: both | 522 | 0.698 ± 0.025 | -0.003 ± 0.008 |

The 9-column UniProt block is +0.004 ± 0.010, so width is not the excuse this time either - it is simply
noise. The 74 motif columns cost what 5e's flanks cost, for the same reason.

So the refilling worked and the feature did not, and 5i says why that was the likely outcome: a negative
here is a segment someone assayed because it looked like an NES, and phosphorylation context is another
property that a convincing-looking segment has about as often as a working one. The method is the
transferable part - **refill from a label-blind source, prove the study-bias indicator is at chance, then
measure** - and `nes_phospho_features.py` is the worked example of it.

### What is left worth refilling

Of the candidate-property columns, accessibility and disorder are done and phosphorylation is now
measured. **`Evolutionary Conservation Of Nes` is the one real remaining candidate**: filled for 45% of
positives against 18% of negatives (emptiness AUC 0.634, so the reported version is badly leaky), it is
not derivable from anything currently in the table, it needs an MSA rather than a lookup, and a genuine
NES ought to be better conserved than a segment that merely looks like one. `Nearby Nes Candidate Within
6 Residues` is computable too and carries the only inverted gap in the table (29% of positives against
55% of negatives), which is interesting enough to be suspicious - it most likely records that papers
discuss neighbouring candidates when the tested one failed, in which case it belongs to the experiment
kind and not to this list.

Tests: `backend/tests/test_nes_phospho_features.py` - the motif reports the acceptor residue rather than
the match start, every kinase's regex group is checked against 400 random residues, N-side and C-side
distances keep their signs, an absent side is NaN and not 0, the study-bias indicators are named `prov_`
so the pipeline drops them by name, and a warm cache does not touch the network.

## 6. Checks

```
python backend/scripts/nes_dataset/leakage_check.py <predictor table CSV with the aaindex columns>
python backend/scripts/nes_dataset/compare_embeddings.py <predictor table CSV>
python backend/scripts/nes_dataset/esm_protein_control.py <predictor table CSV> [model]
python backend/scripts/nes_dataset/score_control.py <predictor table CSV> [model short name]
```

- `leakage_check.py`: can a model tell the label from which cells are filled, or from a single column?
- `split_identity_check.py`: does a near-identical protein stretch cross a split group or straddle the
  train/test split? Seeds candidate pairs on exact 6-mers, which the pigeonhole argument makes complete
  for 20 residues at 90% (at most 2 mismatches cannot touch all three blocks of 6-7), verifies each on the
  diagonal the seed fixes, and drops low-complexity windows by residue entropy so a His tag or polyQ is
  not called homology. Tests: `backend/tests/test_split_identity_check.py`.
- `compare_embeddings.py`: out-of-fold ROC AUC of every representation, grouped by `split_group`.
- `esm_protein_control.py` + `score_control.py`: the control that the ESM gain comes from the NES in its
  context and not from the protein's identity (it embeds the whole protein, and a random stretch of the
  same length from the same protein).

Tests: `backend/tests/test_build_nes_predictor_table.py` (`cd backend && ../.venv/Scripts/python -m pytest
tests/test_build_nes_predictor_table.py`).
