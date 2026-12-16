# Is the NES predictor's 0.70 a label-quality problem?

A self-contained answer to the question put to us on 2026-12-15, written so it can be read without the
pipeline README. Everything here was measured on 2026-12-15/16 against the merged 2026-12-13 extraction,
648 trainable rows (451 positive, 197 negative). The long-form versions are README sections 4f-4i.

---

## The question

> The question is the reliability of the label. What is being predicted, a sequence of what length? Could you
> build a small, high-quality set of say 30-40 NESs at high reliability (not only NES, but where you check by
> hand that there is decisive evidence they bind at the right site, and so on) and see what the performance
> is on those alone? 0.7 is low, but it could come from errors in the labels / from using XGBoost? something
> else? / from mapping to language models? other features? / that is, if I had 30% labelling errors, I have
> no chance of passing 70% (hand-waving).

The hand-waving arithmetic is right, and worth taking seriously, so we measured all three parts of it: how
much noise would be needed, how much noise we have, and what the model scores where the labels are beyond
dispute.

---

## 1. What is being predicted, and on what

A row is one segment of one protein with a binary label. Positive: a segment the paper showed leaves the
nucleus by CRM1/XPO1. Negative: a segment the same literature tested and found not to export. The window is
the peptide as the paper prints it - **median 11 residues**, interquartile range 10-15 for positives and 9-13
for negatives, 94% between 8 and 25, full range 5-84.

Length is not the signal: **length alone scores AUC 0.558.** But it is not nothing either, which is why the
length band is one of the gold-set criteria below.

The model is a rank-mean ensemble of three families - scaled logistic regression, an RBF SVM and XGBoost -
over 439 columns: 47 sequence and position features, 56 AAindex principal components, 320 ESM-2 (8M)
context dimensions, 16 AlphaFold accessibility columns. Evaluation is out-of-fold ROC AUC over
StratifiedGroupKFold on a split group that combines MMseqs cluster, protein and NES identity, with PCA fitted
inside training folds only. The headline number is **0.717 ± 0.005**.

So: not XGBoost alone, and not a single feature family. The ensemble is already there, and the language
model is already in the stack - ESM-2 is worth about +0.05 of the 0.717, accessibility a further +0.019.

---

## 2. How much noise would it take

Flip a given fraction of the 648 labels at random and re-run everything. Two readings of each fit: against
the clean labels (what the noise cost the model) and against the noisy labels (what a table that bad would
report to us).

| flipped | scored on clean labels | scored on the noisy labels |
|---|---|---|
| 0% | 0.717 ± 0.005 | 0.717 ± 0.005 |
| 5% | 0.714 ± 0.008 | 0.689 ± 0.010 |
| 10% | 0.689 ± 0.012 | 0.632 ± 0.006 |
| 20% | 0.653 ± 0.004 | 0.566 ± 0.011 |
| 30% | 0.623 ± 0.014 | 0.576 ± 0.016 |

30% flips cost **0.142 AUC** as measured, a slope of 0.0047 per 1% flipped. Inverted linearly, a true 0.90
would need about **39%** wrong labels to read as our 0.718.

Two caveats, pulling opposite ways. A stronger underlying signal loses *more* per flip, so the true figure is
below 39% - we would put the honest range at 15-25%. And random flips are a **lower bound** on damage,
because real extraction noise is correlated - one misread figure, one bad paper, one protein - and correlated
noise hurts more than the same quantity scattered.

Either way the hypothesis becomes a measurement rather than an argument: is our error rate nearer 5% or
nearer 30%?

---

## 3. The high-reliability set

Built on criteria that are independent of the model, and mostly independent of each other. A row qualifies
only if the residues themselves can be checked, not merely because a verdict column says "proven".

| criterion | rows (of 648) |
|---|---|
| NESdb lists this same NES for this protein, by sequence | 208 |
| UniProt: the peptide really is at the residues the row states | 317 |
| CRM1 evidence tied to *this segment*, not to the whole protein | 402 |
| a reporter assay (the segment moved a reporter out) | 283 |
| mutating the segment changed localisation | 336 |
| length 8-25 | 606 |

**133 gold positives**, 97 of them with a reporter assay *and* a mutation, across 97 split groups and 112
proteins, median length 11. The request was for 30-40; the table supports four times that, which is itself an
answer about extraction quality.

**82 gold negatives.** This is the side nobody asks for, and it turns out to be the side that matters: a
segment the paper actually cut out and tested, which did not export, with the residues verified. 47 groups,
54 proteins.

---

## 4. What the model scores on them

One out-of-fold score vector over all 648 rows - the model never sees the gold flags, and no split group is
on both sides - then sliced. Three independent fold assignments:

| comparison | n | AUC |
|---|---|---|
| everything (the number we quote) | 451+ / 197− | 0.717 ± 0.005 |
| **gold positives vs gold negatives** | 133+ / 82− | **0.757 ± 0.011** |
| reporter AND mutation vs gold negatives | 97+ / 82− | 0.752 ± 0.010 |
| gold positives vs ordinary negatives | 133+ / 115− | 0.673 ± 0.015 |
| ordinary positives vs gold negatives | 318+ / 82− | 0.771 ± 0.003 |
| ordinary vs ordinary | 318+ / 115− | 0.686 ± 0.003 |

Gold against gold is **+0.040** over the headline. The decomposition is the interesting part: swapping only
the positives is **−0.013**, swapping only the negatives is **+0.085**. The entire gain, and more, is on the
negative side. Our best-documented positives are classified no better than the ordinary ones - slightly
worse, in fact, which fits the picture in §6: the canonical NESs are the well-studied ones, and well-studied
is not the same as easy.

---

## 5. And the gain is selection, not corrected labels

The tempting reading of +0.085 is "the gold negatives have cleaner labels, so this is noise we removed". It
does not survive the control.

Separately we had found that **8.0% of our peptides differ from the protein sequence by one or two letters** -
Rev `CLPPLERLTL` where UniProt reads `QLPPLERLTL`, and the same in AMPK, septin-2, APC. (Of 602 rows with
both a peptide and a sequence: 533 verbatim, 48 off by 1-2, 21 matching nothing - isoform, paralog or
species.) This is transcription noise in the model's central feature, and it is repairable label-blind,
because the protein sequence is not an extraction product: snap each peptide to its best-matching window.

We built that repair and measured it. **43 rows changed; the model moved by −0.003 ± 0.003**, better in 1 of
3 fold assignments. (Three rows were refused as deliberate mutants, where snapping would have restored the
wild-type residue from an engineered alanine.)

If repairing residues is worth nothing, residue noise cannot be what the +0.085 recovers. What it is instead:

| | median out-of-fold score | above the positive median (0.493) |
|---|---|---|
| positives | 0.493 | — |
| gold negatives | 0.305 | 15% |
| ordinary negatives | 0.367 | 26% |

And the ordinary negatives split by *why* they failed the gold bar:

| reason | n | median | above pos. median |
|---|---|---|---|
| the check never ran (protein absent from NESdb) | 75 | 0.357 | 25% |
| peptide not in the protein at all | 22 | 0.353 | 23% |
| peptide in the protein, but elsewhere | 6 | 0.414 | 33% |
| **peptide at the stated residues** (excluded on another criterion) | 5 | **0.477** | **40%** |
| numbering differs | 5 | 0.297 | 40% |
| only a residue range, no peptide | 2 | 0.435 | 0% |

The gold negatives are simply **easier**: somebody chose that segment, cut it out, and watched it fail. The
ordinary negatives are the hard ones. Note the fourth row: the five negatives that *are* residue-verified and
merely missed another criterion score **highest of the whole group**. Verification is not what separates
these sets. Difficulty is.

Their labels, meanwhile, are sound: of the 115 ordinary negatives, 111 carry the verdict `Proven not NES` and
106 the class `Not an NES`.

### A correction to the criterion itself

The residue check used above comes from our NESdb comparison, and it only runs on a row whose protein was
matched to a NESdb entry - the sequence it reads is NESdb's copy, or a FASTA fetched by that entry's
accession. Two consequences, found on re-reading the code:

* The gold filter was partly **"is this protein in NESdb"**, not purely "are the residues right". That makes
  the +0.085 *more* clearly a selection effect, not less.
* The 75 blanks are rows the check **never ran on** (46 not in NESdb, 28 matched by name only), not rows
  that cannot be checked. 70 of the 75 carry a protein sequence and an accession in our own table.

Re-checking every negative against the protein sequence we already hold:

| | all 197 negatives | the 115 ordinary |
|---|---|---|
| peptide at the stated residues (within 2) | **129** | 64 |
| peptide in the sequence, no coordinates to compare | 13 | 13 |
| peptide elsewhere in the sequence | 24 | 7 |
| peptide not in our sequence | 26 | 26 |
| no sequence in our table | 5 | 5 |

53 of the 75 do verify. And of the 22 `peptide not in the protein`, 3 sit at the stated residues in our
sequence and 8 match it verbatim; one, APC `KQAAVNAAVQRVQLPDA`, is 4 residues from wild type with an alanine
among them - a deliberate mutant, a correct negative whose peptide *should* not match.

The gold-set AUCs are unaffected - the set is what it is. What has to be withdrawn is the stronger claim that
most of our negatives are unverifiable. **129 of 197 verify.** The real gap is narrower: 26 whose peptide is
nowhere in our sequence, 24 at a different position, and no column that records which of those a row is.

---

## 6. Where the ceiling actually is

The same features, with the positives and the folds held fixed, score **0.942** against ordinary windows of
the same proteins at the positives' own lengths, and **0.599** against the segments the literature tested and
found not to export. A gap of +0.343 on identical features.

That one fact reframes everything above. A negative in this table is a segment somebody assayed *because it
looked like an NES*. The task is a near-miss discrimination, and the near misses are concentrated exactly in
the negatives we cannot verify. The learning curve agrees: 25/50/75/100% of split groups gives
0.637 / 0.659 / 0.694 / 0.700, and the last 130 rows bought +0.007. Two independent additions of recovered,
evidence-backed rows bought +0.004 and +0.002.

The 0.942 should not be read as a solved scanner, either: at 80% recall it still calls 7.5% of ordinary
windows an NES, which at ~540 windows per protein is about 51 false calls per true one. Balanced AUC is the
wrong statistic for a genome scan.

---

## 7. Answer

| | |
|---|---|
| the highest-reliability subset, both sides | **0.757** |
| what the noise curve says cleaning 8-10% would buy | +0.04 to +0.08 |
| what repairing the residues actually bought | **−0.003** |
| best redefinition of the window tried | **+0.002** |
| a true 0.90 would require | ~15-25% wrong labels |

The suspicion is sound as reasoning and fails as measurement. We do not have a 30% error rate; the verifiable
error fraction is around 5-10%, and it sits where the model cannot see it - the features are composition and
language-model aggregates, which do not register one conservative substitution inside an 11-mer. 0.757 on the
gold set is a real improvement over 0.717 and nowhere near 0.85-0.90.

What *is* supported is the narrower version of the same intuition: **the negatives are the weak side of the
table.** Not because they are mislabelled - 129 of 197 have their peptide exactly where the row says, and
111 of the 115 ordinary ones carry an explicit `Proven not NES` - but because they are the near misses, and
because nothing in the table records which of them were ever checked, or against what.

So the recommendation is not a cleaning pass. It is a column: a `Residue Verification` field in the
extraction schema, saying for every row whether the residues are verified, found elsewhere, not found, a
deliberate mutant, coordinates only, or without a reference sequence. It would not raise the score. It would
tell us what the score was measured on - and the correction in §5, where a check that quietly only ran on
NESdb proteins was read for a day as a property of 75 rows, is the argument for it. Written as
`nes_table_schema_v10_residue_verification.json`; nothing has been re-extracted with it.

---

## What was tried and rejected along the way

Recorded so the same ground is not covered twice. Each has a README section with the numbers.

| | result |
|---|---|
| more extraction (+26% rows, merged exports) | −0.006 at protein level |
| rows recovered from the evidence cells (20 rows) | +0.004 |
| mining an older export for missed NESs | 13 of its 15 unique positives are wrong by the sequence |
| importing the coordinate window instead of the peptide | **−0.024** |
| the coordinate window where it corroborates the peptide | +0.002 |
| snapping peptides to the protein sequence | −0.003 |
| tested mutants as extra rows | −0.06 |
| NLS segments as negatives | rejected: composition separates NLS from NES at 0.988 |
| published predictors as features | +0.007 once their training overlap is removed |
| flanking residues (10 each side) | −0.024 |
| anchoring features on the hydrophobic frame | +0.003 |
| AlphaFold accessibility | **+0.019, adopted** |
| the three-family rank ensemble | **adopted**, nearly halves carrier false positives |
