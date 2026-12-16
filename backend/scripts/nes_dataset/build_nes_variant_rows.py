"""Unpack 'NES Variants Tested' into one row per tested variant: the hardest labelled rows available.

Every row of the predictor table is one NES, and each paper's mutants of that NES sit packed inside a
single cell, ' ;; '-separated. Nothing read that cell until now, so the most informative rows in the
corpus were never rows at all. A variant that abolished export is a negative whose composition is matched
to a positive by construction and differs from it in a few residues - the decision boundary itself. A
variant that kept working is the mirror: a hard positive.

  Abolished export      -> label 0
  No change             -> label 1   (mutated and still exports)
  Increased export      -> label 1
  Reduced export        -> left out by default; --include-reduced makes it 0
  Not interpretable     -> left out

An experiment, never a prediction. A variant is only as good as the NES it was made in, so the parent row
must pass every test the predictor table already applies to a positive, and two more:

  * its "Source Of Nes Boundaries" must not name a prediction tool (the same FROM_PREDICTOR rule
    build_nes_predictor_table.py uses: a segment a predictor chose can never enter training, whatever the
    experiment showed),
  * its "Nesdb Classification" must not be "Predicted only",
  * it must carry label 1 in the predictor table - "the mutation abolished export" means nothing unless
    the unmutated segment was shown to export.

Where the variant's sequence comes from. The paper prints it in only some records; for the rest it gives
the notation alone ('L77A/L85A/L87A'). Those are rebuilt from the protein sequence, and the rebuild
checks itself: the residue the notation names must be the residue standing at that position, or the
paper numbered from another isoform and the record is dropped. Deletions ('delta 82-111') are dropped
too - they change the window's length, which is a feature.

Two mistakes this guards against, both of which would put a row in with a label that contradicts its
features:

  * a mutation OUTSIDE the parent NES. Its peptide is then the parent's peptide unchanged, so the table
    would hold the same sequence labelled 1 and 0. Every substitution must fall inside the parent window.
  * a printed sequence identical to the parent's. Same contradiction, so it is dropped.

Grouping. A variant inherits split_group, cluster_id, group_id, fold and split from its parent row, so a
mutant can never be scored by a model that trained on its own wild type. Without that these rows would
raise every number and mean nothing.

Features come from build_nes_decoys.sequence_features, run on the variants and the existing rows
together, so a variant's features are computed exactly as a decoy's and a positive's are.

Usage:
  python backend/scripts/nes_dataset/build_nes_variant_rows.py <predictor table CSV> \
      --source <ScheMatiQ export CSV> --out nes_variants.csv
"""
from __future__ import annotations

import argparse
import re
import sys
from collections import Counter
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_decoys import sequence_features                      # noqa: E402
from build_nes_predictor_table import FROM_PREDICTOR                # noqa: E402

VARIANTS = "Nes Variants Tested"
BOUNDARIES = "Source Of Nes Boundaries"
CLASSIFICATION = "Nesdb Classification"
PEPTIDE = "Nes Peptide Sequence"

AA = set("ACDEFGHIKLMNPQRSTVWY")
RECORD_SEP = " ;; "
FIELD_SEP = "|"
SUBSTITUTION = re.compile(r"^([A-Z])(\d+)([A-Z])$")
DELETION = re.compile(r"^\s*(delta|Δ)\s*\d+\s*[-‐-―]\s*\d+\s*$", re.I)

OUTCOME_LABEL = {
    "abolished export": "0",
    "no change": "1",
    "increased export": "1",
}
REDUCED = "reduced export"

# Written for provenance, and NOT features: they are filled for a variant and empty for every other kind
# of row, so "is this cell empty" would name the label. Drop them before training.
PROVENANCE = ["prov_variant_change", "prov_variant_outcome", "prov_sequence_source",
              "prov_parent_peptide", "prov_parent_row", "prov_n_mutations",
              "prov_source_document"]


def parse_records(cell: str) -> list[list[str]]:
    """The cell's ' ;; '-separated records, each split on '|' into its five fields."""
    out = []
    for rec in cell.split(RECORD_SEP):
        fields = [f.strip() for f in rec.split(FIELD_SEP)]
        if len(fields) >= 3 and fields[0]:
            out.append(fields)
    return out


def clean_peptide(text: str) -> str:
    """The text as a peptide, or '' when it is not one (e.g. 'not given')."""
    pep = re.sub(r"\s+", "", (text or "")).upper()
    return pep if len(pep) >= 5 and set(pep) <= AA else ""


def failure_kind(reason: str) -> str:
    """The reason a rebuild failed, as one of a few buckets rather than one bucket per mutation."""
    if "outside the NES window" in reason:
        return "the mutation sits outside the NES segment we hold, so the window would be unchanged"
    if "the protein has" in reason:
        return "the paper numbered from another isoform (the named residue is not at that position)"
    if "outside the protein" in reason:
        return "the position is past the end of the protein sequence"
    if "not a plain substitution" in reason:
        return "the change is not a plain substitution (insertion, swap, or free text)"
    return reason


def apply_substitutions(change: str, protein: str, start: int, end: int,
                        widen: int = 0) -> tuple[str, str, int, int, str]:
    """(variant peptide, reason it failed, window start, window end, the mutated protein).

    start/end are the parent window, 0-based [start, end). Each substitution is checked against the
    protein sequence before it is applied: if the residue the notation names is not the one standing
    there, the paper numbered from a different isoform and nothing can be rebuilt.

    A substitution outside the window is a problem, because the window's own residues would then be the
    parent's unchanged and the table would hold one sequence labelled both 1 and 0. With widen = 0 such a
    record is refused. With widen = N the window is stretched to cover a mutation at most N residues
    beyond it, on the reading that the placement was a little too tight; further out than that, the
    mutation is taken to be a separate determinant rather than part of this NES, and still refused. The
    caller must build the parent peptide over the SAME stretched window, or the pair stops being matched."""
    parts = [p for p in re.split(r"[/+,]", change.replace(" ", "")) if p]
    if not parts:
        return "", "no substitution in the notation", start, end, ""
    residues = list(protein)
    positions = []
    for part in parts:
        m = SUBSTITUTION.match(part.upper())
        if not m:
            return "", f"not a plain substitution: {part}", start, end, ""
        was, pos, now = m.group(1), int(m.group(2)), m.group(3)
        if not 1 <= pos <= len(protein):
            return "", f"position {pos} is outside the protein ({len(protein)} aa)", start, end, ""
        if protein[pos - 1] != was:
            return "", f"{part}: the protein has {protein[pos - 1]} at {pos}, not {was}", start, end, ""
        residues[pos - 1] = now
        positions.append(pos)

    lo, hi = min(start, min(positions) - 1), max(end, max(positions))
    stretch = (start - lo) + (hi - end)
    if stretch > widen:
        outside = [p for p in positions if not start < p <= end]
        return ("", f"{outside[0] if outside else '?'} is outside the NES window "
                    f"{start + 1}-{end} by more than {widen}", start, end, "")
    lo, hi = max(lo, 0), min(hi, len(protein))
    mutated = "".join(residues)
    return mutated[lo:hi], "", lo, hi, mutated


def build(table: pd.DataFrame, source: pd.DataFrame, include_reduced: bool,
          widen: int = 0) -> tuple[pd.DataFrame, Counter]:
    why = Counter()
    rows = []
    widened_parents: dict[tuple, str] = {}
    for i in table.index:
        cell = str(source.at[i, VARIANTS] or "").strip()
        if not cell:
            continue
        records = parse_records(cell)
        if not records:
            why["cell could not be parsed into records"] += 1
            continue

        # ---- the parent must be a proven, experimentally defined NES
        if FROM_PREDICTOR.search(str(source.at[i, BOUNDARIES] or "")):
            why["parent's NES boundaries came from a prediction tool"] += len(records)
            continue
        if str(source.at[i, CLASSIFICATION] or "").strip().lower() == "predicted only":
            why["parent is classified 'Predicted only'"] += len(records)
            continue
        if str(table.at[i, "label"]) != "1":
            why["parent is not a labelled positive NES"] += len(records)
            continue
        protein = str(table.at[i, "protein_sequence"] or "")
        parent_pep = str(table.at[i, "nes_peptide"] or "")
        try:
            start = int(float(table.at[i, "nes_start"]))
            end = int(float(table.at[i, "nes_end"]))
        except (TypeError, ValueError):
            why["parent NES has no placement in its protein"] += len(records)
            continue
        if not protein or not parent_pep or end <= start:
            why["parent NES has no placement in its protein"] += len(records)
            continue

        for fields in records:
            change, printed, outcome = fields[0], fields[1], fields[2]
            key = outcome.strip().lower()
            if key == REDUCED and include_reduced:
                label = "0"
            elif key in OUTCOME_LABEL:
                label = OUTCOME_LABEL[key]
            else:
                why[f"outcome not usable: {outcome.strip() or '(empty)'}"] += 1
                continue
            if DELETION.match(change):
                why["a deletion, which changes the window's length"] += 1
                continue

            pep = clean_peptide(printed)
            origin = "printed in the paper"
            lo, hi, here_parent = start, end, parent_pep
            if not pep:
                pep, reason, lo, hi, _mut = apply_substitutions(change, protein, start, end, widen)
                origin = "rebuilt from the protein sequence"
                if not pep:
                    why[f"not rebuilt: {failure_kind(reason)}"] += 1
                    continue
                # The pair is only matched if the parent is read over the same window.
                here_parent = protein[lo:hi]
                if (lo, hi) != (start, end):
                    origin += f" (window widened to {lo + 1}-{hi})"
                    widened_parents[(i, lo, hi)] = here_parent
            if pep == here_parent:
                why["same sequence as the unmutated parent"] += 1
                continue
            n_mut = sum(a != b for a, b in zip(here_parent, pep)) if len(here_parent) == len(pep) \
                else abs(len(here_parent) - len(pep))

            rows.append({
                "Organism": table.at[i, "Organism"] if "Organism" in table.columns else "",
                "label": label,
                "uniprot_accession": table.at[i, "uniprot_accession"],
                "protein_sequence": protein,
                "nes_peptide": pep,
                "nes_start": lo,
                "nes_end": lo + len(pep),
                "nes_length": len(pep),
                # The variant sits where its parent sits; its own length sets the distance to the C end.
                "dist_to_n_terminus": lo,
                "dist_to_c_terminus": len(protein) - (lo + len(pep)),
                "group_id": table.at[i, "group_id"],
                "use_for_training": "True",
                "cluster_id": table.at[i, "cluster_id"],
                "split_group": table.at[i, "split_group"],
                "fold": table.at[i, "fold"] if "fold" in table.columns else "",
                "split": table.at[i, "split"] if "split" in table.columns else "",
                "is_decoy": "False",
                "decoy_evidence": "",
                "prov_variant_change": change,
                "prov_variant_outcome": outcome.strip(),
                "prov_sequence_source": origin,
                "prov_parent_peptide": here_parent,
                "prov_parent_row": i,
                "prov_n_mutations": n_mut,
                "prov_source_document": source.at[i, "Source Document"] if "Source Document" in source.columns else "",
            })

    # A widened window makes the variant comparable to its parent only if the parent is in the table over
    # the same stretch, so each distinct widened window contributes one positive row carrying the
    # unmutated peptide. They are flagged, and counted, so they can be left out again.
    for (i, lo, hi), pep in widened_parents.items():
        rows.append({
            "Organism": table.at[i, "Organism"] if "Organism" in table.columns else "",
            "label": "1",
            "uniprot_accession": table.at[i, "uniprot_accession"],
            "protein_sequence": table.at[i, "protein_sequence"],
            "nes_peptide": pep,
            "nes_start": lo, "nes_end": hi, "nes_length": len(pep),
            "dist_to_n_terminus": lo,
            "dist_to_c_terminus": len(str(table.at[i, "protein_sequence"])) - hi,
            "group_id": table.at[i, "group_id"],
            "use_for_training": "True",
            "cluster_id": table.at[i, "cluster_id"],
            "split_group": table.at[i, "split_group"],
            "fold": table.at[i, "fold"] if "fold" in table.columns else "",
            "split": table.at[i, "split"] if "split" in table.columns else "",
            "is_decoy": "False", "decoy_evidence": "",
            "prov_variant_change": "none (wild type)",
            "prov_variant_outcome": "parent re-windowed",
            "prov_sequence_source": f"the parent NES over the widened window {lo + 1}-{hi}",
            "prov_parent_peptide": pep,
            "prov_parent_row": i,
            "prov_n_mutations": 0,
            "prov_source_document": source.at[i, "Source Document"] if "Source Document" in source.columns else "",
        })
    return pd.DataFrame(rows), why


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="the predictor table from build_nes_predictor_table.py")
    ap.add_argument("--source", type=Path, required=True,
                    help="the ScheMatiQ export the table was built from (holds the variant cells)")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--include-reduced", action="store_true",
                    help="count 'Reduced export' as a negative too (default: leave it out)")
    ap.add_argument("--widen", type=int, default=0, metavar="N",
                    help="stretch the window to cover a mutation at most N residues outside it, and add "
                         "the parent read over the same window (default 0: refuse such records)")
    args = ap.parse_args()

    table = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    source = pd.read_csv(args.source, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    if len(table) != len(source):
        sys.exit(f"the table has {len(table)} rows and the export {len(source)}: they must be the same "
                 f"export, one row per row, or the variant cells cannot be matched to a placement")
    for col in (VARIANTS, BOUNDARIES, CLASSIFICATION):
        if col not in source.columns:
            sys.exit(f"the export has no {col!r} column")
    # The two files are joined by position, so prove the rows really do correspond before trusting it.
    if PEPTIDE in table.columns and PEPTIDE in source.columns:
        same = (table[PEPTIDE].fillna("") == source[PEPTIDE].fillna("")).mean()
        if same < 0.99:
            sys.exit(f"only {same:.1%} of rows share a {PEPTIDE!r}: the table was not built from this "
                     f"export, so joining them by position would mix up the proteins")
        print(f"table and export line up row for row ({same:.1%} of {PEPTIDE!r} identical)")

    variants, why = build(table, source, args.include_reduced, args.widen)
    print(f"\nrows with a variant cell : {(source[VARIANTS].str.strip() != '').sum()}")
    print(f"variant rows built       : {len(variants)}")
    if why:
        print("\nleft out:")
        for reason, n in why.most_common():
            print(f"  {n:5d}  {reason}")
    if variants.empty:
        sys.exit("\nno variant row survived the filters; nothing written")

    feats = sequence_features(variants)
    out = pd.concat([variants, feats], axis=1)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(args.out, index=False, encoding="utf-8-sig")

    print(f"\nby label and outcome:")
    for (lab, outcome), n in sorted(Counter(zip(out["label"], out["prov_variant_outcome"])).items()):
        print(f"  label {lab}  {outcome:<22} {n}")
    print(f"\nby where the sequence came from:")
    for origin, n in Counter(out["prov_sequence_source"]).most_common():
        print(f"  {n:5d}  {origin}")
    print(f"\nproteins {out['uniprot_accession'].nunique()}, "
          f"split groups {out['split_group'].nunique()} (all inherited from the parent NES)")
    print(f"median length {pd.to_numeric(out['nes_length']).median():.0f} aa, "
          f"parent median {pd.to_numeric(table.loc[table['label'] == '1', 'nes_length'], errors='coerce').median():.0f} aa")
    print(f"\nwrote {args.out}  ({len(out)} rows, {len(out.columns)} columns)")
    print(f"Drop the {len(PROVENANCE)} prov_* columns before training: they are filled for a variant and "
          f"empty\nfor every other row, so their emptiness would name the label.")


if __name__ == "__main__":
    main()
