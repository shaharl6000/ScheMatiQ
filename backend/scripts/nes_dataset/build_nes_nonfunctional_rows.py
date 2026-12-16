"""NOT IN USE. Switched off 2026-12-13 after measurement; kept so the result is not rediscovered.

The column yields 14 new rows (20 with --allow-predictor-rows) because 228 of its 271 distinct peptides
are already rows of the predictor table. Training on the 16 trainable ones moved out-of-fold 0.567 ->
0.562 and test 0.553 -> 0.601, which at 16 rows is noise in both directions. Do not pass this file to
train_nes_tree.py --decoys as part of a pipeline. The script and its flags still run, so the measurement
can be repeated on a larger export if the corpus grows - that is the only reason to come back to it.

----------------------------------------------------------------------------------------------------

Unpack 'Non Functional Tested Segment' into label-0 rows: segments a paper tested that did not export.

The one negative in this corpus that needed no inference. A decoy window (build_nes_decoys.py) is called
negative because the protein's one annotated NES was mutated and export stopped, so no other window can
carry a working NES - evidence, not proof, and the script says so. A segment named here was put in the
assay and failed. Nobody has to argue it is negative.

What this measured, and it is not what it looks like. The column holds 348 peptide-shaped strings, 271 of
them distinct - but **228 are already rows of the predictor table** (150 of them already labelled 0),
because for most rows the column simply restates the row's own non-functional NES, which
`Nesdb Classification = Not an NES` + `Proven not NES` already labels. The column's real yield is the
**43 segments that are in no row of the table**: a second or third segment the same paper tested in
passing and that never became an observation of its own.

Nine of the 271 are the peptide of a row labelled 1 somewhere else in the corpus. One paper's working NES
is another's failed segment - different construct, different cell line, or one of them is wrong. They are
refused, not resolved, and printed: the same sequence labelled 1 and 0 teaches a model nothing except
that its features are useless.

Placement. The segment has to be found in the parent row's protein sequence or it gets no position
features and is dropped. Grouping is inherited from the parent row, so a segment can never be scored by
a model trained on its own protein or a homolog.

The prediction-tool guard applies as everywhere else: all records of a row whose 'Source Of Nes
Boundaries' names a predictor are dropped. Here that is arguably strict - the tested segment is not the
row's NES - but the rule is absolute in this pipeline and the cost is printed so it can be weighed.

Usage:
  python backend/scripts/nes_dataset/build_nes_nonfunctional_rows.py <predictor table CSV> \
      --source <ScheMatiQ export CSV> --out nes_nonfunctional.csv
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

SEGMENTS = "Non Functional Tested Segment"
BOUNDARIES = "Source Of Nes Boundaries"
AA = set("ACDEFGHIKLMNPQRSTVWY")
MIN_LEN, MAX_LEN = 5, 40
SPLIT = re.compile(r";;|[;,/]|\s{2,}")

PROVENANCE = ["prov_segment_source", "prov_parent_row", "prov_source_document"]


def peptides(cell: str) -> list[str]:
    """Every peptide-shaped string in the cell. Prose and 'not given' fall out by the alphabet test."""
    out = []
    for part in SPLIT.split(cell or ""):
        pep = re.sub(r"\s+", "", part).upper()
        if MIN_LEN <= len(pep) <= MAX_LEN and set(pep) <= AA:
            out.append(pep)
    return out


def build(table: pd.DataFrame, source: pd.DataFrame,
          allow_predictor_rows: bool = False) -> tuple[pd.DataFrame, Counter, list]:
    why = Counter()
    rows: dict[tuple[str, str], dict] = {}
    contradictions = []
    in_table = {str(p).upper() for p in table["nes_peptide"] if str(p)}
    positives = {str(p).upper() for p in table.loc[table["label"] == "1", "nes_peptide"] if str(p)}

    for i in table.index:
        cell = str(source.at[i, SEGMENTS] or "").strip()
        if not cell:
            continue
        found = peptides(cell)
        if not found:
            why["no peptide-shaped string in the cell"] += 1
            continue
        if FROM_PREDICTOR.search(str(source.at[i, BOUNDARIES] or "")) and not allow_predictor_rows:
            why["row's NES boundaries came from a prediction tool"] += len(found)
            continue
        protein = str(table.at[i, "protein_sequence"] or "")
        acc = str(table.at[i, "uniprot_accession"] or "")
        if not protein:
            why["the row has no protein sequence to place the segment in"] += len(found)
            continue

        for pep in found:
            if pep in positives:
                contradictions.append((pep, str(table.at[i, "Full Name"]
                                                if "Full Name" in table.columns else acc)))
                why["the same peptide is labelled 1 on another row"] += 1
                continue
            if pep in in_table:
                why["already a row of the predictor table"] += 1
                continue
            at = protein.find(pep)
            if at < 0:
                why["segment not found in the row's protein sequence"] += 1
                continue
            if (acc, pep) in rows:
                why["the same segment of the same protein, already taken"] += 1
                continue
            rows[(acc, pep)] = {
                "Organism": table.at[i, "Organism"] if "Organism" in table.columns else "",
                "label": "0",
                "uniprot_accession": acc,
                "protein_sequence": protein,
                "nes_peptide": pep,
                "nes_start": at,
                "nes_end": at + len(pep),
                "nes_length": len(pep),
                "dist_to_n_terminus": at,
                "dist_to_c_terminus": len(protein) - (at + len(pep)),
                "group_id": table.at[i, "group_id"],
                "use_for_training": "True",
                "cluster_id": table.at[i, "cluster_id"],
                "split_group": table.at[i, "split_group"],
                "fold": table.at[i, "fold"] if "fold" in table.columns else "",
                "split": table.at[i, "split"] if "split" in table.columns else "",
                "is_decoy": "True",   # so --decoys picks it up; it is a real measurement, not a guess
                "decoy_evidence": "tested in the assay and did not export",
                "prov_segment_source": "Non Functional Tested Segment",
                "prov_parent_row": i,
                "prov_source_document": source.at[i, "Source Document"]
                if "Source Document" in source.columns else "",
            }
    return pd.DataFrame(list(rows.values())), why, contradictions


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="the predictor table from build_nes_predictor_table.py")
    ap.add_argument("--source", type=Path, required=True,
                    help="the ScheMatiQ export the table was built from (holds the segment cells)")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--allow-predictor-rows", action="store_true",
                    help="keep segments from rows whose NES boundaries came from a prediction tool. The "
                         "pipeline's blanket rule exists so a model cannot relearn an old predictor's "
                         "POSITIVE choices; a segment a predictor picked and the assay then failed "
                         "carries the opposite information, and it is still a measured negative")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    table = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    source = pd.read_csv(args.source, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    if len(table) != len(source):
        sys.exit(f"the table has {len(table)} rows and the export {len(source)}: they must be the same "
                 f"export, one row per row, or the segment cells cannot be matched to a protein")
    if SEGMENTS not in source.columns:
        sys.exit(f"the export has no {SEGMENTS!r} column")

    out, why, contradictions = build(table, source, args.allow_predictor_rows)
    if args.allow_predictor_rows:
        print("--allow-predictor-rows: segments from predictor-bounded rows are KEPT (they are measured "
              "negatives,\nnot a predictor's positive pick)\n")
    print(f"rows with a segment cell : {(source[SEGMENTS].str.strip() != '').sum()}")
    print(f"NEW label-0 rows built   : {len(out)}")
    if why:
        print("\nleft out:")
        for reason, n in why.most_common():
            print(f"  {n:5d}  {reason}")
    if contradictions:
        print(f"\n{len(contradictions)} refused as contradictions - the same peptide carries label 1 "
              f"elsewhere in the corpus:")
        for pep, name in contradictions[:12]:
            print(f"    {name[:34]:<34} {pep}")
    if out.empty:
        sys.exit("\nno row survived the filters; nothing written")

    feats = sequence_features(out)
    full = pd.concat([out, feats], axis=1)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    full.to_csv(args.out, index=False, encoding="utf-8-sig")
    print(f"\nproteins {full['uniprot_accession'].nunique()}, "
          f"split groups {full['split_group'].nunique()} (inherited from the parent row)")
    print(f"median length {pd.to_numeric(full['nes_length']).median():.0f} aa, "
          f"parent positives' median "
          f"{pd.to_numeric(table.loc[table['label'] == '1', 'nes_length'], errors='coerce').median():.0f} aa")
    print(f"\nwrote {args.out}  ({len(full)} rows, {len(full.columns)} columns)")
    print(f"Drop the {len(PROVENANCE)} prov_* columns before training.")


if __name__ == "__main__":
    main()
