"""Merge several ScheMatiQ NES exports into one table, so experiments found by only one run are kept.

Two runs over much the same papers do not produce the same rows. Between the 2026-12-09 and 2026-12-10
exports only 283 of about 510 labelled rows each were common; 187 of the 12-09 rows were absent from
12-10 altogether and 34 were present but unlabelled. The labels themselves are reproducible - of the 283
rows labelled in both, 282 agreed - so a row only one run found is a missing experiment, not noise, and
the union is worth more than either export.

What this does NOT do: blend cells. A merged row is a row one run really wrote, never a mixture of two,
because a mixture is a record no extraction produced and nobody can check it against the paper. Where
both runs wrote the same experiment the later table's row wins (pass the tables oldest first).

`--prefer-labelled` changes that one case: a later row that carries NO label does not replace an earlier
row that does. Two runs over the same paper differ mostly in what they missed, so a cell the later run
left empty is usually an extraction miss, and taking its row discards an experiment that was read
correctly once. Between the 2026-12-09 and 2026-12-10 exports plain "later wins" loses 22 such labels.
Nine of them are NOT restored even with the flag, because the later run did not leave a cell empty - it
wrote a reason the segment may not be used: its boundaries came from a prediction tool, or the paper only
predicted it. That rule outranks any label (a predictor trained on such a row learns the old predictors'
choices), so the later row wins there whatever the earlier one said.

Where both rows carry a label and the labels CONTRADICT each other, the later row still wins - but the
pair is printed, because one of the two runs misread the paper and only the paper can settle it.

Deduplication key: the source document, the protein, and the NES peptide upper-cased - one paper's
statement about one segment of one protein. A row with no peptide falls back to its coordinates, then to
its observation unit, so a row is never silently merged into another on an empty key.

NOT caught by it: the same NES written with different boundaries, such as LQEMVADLEL and
GNEDIISRLQEMVADLELQQDLIVPLGHTPS. There were 38 such pairs between those two exports. Both survive the
merge and --report-nested lists them; build_nes_predictor_table.py then puts them in one split_group,
because add_split_groups joins similar peptides, so they cannot land on both sides of the split. They do
count twice in training, which is the one price of the merge.

Usage:
    python backend/scripts/nes_dataset/merge_nes_tables.py OLD.csv NEW.csv --out merged.csv
Then build the predictor table from the merged file as usual.
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_predictor_table import label_row                    # noqa: E402

DOC = "Source Document"
NAME = "Full Name"
PEP = "Nes Peptide Sequence"
COORD = "Nes Coordinates"
UNIT = "Observation Unit"
PROVENANCE = "prov_source_table"

# Reasons label_row() gives for leaving a row unlabelled that are a STATEMENT about the segment rather
# than a missing cell: the row names a prediction tool as the source of its boundaries, or the paper only
# predicted the NES. build_nes_predictor_table.py and build_nes_variant_rows.py both refuse such a row
# whatever the experiment showed, so a later row saying this must win over an earlier row's label.
DISQUALIFYING = ("source is a prediction tool", "predicted only")


def _norm(s: str) -> str:
    return " ".join(str(s).split()).strip()


def _norm_pep(s: str) -> str:
    """All whitespace out, not just collapsed: a paper may wrap a sequence mid-peptide."""
    return "".join(str(s).split()).upper()


def row_key(r: pd.Series) -> tuple:
    """One paper's statement about one segment of one protein."""
    pep = _norm_pep(r.get(PEP, ""))
    if pep:
        return (_norm(r.get(DOC, "")), _norm(r.get(NAME, "")), pep)
    coord = _norm(r.get(COORD, ""))
    if coord:
        return (_norm(r.get(DOC, "")), _norm(r.get(NAME, "")), f"coords:{coord}")
    # Nothing identifying left: keep the row distinct rather than merge it into another.
    return (_norm(r.get(DOC, "")), _norm(r.get(NAME, "")), f"unit:{_norm(r.get(UNIT, ''))}")


def nested_pairs(df: pd.DataFrame) -> list[tuple[str, str, str]]:
    """(protein, shorter peptide, longer peptide) where one contains the other: the same NES, rewritten."""
    out = []
    for name, g in df.groupby(df[NAME].map(_norm)):
        peps = sorted({_norm_pep(p) for p in g[PEP] if len(_norm_pep(p)) >= 6})
        for i, p in enumerate(peps):
            for q in peps[i + 1:]:
                if p != q and (p in q or q in p):
                    out.append((name, p, q) if len(p) <= len(q) else (name, q, p))
    return out


def merge(tables: list[tuple[str, pd.DataFrame]],
          prefer_labelled: bool = False) -> tuple[pd.DataFrame, dict, dict]:
    """Later tables win on a shared key. Returns the merged frame, per-table stats, and what the
    labels did: the rows kept for their label, the rows whose label was overridden anyway, and the
    shared rows whose two labels contradict each other."""
    columns: list[str] = []
    for _, df in tables:
        for c in df.columns:
            if c not in columns:
                columns.append(c)
    chosen: dict[tuple, pd.Series] = {}
    held: dict[tuple, tuple[str, str]] = {}          # key -> (label, label_group) of the chosen row
    stats = {label: {"rows": len(df), "new": 0, "replaced": 0, "kept_for_label": 0} for label, df in tables}
    notes: dict[str, list] = {"kept": [], "disqualified": [], "conflict": []}
    for label, df in tables:
        for _, r in df.iterrows():
            k = row_key(r)
            row = r.reindex(columns).fillna("")
            row[PROVENANCE] = label
            lab, group = label_row(r)
            if k in chosen:
                prev_lab, prev_group = held[k]
                if prefer_labelled and prev_lab and not lab:
                    if any(d in group.lower() for d in DISQUALIFYING):
                        notes["disqualified"].append((k, prev_lab, group))
                    else:
                        stats[label]["kept_for_label"] += 1
                        notes["kept"].append((k, prev_lab, group))
                        continue                      # the earlier, labelled row stays
                if prev_lab and lab and prev_lab != lab:
                    notes["conflict"].append((k, prev_lab, prev_group, lab, group))
                stats[label]["replaced"] += 1
            else:
                stats[label]["new"] += 1
            chosen[k], held[k] = row, (lab, group)
    out = pd.DataFrame(list(chosen.values()), columns=columns + [PROVENANCE]).fillna("")
    return out.reset_index(drop=True), stats, notes


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("tables", type=Path, nargs="+", help="ScheMatiQ NES table CSVs, oldest first")
    ap.add_argument("--out", type=Path, required=True, help="where to write the merged table")
    ap.add_argument("--prefer-labelled", action="store_true",
                    help="do not let a later row with no label replace an earlier row that has one "
                         "(except when the later row names a prediction tool as its source)")
    ap.add_argument("--report-nested", action="store_true",
                    help="list the peptide pairs where one contains the other (the same NES rewritten)")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    loaded = []
    for p in args.tables:
        df = pd.read_csv(p, dtype=str).fillna("")
        missing = [c for c in (DOC, NAME, PEP) if c not in df.columns]
        if missing:
            raise SystemExit(f"{p.name} has no {', '.join(missing)} column; is it a ScheMatiQ NES table?")
        loaded.append((p.name, df))
        print(f"{p.name}: {len(df)} rows, {len(df.columns)} columns")

    merged, stats, notes = merge(loaded, args.prefer_labelled)
    print(f"\nmerged: {len(merged)} rows, {len(merged.columns)} columns")
    for label, s in stats.items():
        kept = (f", {s['kept_for_label']} dropped in favour of an earlier row that carried a label"
                if s["kept_for_label"] else "")
        print(f"  {label}: {s['rows']} rows -> {s['new']} kept as new, "
              f"{s['replaced']} the same experiment as an earlier table's row{kept}")
    total = sum(s["rows"] for s in stats.values())
    print(f"  {total - len(merged)} rows collapsed as duplicates of one another")

    labels = merged.apply(label_row, axis=1, result_type="expand")
    n1, n0 = (labels[0] == "1").sum(), (labels[0] == "0").sum()
    print(f"\nlabelled rows in the merge: {n1 + n0}  (1: {n1}, 0: {n0})")
    for label, df in loaded:
        own = df.apply(label_row, axis=1, result_type="expand")
        print(f"  {label}: {(own[0] != '').sum()} labelled on its own "
              f"(1: {(own[0] == '1').sum()}, 0: {(own[0] == '0').sum()})")
    if notes["kept"]:
        print(f"\n{len(notes['kept'])} labels kept that 'later wins' would have lost "
              f"(the later run left the deciding cell empty):")
        for (_, name, pep), lab, group in notes["kept"][:20]:
            print(f"    label {lab}  {name[:30]:<30} {pep[:26]:<26} later run: {group}")
    if notes["disqualified"]:
        print(f"\n{len(notes['disqualified'])} labels NOT kept: the later run gives a reason the segment "
              f"may not be used at all:")
        for (_, name, pep), lab, group in notes["disqualified"]:
            print(f"    was {lab}  {name[:30]:<30} {pep[:26]:<26} later run: {group}")
    if notes["conflict"]:
        print(f"\n{len(notes['conflict'])} rows where the two runs give OPPOSITE labels for the same "
              f"experiment.\n  The later row wins, but one of the two misread the paper - check these "
              f"by hand:")
        for (_, name, pep), a, ga, b, gb in notes["conflict"]:
            print(f"    {name[:34]:<34} {pep[:28]:<28} {a} ({ga}) -> {b} ({gb})")

    pairs = nested_pairs(merged)
    print(f"\n{len(pairs)} peptide pairs where one contains the other: the same NES with different "
          f"boundaries.\n  They stay as separate rows; build_nes_predictor_table.py puts each pair in "
          f"one split_group,\n  so they cannot straddle the train/test split, but they do count twice in "
          f"training.")
    if args.report_nested:
        for name, short, long in pairs[:40]:
            print(f"    {name[:34]:<34} {short}  <=  {long}")
        if len(pairs) > 40:
            print(f"    ... and {len(pairs) - 40} more")

    args.out.parent.mkdir(parents=True, exist_ok=True)
    merged.to_csv(args.out, index=False, encoding="utf-8-sig")
    print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
