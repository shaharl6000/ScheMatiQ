"""How much of our table is new, relative to the NESs the published predictors were trained on.

Section 5g of README.md showed that most of NESmapper's apparent gain disappears when its shipped
profiles - optimised on experimentally confirmed NESs - are swapped for the raw assay matrix, and argued
that the difference is membership in their positive set leaking into a task whose positives ARE confirmed
NESs. This script measures the thing that argument rests on: how much of our table those sets already
held, and - the part that decides it - whether they held our POSITIVES and not our negatives.

What it compares against, and what it cannot:

  NESbase 1.0 (la Cour et al. 2003)  78 entries, downloadable from DTU, each a protein with its NES
      residues marked in an annotation row. ValidNESs states its entries "were directly imported from
      NESbase", so this is the ancestor of what both tools trained on - small, and old.
  NESdb (Xu et al. 2012)  370 entries in this project's own cache, with coordinates. A contemporaneous
      sibling of ValidNESs, the same era and roughly the same size (ValidNESs: 221 proteins).
  ValidNESs itself  UNOBTAINABLE. validness.ym.edu.tw does not answer, the Wregex training FASTAs
      (ValidNES-DUBs-Ligases.fasta and the rest, named in the headers of the shipped PSSMs) are in
      neither the repository nor the live server, and NESmapper's twelve supplementary files are eleven
      figures and a copy of the program. So the two sets above are PROXIES that bracket the answer,
      not the training set itself, and every number here is a lower bound on the real overlap.

A row counts as "already in" a reference when its peptide and a reference NES of the same protein share
an ungapped identical stretch of `--min-overlap` residues (8 by default - the criterion
compare_with_nesdb_regex_merged.py uses, where a shifted boundary is fine but a different peptide is
not). `--ignore-accession` repeats it against every reference NES whatever the protein, which catches an
accession that disagrees between sources and puts a ceiling on the count.

Usage:
    python backend/scripts/nes_dataset/nes_training_overlap.py <predictor table CSV> \
        [--nesbase <NESbase db.html>] [--nesdb <nesdb_entries.json>] [--min-overlap 8] [--out CSV]

    # NESbase, if it is not already on disk:
    curl -o nesbase_db.html https://services.healthtech.dtu.dk/datasets/NESbase-1.0/db.html
"""
from __future__ import annotations

import argparse
import html
import json
import re
import sys
from pathlib import Path

import pandas as pd

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

AA = set("ACDEFGHIKLMNPQRSTVWY")


# --------------------------------------------------------------------------------------------
# the reference sets
# --------------------------------------------------------------------------------------------

def parse_nesbase(path: Path) -> list[dict]:
    """NESbase 1.0's flat file: records separated by //, each with a SWISS-PROT accession and a sequence
    printed in rows of 80 under an annotation row that marks the NES residues.

    In that annotation row a dot is "not part of an NES", `M` a residue a paper mutated and `a` the rest
    of the signal, so a maximal run of non-dots is one annotated NES. Reading the peptide off the
    sequence this way - rather than off coordinates - is the same choice nes_accessibility.py makes and
    for the same reason."""
    text = re.sub(r"<[^>]+>", "", html.unescape(path.read_text(encoding="utf-8", errors="replace")))
    out = []
    for rec in text.split("//"):
        # 15 of the 78 entries cite TrEMBL or GenBank rather than SWISS-PROT. A GenBank-only entry has
        # no UniProt accession to match our table on, so it contributes its peptide and an empty
        # accession: it still counts under --ignore-accession, and is not silently dropped.
        acc = re.search(r"(?:SWISS-?PROT|TrEMBL)\s+([OPQ][0-9][A-Z0-9]{3}[0-9]|"
                        r"[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})", rec)
        if "NES-accession" not in rec:
            continue
        accession = acc.group(1) if acc else ""
        tail = rec.split("Sequence:", 1)
        if len(tail) < 2:
            continue
        # Every sequence row comes first, then every annotation row, each row of 80 followed by its
        # running position - which has to come off before the two are laid against each other.
        seq_parts, ann_parts = [], []
        for line in tail[1].splitlines():
            s = re.sub(r"\s+\d+\s*$", "", line.strip())
            if not s or len(s) <= 10:
                continue
            if "." in s:
                if set(s) - set(".aM") <= AA:
                    ann_parts.append(s)
            elif set(s) <= AA:
                seq_parts.append(s)
        seq, ann = "".join(seq_parts), "".join(ann_parts)
        if not seq:
            continue
        if len(ann) < len(seq):
            ann += "." * (len(seq) - len(ann))        # a trailing all-dot row may be left off
        if len(ann) != len(seq):
            print(f"  (skipped {accession or '?'}: {len(seq)} residues against {len(ann)} "
                  f"annotated)", file=sys.stderr)
            continue
        name = re.search(r"Protein:\s*(.+)", rec)
        for m in re.finditer(r"[^.]+", ann):
            pep = seq[m.start():m.end()]
            if len(pep) >= 5:
                out.append({"source": "NESbase", "accession": accession, "peptide": pep,
                            "name": (name.group(1).strip() if name else "")[:60]})
    return out


def parse_nesdb(path: Path) -> list[dict]:
    """This project's NESdb cache: one entry per NES-containing cargo, with `signals` as coordinate
    ranges into `sequence`. An entry whose signals are undetermined contributes its protein but no
    peptide, and is counted separately."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    out = []
    for e in data:
        acc, seq = (e.get("uniprot") or "").strip(), (e.get("sequence") or "").strip().upper()
        if not acc:
            continue
        spans = []
        for s in e.get("signals") or []:
            if isinstance(s, dict):
                a, b = s.get("start"), s.get("end")
            elif isinstance(s, (list, tuple)) and len(s) >= 2:
                a, b = s[0], s[1]
            else:
                m = re.match(r"\s*(\d+)\s*[-–]\s*(\d+)", str(s))
                a, b = (m.group(1), m.group(2)) if m else (None, None)
            try:
                a, b = int(a), int(b)
            except (TypeError, ValueError):
                continue
            spans.append((a, b))
        if not spans:
            out.append({"source": "NESdb", "accession": acc, "peptide": "",
                        "name": (e.get("name") or "")[:60]})
            continue
        for a, b in spans:
            pep = seq[a - 1:b] if seq and 1 <= a <= b <= len(seq) else ""
            out.append({"source": "NESdb", "accession": acc, "peptide": pep,
                        "name": (e.get("name") or "")[:60]})
    return out


# --------------------------------------------------------------------------------------------

def shares_stretch(a: str, b: str, n: int) -> bool:
    """Do two peptides share an ungapped identical stretch of n residues?

    `n` is capped at the shorter peptide, so a 6-mer that is wholly inside a 15-mer still counts - a
    paper that drew tighter boundaries around the same signal has not found a different NES."""
    a, b = (a or "").upper(), (b or "").upper()
    if not a or not b:
        return False
    k = min(n, len(a), len(b))
    return any(a[i:i + k] in b for i in range(len(a) - k + 1))


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV")
    ap.add_argument("--nesbase", type=Path, help="NESbase 1.0 db.html")
    ap.add_argument("--nesdb", type=Path, help="nesdb_entries.json from the NESdb comparison work")
    ap.add_argument("--min-overlap", type=int, default=8)
    ap.add_argument("--ignore-accession", action="store_true",
                    help="also match a reference NES on any protein, as a ceiling on the overlap")
    ap.add_argument("--out", type=Path, help="write the per-row verdicts here")
    args = ap.parse_args()
    if not (args.nesbase or args.nesdb):
        raise SystemExit("give at least one of --nesbase / --nesdb")

    refs: list[dict] = []
    if args.nesbase:
        got = parse_nesbase(args.nesbase)
        print(f"NESbase 1.0 : {len(got)} annotated NESs over "
              f"{len({g['accession'] for g in got})} proteins")
        refs += got
    if args.nesdb:
        got = parse_nesdb(args.nesdb)
        withpep = [g for g in got if g["peptide"]]
        print(f"NESdb       : {len(withpep)} NESs with a sequence over "
              f"{len({g['accession'] for g in withpep})} proteins; "
              f"{len({g['accession'] for g in got})} proteins in all")
        refs += got

    by_acc: dict[str, list[str]] = {}
    all_peps: list[str] = []
    for r in refs:
        if r["peptide"]:
            by_acc.setdefault(r["accession"], []).append(r["peptide"])
            all_peps.append(r["peptide"])
    ref_accs = {r["accession"] for r in refs}

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    t["y"] = (t["label"] == "1").astype(int)

    verdict = []
    for _, r in t.iterrows():
        acc, pep = r["uniprot_accession"].strip(), r["nes_peptide"].strip().upper()
        same = any(shares_stretch(pep, p, args.min_overlap) for p in by_acc.get(acc, []))
        anywhere = same or (args.ignore_accession and
                            any(shares_stretch(pep, p, args.min_overlap) for p in all_peps))
        verdict.append({"uniprot_accession": acc, "nes_peptide": pep, "label": r["label"],
                        "split": r["split"], "protein_in_reference": acc in ref_accs,
                        "nes_in_reference": same, "nes_in_reference_any_protein": anywhere})
    v = pd.DataFrame(verdict)

    print(f"\ntable: {args.table.name} - {len(t)} trainable rows "
          f"({int(t.y.sum())} positive, {int((1 - t.y).sum())} negative)")
    print(f"matched on an identical stretch of {args.min_overlap} residues\n")

    print(f"{'':<34}{'positives':>12}{'negatives':>12}{'all rows':>12}")
    rows = [
        ("protein is in a reference at all", "protein_in_reference"),
        ("THE NES ITSELF is in a reference", "nes_in_reference"),
    ]
    if args.ignore_accession:
        rows.append(("...or in one on another protein", "nes_in_reference_any_protein"))
    for label, col in rows:
        p = v.loc[v.label == "1", col]
        n = v.loc[v.label == "0", col]
        print(f"{label:<34}{p.mean():>11.1%}{n.mean():>12.1%}{v[col].mean():>12.1%}"
              f"   ({p.sum()}/{len(p)}, {n.sum()}/{len(n)})")

    pos_new = int((~v.loc[v.label == "1", "nes_in_reference"]).sum())
    print(f"\n{pos_new} of our {int(t.y.sum())} positive rows are NESs neither reference holds "
          f"({pos_new / max(1, int(t.y.sum())):.0%} of them).")

    # The asymmetry is the whole point: it is the signal a database-trained matrix can read off.
    p = v.loc[v.label == "1", "nes_in_reference"].mean()
    n = v.loc[v.label == "0", "nes_in_reference"].mean()
    print(f"\nMembership separates our labels by {p - n:+.1%} "
          f"({p:.1%} of positives against {n:.1%} of negatives).")
    if p + n > 0:
        # ROC AUC of the indicator alone: 0.5 would mean membership says nothing about our label
        auc = 0.5 + (p - n) / 2
        print(f"Used as a predictor on its own, that indicator scores ROC AUC {auc:.3f} on these rows.")
    print("\nRead these as LOWER bounds: the real training sets (ValidNESs, plus the DUB and ligase\n"
          "surveys) are larger than either reference here and could not be obtained, so a row counted\n"
          "as new may still have been in them.")

    if args.out:
        v.to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
