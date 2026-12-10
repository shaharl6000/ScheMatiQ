"""A protein-level evaluation set for the NES predictor, from Kirli et al. 2015 (eLife 4:e11466).

This set is SEPARATE from the train / test split of the predictor table. It is not training data and it
is not part of the regular test set: it is a second, independent score, reported on its own. Nothing here
carries a window-level label, so nothing here may be mixed into the labelled table.

What the measurement is. Kirli et al. ran CRM1 + RanGTP affinity chromatography on a HeLa extract and
quantified, by SILAC, how much of each protein the loaded CRM1 retained relative to the minus-RanGTP
control and to the input. It is a binding assay on a lysate, not a localization assay: the readout is
"did CRM1 hold this protein in a RanGTP-dependent way", which is the closest proteome-scale proxy there
is for the property an NES actually has. Their own thresholds define the categories we use:

  Cargo A            RanGTP stimulation >= 500, enrichment from input >= 4, molar fraction >= 50
  Cargo B            weaker on one of those axes (see the paper's Table S3 index sheet)
  Low Abundant Cargo seen only in the CRM1+RanGTP fraction; too thin to quantify
  Ambiguous          meets none of the criteria - no evidence either way
  Non-binder         enrichment < 0.01 and zero RanGTP stimulation, AND abundant enough in the input
                     that this absence is a measurement rather than a failure to detect

That last clause is the whole reason this set is usable. A protein missing from the CRM1 fraction because
it was never detectable in the input says nothing; Kirli separate those out (they are "Ambiguous
Non-binder" in the Xenopus table, and fall under Ambiguous / Low Abundant here). Only "Non-binder" is
read as a negative, and "Ambiguous" is dropped rather than treated as negative.

Why a protein-level set and not more negative windows. A non-binding protein of 500 residues yields ~490
windows, all of them negative on the strength of ONE measurement: the effective sample size is the
protein, not the window. Trained on per-window loss, that would simply teach the model which proteins
are abundant in a HeLa lysate. Evaluated per protein, the same data is a real test with N in the
hundreds: score every window of a protein, take its best window, and ask whether CRM1 binders rank above
non-binders. See evaluate_protein_level.py.

What is thrown away, and why:

  FLAGS (TM, ER, MT)   A transmembrane, ER-lumenal or mitochondrial protein never meets nuclear CRM1, so
                       its non-binding is a fact of topology, not of sequence. Worse for us: a TM helix
                       is a long hydrophobic stretch, exactly what a sequence model reads as NES-like, so
                       keeping these would score the model down for the wrong reason. Dropped by default;
                       --keep-flagged keeps them, and they are worth looking at separately.
  Non-binders with a   31 of them have a CRM1 interaction reported in the literature. The assay and the
  reported CRM1        literature disagree; we do not adjudicate, we drop them.
  interaction
  NUP / NTR / NPC /    Nucleoporins, nuclear transport receptors and CRM1's own cofactors bind CRM1
  CRM1 Cofactor        through interfaces that are not NESs. Neither class.
  Homologs of the      An eval protein in the same MMseqs cluster as any protein of the training table is
  training proteins    dropped: a model that memorised the family would otherwise score well here, which
                       is the one thing this set exists to rule out.

Contamination, in the honest direction. Cargo A contains proteins carried out as part of a complex
("piggyback") that have no NES of their own. A positive the model scores low may be such a rider rather
than a miss, so the AUC this set yields is pessimistic. That is the safe direction, and it is the reason
to report this score beside the regular test rather than in place of it.

Usage:
  python backend/scripts/nes_dataset/build_kirli_eval_set.py <elife-11466-supp3.xlsx> \
      --out kirli_hela_protein_eval.csv \
      --training-table <predictor table CSV> \
      --mmseqs "C:/Users/hila amiaz/tools/mmseqs/bin/mmseqs.exe"

The supplementary workbook is Supplementary file 3 of the paper (the HeLa affinity chromatography table);
it is in the archive at
https://www.ebi.ac.uk/europepmc/webservices/rest/PMC4764573/supplementaryFiles
UniProt replies are cached in <out folder>/kirli_eval_cache.json, so a second run needs no network
(--offline uses only the cache).
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_predictor_table import cluster_proteins, find_mmseqs  # noqa: E402

HEADERS = {"User-Agent": "nes-kirli-eval/1.0"}
UNIPROT_STREAM = "https://rest.uniprot.org/uniprotkb/stream"
UNIPROT_FIELDS = "accession,id,reviewed,protein_name,length,sequence"
BATCH = 80          # entry names per UniProt query
SHEET = "Main table"

# Kirli's categories, mapped to our label. Everything absent from this map is dropped; see the docstring.
POSITIVE_A = {"Cargo A"}
POSITIVE_B = {"Cargo B"}
NEGATIVE = {"Non-binder", "Non-binder (NB)"}
# Bind CRM1, or sit in the transport machinery, through interfaces that are not NESs.
MACHINERY = {"NUP", "NTR", "NPC", "CRM1 Cofactor"}

COLUMNS = {
    "UniProtLink": "entry_name",
    "Protein name": "protein_name",
    "RanGTP Stimulation": "rangtp_stimulation",
    "Enrichment from input": "enrichment_from_input",
    "Category": "kirli_category",
    "Simplified Localization UniProt": "uniprot_localization",
    "Reported CRM1 interactions": "reported_crm1_interaction",
    "Mw (kDa)": "mw_kda",
    "FLAGS": "flags",
}


# ------------------------------------------------------------------ the workbook

def read_main_table(path: Path) -> pd.DataFrame:
    """The HeLa sheet's two header rows collapse to one: row 1 groups the columns, row 2 names them."""
    from openpyxl import load_workbook

    wb = load_workbook(path, read_only=True, data_only=True)
    if SHEET not in wb.sheetnames:
        sys.exit(f"{path.name} has no sheet {SHEET!r}; sheets are {wb.sheetnames}")
    rows = wb[SHEET].iter_rows(min_row=2, values_only=True)
    header = [("" if h is None else str(h).strip()) for h in next(rows)]
    missing = [c for c in COLUMNS if c not in header]
    if missing:
        sys.exit(f"{path.name}!{SHEET} is missing the columns {missing}; header was {header}")
    # Two columns of the sheet carry a molar fraction, both named with a '×10^6' suffix that differs by
    # file encoding, so they are found by prefix rather than by an exact name.
    molar = {h: ("molar_fraction_crm1" if "CRM1+RanGTP" in h else "molar_fraction_input")
             for h in header if h.startswith("Molar Fraction")}
    keep = {**COLUMNS, **molar}
    idx = {h: i for i, h in enumerate(header)}
    out = []
    for r in rows:
        if not r or r[idx["UniProtLink"]] is None or not str(r[idx["UniProtLink"]]).strip():
            continue
        out.append({new: r[idx[old]] for old, new in keep.items()})
    wb.close()
    df = pd.DataFrame(out)
    for c in ("entry_name", "kirli_category", "flags", "reported_crm1_interaction",
              "uniprot_localization", "protein_name"):
        df[c] = df[c].fillna("").astype(str).str.strip()
    return df


def label_and_filter(df: pd.DataFrame, use_cargo_b: bool, keep_flagged: bool) -> pd.DataFrame:
    """Adds label and excluded_reason. Every row is kept; the caller writes out only the labelled ones
    unless --keep-excluded, so the counts of what was dropped stay auditable."""
    positives = POSITIVE_A | (POSITIVE_B if use_cargo_b else set())
    label, reason = [], []
    for _, r in df.iterrows():
        cat = r["kirli_category"]
        if cat in MACHINERY:
            label.append("")
            reason.append(f"transport machinery ({cat})")
        elif cat in positives:
            if not keep_flagged and r["flags"]:
                label.append("")
                reason.append(f"flagged {r['flags']}")
            else:
                label.append("1")
                reason.append("")
        elif cat in NEGATIVE:
            if not keep_flagged and r["flags"]:
                label.append("")
                reason.append(f"flagged {r['flags']}")
            elif r["reported_crm1_interaction"]:
                label.append("")
                reason.append(f"non-binder with a reported CRM1 interaction ({r['reported_crm1_interaction']})")
            else:
                label.append("0")
                reason.append("")
        else:
            label.append("")
            reason.append(f"no evidence either way ({cat or 'no category'})")
    out = df.copy()
    out["label"] = label
    out["excluded_reason"] = reason
    return out


# ------------------------------------------------------------------ UniProt

class Cache:
    """{entry name: slim UniProt record or None}. Same shape as the predictor table's cache file."""

    def __init__(self, path: Path):
        self.path = path
        self.data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        self.data.setdefault("entry", {})
        self.dirty = 0

    def save(self, force: bool = False):
        if self.dirty and (force or self.dirty >= 25):
            self.path.write_text(json.dumps(self.data), encoding="utf-8")
            self.dirty = 0


def fetch_batch(names: list[str], field: str = "id") -> dict[str, dict]:
    """UniProt records for a batch of entry names (field 'id') or accessions (field 'accession'), keyed by
    the entry name UniProt returns - which is not always the one asked for: WIBG_HUMAN now answers as
    PYM1_HUMAN. The caller reconciles."""
    query = " OR ".join(f"({field}:{n})" for n in names)
    for attempt in range(4):
        try:
            resp = requests.get(UNIPROT_STREAM, headers=HEADERS, timeout=120,
                                params={"query": query, "format": "tsv", "fields": UNIPROT_FIELDS})
            if resp.status_code == 200:
                break
        except requests.RequestException:
            pass
        time.sleep(2 * (attempt + 1))
    else:
        return {}
    lines = resp.text.splitlines()
    if len(lines) < 2:
        return {}
    out = {}
    for line in lines[1:]:
        parts = line.split("\t")
        if len(parts) < 6:
            continue
        acc, entry, reviewed, pname, length, seq = parts[:6]
        out[entry] = {"accession": acc, "entry_name": entry, "reviewed": reviewed,
                      "uniprot_protein_name": pname, "length": int(length) if length.isdigit() else 0,
                      "sequence": seq}
    return out


def resolve(names: list[str], cache: Cache, online: bool) -> dict[str, dict]:
    """{requested entry name: record}. Missing names are retried one at a time, because a renamed entry
    comes back under its new name and cannot be matched inside a batch."""
    found: dict[str, dict] = {}
    todo = []
    for n in names:
        hit = cache.data["entry"].get(n, "missing")
        if hit == "missing":
            todo.append(n)
        elif hit:
            found[n] = hit
    if todo and not online:
        print(f"  offline: {len(todo)} entry names are not in the cache and were skipped")
        return found
    for i in range(0, len(todo), BATCH):
        chunk = todo[i:i + BATCH]
        got = fetch_batch(chunk)
        for n in chunk:
            if n in got:
                found[n] = got[n]
                cache.data["entry"][n] = got[n]
                cache.dirty += 1
        leftover = [n for n in chunk if n not in got]
        for n in leftover:
            one = fetch_batch([n])
            # A single-name query that answers at all answers about that name, whatever name it returns.
            rec = next(iter(one.values()), None)
            cache.data["entry"][n] = rec
            cache.dirty += 1
            if rec:
                rec = dict(rec, requested_entry_name=n)
                found[n] = rec
        cache.save()
        print(f"  UniProt {min(i + BATCH, len(todo))}/{len(todo)} entry names resolved", flush=True)
    cache.save(force=True)
    return found


# ------------------------------------------------------------------ training overlap

def training_sequences(training: Path, cache: Cache, online: bool) -> dict[str, str]:
    """{accession: sequence} for the training table's proteins. Some versions of the table carry
    protein_sequence and some do not, so the sequences are fetched by accession when the column is
    missing; they go in the same cache file, keyed by accession."""
    tr = pd.read_csv(training, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    if "uniprot_accession" not in tr.columns:
        sys.exit(f"{training.name} has no 'uniprot_accession' column; is it a predictor table?")
    tr = tr[tr["uniprot_accession"] != ""]
    if "protein_sequence" in tr.columns and (tr["protein_sequence"] != "").any():
        have = tr[tr["protein_sequence"] != ""]
        return dict(zip(have["uniprot_accession"], have["protein_sequence"]))
    accs = sorted(set(tr["uniprot_accession"]))
    print(f"  the training table has no protein_sequence column; fetching {len(accs)} by accession")
    out, todo = {}, []
    for a in accs:
        hit = cache.data["entry"].get(f"acc:{a}", "missing")
        if hit == "missing":
            todo.append(a)
        elif hit and hit.get("sequence"):
            out[a] = hit["sequence"]
    if todo and not online:
        print(f"  offline: {len(todo)} training accessions are not in the cache and were skipped")
        return out
    for i in range(0, len(todo), BATCH):
        chunk = todo[i:i + BATCH]
        got = fetch_batch(chunk, field="accession")
        by_acc = {rec["accession"]: rec for rec in got.values()}
        for a in chunk:
            rec = by_acc.get(a)
            cache.data["entry"][f"acc:{a}"] = rec
            cache.dirty += 1
            if rec and rec.get("sequence"):
                out[a] = rec["sequence"]
        cache.save()
        print(f"  UniProt {min(i + BATCH, len(todo))}/{len(todo)} training accessions", flush=True)
    cache.save(force=True)
    return out


def drop_training_homologs(df: pd.DataFrame, training: Path | None, mmseqs: str | None,
                           min_id: float, cov: float, cache: Cache, online: bool) -> pd.DataFrame:
    """Marks every eval protein that clusters with a protein of the training table. Without a training
    table or without mmseqs, only exact accession matches are removed and the run says so: the score is
    then not safe to read as independent."""
    if training is None:
        print("! no --training-table: overlap with the training proteins was NOT removed")
        df["training_overlap"] = ""
        return df
    train_seqs = training_sequences(training, cache, online)
    print(f"  training table: {len(train_seqs)} distinct proteins with a sequence")

    overlap = {}
    exact = set(df["accession"]) & set(train_seqs)
    for acc in exact:
        overlap[acc] = "same accession as a training protein"

    exe = find_mmseqs(mmseqs)
    if not exe:
        print("! mmseqs not found: only exact accession matches were removed, not homologs")
    else:
        seqs = {f"E_{a}": s for a, s in zip(df["accession"], df["sequence"]) if s}
        seqs.update({f"T_{a}": s for a, s in train_seqs.items() if s})
        print(f"  clustering {len(seqs)} sequences at {min_id:.0%} identity / {cov:.0%} coverage ...",
              flush=True)
        member_to_rep = cluster_proteins(seqs, exe, min_id, cov)
        rep_has_training = set()
        for member, rep in member_to_rep.items():
            if member.startswith("T_"):
                rep_has_training.add(rep)
        for member, rep in member_to_rep.items():
            if member.startswith("E_") and rep in rep_has_training:
                acc = member[2:]
                overlap.setdefault(acc, "same MMseqs cluster as a training protein")
    df = df.copy()
    df["training_overlap"] = df["accession"].map(overlap).fillna("")
    return df


# ------------------------------------------------------------------ main

def summarise(df: pd.DataFrame) -> None:
    kept = df[(df["label"] != "") & (df["training_overlap"] == "")]
    print("\n" + "=" * 78)
    print("Kirli HeLa protein-level evaluation set")
    print("=" * 78)
    print(f"  rows in the sheet                {len(df)}")
    by_cat = df["kirli_category"].value_counts()
    for cat, n in by_cat.items():
        print(f"      {cat or '(no category)':<28} {n}")
    dropped = df[(df["label"] == "")]["excluded_reason"].value_counts()
    print(f"\n  unlabelled / excluded            {len(df[df['label'] == ''])}")
    for reason, n in dropped.head(12).items():
        print(f"      {reason[:60]:<60} {n}")
    ov = df[(df["label"] != "") & (df["training_overlap"] != "")]
    print(f"\n  labelled, dropped as training homologs  {len(ov)}")
    for reason, n in ov["training_overlap"].value_counts().items():
        print(f"      {reason:<60} {n}")
    print(f"\n  FINAL                            {len(kept)}")
    print(f"      CRM1 binders   (label 1)     {(kept['label'] == '1').sum()}")
    print(f"      non-binders    (label 0)     {(kept['label'] == '0').sum()}")
    if len(kept):
        length = pd.to_numeric(kept["length"], errors="coerce")
        for lab, name in (("1", "binders"), ("0", "non-binders")):
            sub = length[kept["label"] == lab].dropna()
            if len(sub):
                print(f"      median length, {name:<14} {sub.median():.0f} aa")
        loc = pd.crosstab(kept["uniprot_localization"].replace("", "(none)"), kept["label"])
        print("\n  UniProt localization x label (watch for a confound here):")
        print(loc.to_string().replace("\n", "\n      ").rjust(6))
    print("\nThis set is a SEPARATE score. Do not merge it into the predictor table or the regular test\n"
          "set, and report its AUC beside that of the held-out test split, never pooled with it.")


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("workbook", type=Path, help="elife-11466-supp3.xlsx (the HeLa affinity table)")
    p.add_argument("--out", type=Path, help="output CSV (default beside the workbook)")
    p.add_argument("--training-table", type=Path,
                   help="the predictor table, so its proteins and their homologs can be removed")
    p.add_argument("--mmseqs", help="path to the mmseqs executable")
    p.add_argument("--min-seq-id", type=float, default=0.3)
    p.add_argument("--coverage", type=float, default=0.8)
    p.add_argument("--cargo-b", action="store_true",
                   help="count Cargo B as positive too (default: Cargo A only)")
    p.add_argument("--keep-flagged", action="store_true",
                   help="keep TM / ER / MT proteins (default: drop them, see the docstring)")
    p.add_argument("--keep-excluded", action="store_true",
                   help="also write the unlabelled rows, with excluded_reason filled")
    p.add_argument("--offline", action="store_true", help="use only the UniProt cache")
    args = p.parse_args()

    if not args.workbook.exists():
        sys.exit(f"no such file: {args.workbook}")
    out = args.out or args.workbook.with_name("kirli_hela_protein_eval.csv")
    out.parent.mkdir(parents=True, exist_ok=True)

    print(f"reading {args.workbook.name} ...")
    df = read_main_table(args.workbook)
    print(f"  {len(df)} proteins")
    df = label_and_filter(df, args.cargo_b, args.keep_flagged)

    need = sorted(set(df.loc[df["label"] != "", "entry_name"]))
    print(f"resolving {len(need)} entry names at UniProt ...")
    cache = Cache(out.with_name("kirli_eval_cache.json"))
    recs = resolve(need, cache, online=not args.offline)
    for col in ("accession", "sequence", "length", "reviewed", "uniprot_protein_name"):
        df[col] = [str(recs.get(n, {}).get(col, "")) for n in df["entry_name"]]
    lost = df[(df["label"] != "") & (df["sequence"] == "")]
    if len(lost):
        print(f"! {len(lost)} labelled proteins have no sequence and are dropped "
              f"(e.g. {', '.join(lost['entry_name'].head(5))})")
        df.loc[lost.index, ["label", "excluded_reason"]] = ["", "no UniProt sequence"]

    df = drop_training_homologs(df, args.training_table, args.mmseqs, args.min_seq_id, args.coverage,
                                cache, online=not args.offline)

    cols = ["accession", "entry_name", "uniprot_protein_name", "protein_name", "label",
            "kirli_category", "rangtp_stimulation", "enrichment_from_input", "molar_fraction_crm1",
            "molar_fraction_input", "flags", "uniprot_localization", "reported_crm1_interaction",
            "mw_kda", "length", "reviewed", "sequence", "training_overlap", "excluded_reason"]
    cols = [c for c in cols if c in df.columns]
    write = df if args.keep_excluded else df[(df["label"] != "") & (df["training_overlap"] == "")]
    write[cols].to_csv(out, index=False, encoding="utf-8")
    summarise(df)
    print(f"\nwrote {out}  ({len(write)} rows)")


if __name__ == "__main__":
    main()
