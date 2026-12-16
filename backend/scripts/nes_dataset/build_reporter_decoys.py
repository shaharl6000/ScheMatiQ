"""NOT IN USE as training data. Switched off 2026-12-13 after measurement; kept for --shuffle-control
and for score_reporter_specificity.py, which uses the same carriers and IS in use.

Over five seeds these windows are worth +0.010 out-of-fold and +0.032 on test - but the same windows with
their residues shuffled (--shuffle-control: identical composition, no motif, no position) are worth +0.006
and +0.026. The carriers' real sequence order accounts for +0.004 / +0.006. They teach the model that
jellyfish and bacterial composition is not human composition, which is no use when every window it will
ever score is human. Do not pass this file to train_nes_tree.py --decoys. Keep generating it for the
specificity test, and to repeat the shuffle control if the feature set changes - a representation that
reads position rather than composition could in principle make these rows earn their place, and that is
the one reason to come back.

----------------------------------------------------------------------------------------------------

Windows of the reporter proteins the NES assays are built on: negatives that were measured, not inferred.

The standard NES experiment fuses a candidate segment to a carrier that is too large to leave the nucleus
by diffusion and watches whether the fusion now exports. The carrier alone is the control, and it stays
nuclear in every one of these papers - that is the premise the assay rests on. So no window of the
carrier's own sequence is a functional CRM1 NES, and unlike a decoy window (build_nes_decoys.py, "evidence,
not proof") this does not have to be argued: it is the experiment's own negative control, run hundreds of
times. `Reporter Sufficiency Test` names GFP in 475 rows of the merged export, GST in 95, YFP in 38,
mCherry in 30, PK in 12, beta-galactosidase in 5.

THE REASON TO BE CAREFUL WITH THESE ROWS. There are only a handful of distinct carriers, so thousands of
windows would come from six proteins: the effective sample size is the protein, not the window, exactly as
for the Kirli protein-level set. Worse, GFP, GST, MBP and beta-galactosidase are jellyfish, parasite and
bacterial proteins whose amino-acid composition differs from the human proteins the positives come from,
and composition alone separates classes at AUC 0.757 on the Kirli set. Trained on these unchecked, a model
would learn "this is GFP" and its AUC would rise for a reason worth nothing. Hence:

  * --per-protein caps the windows per carrier (default 40), so no carrier can dominate the negatives,
  * each carrier gets a split_group of its own (REPORTER:<accession>), and carries no accession the
    predictor table knows, so train_nes_tree gives it fold -1: trainable in every fold, never scored. No
    held-out number can come from them,
  * windows do not overlap, so the rows are not near-duplicates of each other,
  * lengths are drawn from the empirical length distribution of the real positives, or nes_length alone
    would separate the classes.

Measure with and without, at more than one cap, and believe the comparison rather than the idea.

--shuffle-control is how to tell a real gain from the composition shortcut. It emits the same windows with
the residues of each one permuted: identical amino-acid composition, every motif and every position
destroyed. If training on the shuffled rows helps as much as training on the real ones, the carriers were
only ever teaching the model that bacterial and jellyfish composition is not human composition, and the
gain is worthless. If the gain needs the real order, it is a gain.

WHICH CARRIERS, AND ONE THAT IS LEFT OUT. Each accession is fetched from UniProt and its protein name
checked against what it is supposed to be, so a wrong accession is dropped rather than silently cut into
windows. Nucleoplasmin is NOT here although papers use "NPc": the construct is the nucleoplasmin CORE, and
the full-length protein carries a bipartite NLS and a tail that are not part of the inert reporter. Taking
windows of the whole entry would put sequence into the negatives that the control never tested.

Usage:
  python backend/scripts/nes_dataset/build_reporter_decoys.py <predictor table CSV> \
      --out nes_reporter_decoys.csv [--per-protein 40] [--seed 0]
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_decoys import sequence_features                      # noqa: E402

UNIPROT_SEARCH = "https://rest.uniprot.org/uniprotkb/search"
UNIPROT_FIELDS = "accession,protein_name,organism_name,length,sequence"
HEADERS = {"User-Agent": "nes-reporter-decoys/1.0"}

# accession -> (short name, a regex the UniProt protein name must match, what the control showed)
REPORTERS = {
    "P42212": ("GFP", r"green fluorescent",
               "GFP is the carrier of the fusion in 475 rows' reporter test; eGFP and YFP are "
               "engineered variants of this entry. The carrier alone does not export."),
    "P08515": ("GST", r"glutathione s-transferase",
               "the pGEX GST tag, carrier in 95 rows' reporter test. Does not export alone."),
    "P0AEX9": ("MBP", r"maltose",
               "E. coli maltose-binding protein, used as the carrier in MBP fusion reporter tests."),
    "P00722": ("beta-galactosidase", r"beta-galactosidase",
               "E. coli lacZ, a large inert carrier in 5 rows' reporter test."),
    "P00548": ("pyruvate kinase", r"pyruvate kinase",
               "chicken muscle pyruvate kinase, the classic cytoplasmic-exclusion reporter."),
    "Q9U6Y8": ("DsRed", r"fluorescent",
               "DsRed of Discosoma, the parent of mCherry (30 rows) and other red variants."),
}


def fetch(acc: str) -> dict | None:
    """The UniProt entry for one accession, as (name, organism, sequence)."""
    try:
        r = requests.get(UNIPROT_SEARCH, params={"query": f"accession:{acc}", "fields": UNIPROT_FIELDS,
                                                 "format": "json", "size": 1},
                         headers=HEADERS, timeout=60)
        r.raise_for_status()
        hits = r.json().get("results", [])
    except requests.RequestException as e:
        print(f"  {acc}: UniProt request failed: {e}", file=sys.stderr)
        return None
    if not hits:
        print(f"  {acc}: no UniProt entry", file=sys.stderr)
        return None
    h = hits[0]
    name = (h.get("proteinDescription", {}).get("recommendedName", {})
            .get("fullName", {}).get("value", "")) or ""
    if not name:
        subs = h.get("proteinDescription", {}).get("submissionNames", [])
        name = subs[0].get("fullName", {}).get("value", "") if subs else ""
    return {"accession": h.get("primaryAccession", acc), "name": name,
            "organism": h.get("organism", {}).get("scientificName", ""),
            "sequence": h.get("sequence", {}).get("value", "")}


def windows(seq: str, lengths: np.ndarray, n: int, rng) -> list[tuple[int, int]]:
    """Up to n non-overlapping windows, lengths drawn from the positives' distribution."""
    taken = np.zeros(len(seq), dtype=bool)
    out: list[tuple[int, int]] = []
    for _ in range(n * 40):
        if len(out) >= n:
            break
        L = int(rng.choice(lengths))
        if L > len(seq):
            continue
        starts = [s for s in range(len(seq) - L + 1) if not taken[s:s + L].any()]
        if not starts:
            continue
        s = int(rng.choice(starts))
        win = seq[s:s + L]
        if "X" in win or "U" in win or "B" in win or "Z" in win:
            continue
        taken[s:s + L] = True
        out.append((s, L))
    return sorted(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="the predictor table, for the positives' length distribution")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--per-protein", type=int, default=40,
                    help="most windows per carrier (default 40). Keep it small: six proteins must not "
                         "come to dominate the negative class")
    ap.add_argument("--min-len", type=int, default=8)
    ap.add_argument("--max-len", type=int, default=25)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--shuffle-control", action="store_true",
                    help="permute the residues within each window: same composition, no motif. A gain "
                         "that survives this was never about the sequence")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    table = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    lengths = pd.to_numeric(pos.nes_length, errors="coerce").dropna().astype(int)
    lengths = lengths[(lengths >= args.min_len) & (lengths <= args.max_len)].to_numpy()
    if not len(lengths):
        sys.exit("no positive row has a usable nes_length, so window lengths cannot be matched to them")
    print(f"length distribution from {len(lengths)} positives: median {int(np.median(lengths))} aa, "
          f"range {lengths.min()}-{lengths.max()}")

    known = set(table.uniprot_accession)
    rng = np.random.default_rng(args.seed)
    rows, used = [], []
    print(f"\nfetching {len(REPORTERS)} carriers from UniProt:")
    for acc, (short, pattern, evidence) in REPORTERS.items():
        rec = fetch(acc)
        if rec is None:
            continue
        if not re.search(pattern, rec["name"], re.I):
            print(f"  {acc}  REFUSED: UniProt calls it {rec['name']!r}, which does not match "
                  f"{pattern!r} for {short}. Not used.")
            continue
        if acc in known:
            print(f"  {acc}  REFUSED: this accession is already a protein of the predictor table, so its "
                  f"windows would not be independent of the labelled rows.")
            continue
        seq = rec["sequence"]
        picked = windows(seq, lengths, args.per_protein, rng)
        print(f"  {acc}  {short:<20} {rec['name'][:38]:<38} {rec['organism'][:22]:<22} "
              f"{len(seq):>5} aa -> {len(picked)} windows")
        used.append((acc, short, len(seq), len(picked)))
        for s, L in picked:
            pep = seq[s:s + L]
            if args.shuffle_control:
                pep = "".join(rng.permutation(list(pep)))
            rows.append({
                "label": "0",
                "is_decoy": "True",
                "use_for_training": "True",
                "decoy_evidence": f"reporter carrier control: {evidence}",
                "uniprot_accession": acc,
                "Organism": rec["organism"],
                "protein_sequence": seq,
                "nes_peptide": pep,
                "nes_start": s + 1,
                "nes_end": s + L,
                "nes_length": L,
                "dist_to_n_terminus": s,
                "dist_to_c_terminus": len(seq) - (s + L),
                "group_id": f"REPORTER:{acc}",
                "cluster_id": f"REPORTER:{acc}",
                "split_group": f"REPORTER:{acc}",
                "fold": "",      # not a protein of the table: train_nes_tree gives it fold -1
                "split": "",
                "prov_reporter": short,
                "prov_shuffled": "True" if args.shuffle_control else "False",
            })
    if not rows:
        sys.exit("\nno carrier survived verification; nothing written")

    out = pd.DataFrame(rows)
    full = pd.concat([out, sequence_features(out)], axis=1)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    full.to_csv(args.out, index=False, encoding="utf-8-sig")
    if args.shuffle_control:
        print("\nSHUFFLE CONTROL: each window's residues were permuted. These rows keep the carriers'\n"
              "composition and hold no motif. Any gain they produce is a composition artefact.")
    print(f"\n{len(full)} windows from {len(used)} carriers, {full['split_group'].nunique()} split groups "
          f"(one per carrier)")
    print(f"median length {pd.to_numeric(full['nes_length']).median():.0f} aa against the positives' "
          f"{int(np.median(lengths))} aa")
    print(f"\nwrote {args.out}")
    print("These rows are TRAINING ONLY: no accession here is in the predictor table, so train_nes_tree\n"
          "gives them fold -1 and never scores them. Run it with and without, at more than one\n"
          "--per-protein, before believing they help.")


if __name__ == "__main__":
    main()
