"""Does any near-identical stretch of protein straddle the train / test split?

add_split_groups joins rows by protein, by MMseqs cluster, and by NES PEPTIDE identity (>=70% over the
longer peptide). What it never compares is the PROTEINS' own sequences outside their annotated NES. Two
proteins can therefore be globally dissimilar, fall in different MMseqs clusters, carry NES peptides that
are under 70% identical - and still share a long, nearly identical stretch. If that stretch is where one
of them carries its NES, a model trained on one side has effectively seen the other, and every number we
report is optimistic by an unknown amount.

The criterion here is the one the notebook pipeline uses for the same purpose: a shared stretch of at
least --window residues (default 20) at at least --identity local identity (default 0.9), ungapped.

Finding them without comparing every pair residue by residue. At 90% over 20 residues a pair differs in at
most 2 positions, so if the window is cut into three blocks of 6 or 7, at least one block is free of
mismatches: indexing exact 6-mers is guaranteed to seed every qualifying pair. Each seeded pair is then
verified by sliding the 20-residue window at the offset the seed implies and counting matches. No pair
that meets the criterion can be missed, and no pair is reported that does not.

What a hit means, and what it does not. A hit between two proteins of the SAME split group is harmless -
that is what the grouping is for. Only a hit ACROSS split groups matters, and of those only the ones whose
groups land on opposite sides of the split can inflate a score. All three counts are reported separately.
Low-complexity stretches (polyQ, polyA, His tags) trip the criterion without being homology; --min-entropy
drops windows whose residue entropy is below a threshold, and they are counted so the filter is visible.

Usage:
  python backend/scripts/nes_dataset/split_identity_check.py <predictor table CSV> [--window 20]
      [--identity 0.9] [--min-entropy 2.0] [--out pairs.csv]
"""
from __future__ import annotations

import argparse
import math
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pandas as pd

SEED = 6          # see the docstring: 3 blocks of >=6 over a 20-mer with <=2 mismatches


def entropy(s: str) -> float:
    """Shannon entropy of the residue composition, in bits. A 20-mer of one residue scores 0."""
    n = len(s)
    if not n:
        return 0.0
    return -sum((c / n) * math.log2(c / n) for c in Counter(s).values())


def best_window(a: str, b: str, off_a: int, off_b: int, window: int) -> tuple[float, int, int]:
    """The most identical ungapped window of the given size around a seed, as (identity, start_a, start_b).

    The seed fixes the diagonal: a[i] aligns with b[i - off_a + off_b]. Only windows on that diagonal are
    examined, which is what makes this cheap and what the pigeonhole argument licenses."""
    shift = off_b - off_a
    lo = max(0, -shift)
    hi = min(len(a), len(b) - shift)
    best = (0.0, -1, -1)
    for s in range(lo, hi - window + 1):
        t = s + shift
        same = sum(1 for x, y in zip(a[s:s + window], b[t:t + window]) if x == y)
        ident = same / window
        if ident > best[0]:
            best = (ident, s, t)
    return best


def find_pairs(seqs: dict[str, str], window: int, identity: float,
               min_entropy: float) -> tuple[list[dict], Counter]:
    """Every pair of accessions sharing a window at >= identity, ungapped."""
    stats = Counter()
    index: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for acc, seq in seqs.items():
        for i in range(len(seq) - SEED + 1):
            index[seq[i:i + SEED]].append((acc, i))

    candidates: dict[tuple[str, str], tuple[int, int]] = {}
    for kmer, hits in index.items():
        if len(hits) < 2 or len(hits) > 400:      # a 6-mer in 400 places is low complexity, not homology
            if len(hits) > 400:
                stats["6-mers skipped as low complexity (>400 occurrences)"] += 1
            continue
        for x, (a1, i1) in enumerate(hits):
            for a2, i2 in hits[x + 1:]:
                if a1 == a2:
                    continue
                key = (a1, a2) if a1 < a2 else (a2, a1)
                if key not in candidates:
                    candidates[key] = (i1, i2) if a1 < a2 else (i2, i1)
    stats["candidate pairs seeded by a shared 6-mer"] = len(candidates)

    out = []
    for (a1, a2), (i1, i2) in candidates.items():
        ident, s1, s2 = best_window(seqs[a1], seqs[a2], i1, i2, window)
        if ident < identity:
            continue
        win = seqs[a1][s1:s1 + window]
        if entropy(win) < min_entropy:
            stats["pairs dropped as low-complexity windows"] += 1
            continue
        out.append({"acc_a": a1, "acc_b": a2, "identity": round(ident, 3),
                    "start_a": s1 + 1, "start_b": s2 + 1,
                    "window_a": win, "window_b": seqs[a2][s2:s2 + window],
                    "entropy_bits": round(entropy(win), 2)})
    return out, stats


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--window", type=int, default=20)
    ap.add_argument("--identity", type=float, default=0.9)
    ap.add_argument("--min-entropy", type=float, default=2.0,
                    help="drop windows below this residue entropy in bits (default 2.0: polyQ, His tags)")
    ap.add_argument("--out", type=Path, help="write every offending pair to this CSV")
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    t = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    t = t[(t.use_for_training == "True") & t.label.isin(["0", "1"])]
    rows = t[(t.uniprot_accession != "") & (t.protein_sequence != "")]
    seqs = dict(zip(rows.uniprot_accession, rows.protein_sequence))
    group = dict(zip(rows.uniprot_accession, rows.split_group))
    side = dict(zip(rows.uniprot_accession, rows.split))
    nes = defaultdict(list)
    for _, r in rows.iterrows():
        try:
            nes[r.uniprot_accession].append((int(float(r.nes_start)), int(float(r.nes_end))))
        except (TypeError, ValueError):
            pass
    print(f"{len(rows)} trainable rows, {len(seqs)} distinct proteins, "
          f"{sum(len(s) for s in seqs.values()):,} residues")
    print(f"criterion: a shared ungapped window of {args.window} aa at >= {args.identity:.0%} identity\n")

    pairs, stats = find_pairs(seqs, args.window, args.identity, args.min_entropy)
    for k, v in stats.most_common():
        print(f"  {v:>8,}  {k}")

    same = [p for p in pairs if group[p["acc_a"]] == group[p["acc_b"]]]
    across = [p for p in pairs if group[p["acc_a"]] != group[p["acc_b"]]]
    straddle = [p for p in across if side[p["acc_a"]] != side[p["acc_b"]]]

    print(f"\npairs meeting the criterion            {len(pairs)}")
    print(f"  already in one split group (harmless) {len(same)}")
    print(f"  ACROSS split groups                   {len(across)}")
    print(f"    of those, on OPPOSITE sides of the")
    print(f"    train/test split (a real leak)      {len(straddle)}")

    # A hit matters most when the shared stretch is where a NES sits.
    def touches_nes(p):
        for acc, start in ((p["acc_a"], p["start_a"]), (p["acc_b"], p["start_b"])):
            for s, e in nes.get(acc, []):
                if start - 1 < e and s < start - 1 + args.window:
                    return True
        return False

    on_nes = [p for p in across if touches_nes(p)]
    print(f"\n  of the cross-group pairs, those whose shared stretch OVERLAPS an annotated NES: "
          f"{len(on_nes)}")
    print("  (this is the subset that would actually teach one side the other side's answer)")

    for title, group_of in (("ACROSS split groups, overlapping a NES", on_nes),
                            ("ACROSS split groups, straddling train/test", straddle)):
        if group_of:
            print(f"\n{title}:")
            for p in sorted(group_of, key=lambda d: -d["identity"])[:15]:
                print(f"    {p['acc_a']} ({group[p['acc_a']]}/{side[p['acc_a']]}) vs "
                      f"{p['acc_b']} ({group[p['acc_b']]}/{side[p['acc_b']]})  "
                      f"{p['identity']:.0%}  {p['window_a']}")
            if len(group_of) > 15:
                print(f"    ... and {len(group_of) - 15} more")

    if not across:
        print("\nNo near-identical stretch crosses a split group: on this criterion the split is clean.")
    if args.out and pairs:
        pd.DataFrame(pairs).to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
