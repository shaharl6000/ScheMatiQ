"""Does structural accessibility tell a functional NES from a non-functional NES-like segment?

The hypothesis under test: the NES-like motifs that fail to compensate when the protein's one annotated
NES is mutated away fail because they are buried in the folded protein, and so a burial measure can be
used to clear such motifs out of a presumed-negative training set.

The script runs four tests, in the order that the answer depends on them.

  1. Calibration. Some papers state outright whether their NES is buried or exposed. Those statements
     are the only ground truth available for the measurement itself, so they come first: a burial
     number that cannot recover what a structural biologist said about the same residues is not worth
     testing against function.

  2. Function, over the whole corpus. Every segment a paper tested and called an NES against every
     segment a paper tested and found not to be one. This is the properly powered version of the
     question - the corpus holds hundreds of each - and it is run twice: over all segments, and over
     the ordered ones alone. The second run is the one that matters, because burial and disorder are
     nearly the same axis at the low-confidence end: a disordered region is exposed almost by
     definition, so a burial feature tested over everything can score well while carrying no
     information beyond "this region is folded".

  3. The paradox set, paired within each protein. Proteins where a mutation inside the annotated NES
     abolished export, and that carry another NES-like segment elsewhere. Pairing inside the protein
     is what removes the confounders a corpus-wide comparison cannot: organism, protein size, fold
     class, how carefully the protein was studied, and which lab studied it are all held fixed.

  4. What a filter would cost. A rule is only as good as the real NESs it throws away, so every
     threshold is reported with both numbers: the presumed negatives it removes and the confirmed
     positives it removes with them.

Usage:
  python analyse_nes_accessibility.py nes_accessibility.csv --source nes_export.csv
"""

from __future__ import annotations

import argparse
import re
import sys

import numpy as np
import pandas as pd
from scipy import stats

# Higher means more accessible for some of these and more buried for others, so each carries the
# direction in which "more accessible" lies. The AUCs below are all reported as "accessible scores
# higher", so a feature whose direction is -1 is negated first and every column reads the same way.
FEATURES = {
    "phi_rsa_mean": +1,
    "phi_rsa_max": +1,
    "phi_frac_rsa_lt25": -1,
    "phi_sidechain_sasa_mean": +1,
    "phi_contacts_mean": -1,
    "rsa_mean": +1,
    "rsa_min": +1,
    "frac_rsa_lt25": -1,
    "contacts_mean": -1,
    "plddt_mean": -1,
    "frac_plddt_lt50": +1,
    "helix_frac": -1,
}

COORD = re.compile(r"(\d+)\s*[-‐-―]\s*(\d+)")


def auc(pos: np.ndarray, neg: np.ndarray) -> tuple[float, float, int, int]:
    """Probability that a random positive scores above a random negative, with the Mann-Whitney p.

    AUC rather than a difference of means: these features are bounded, skewed and on four different
    scales, and the question asked of them is only ever "does it rank one class above the other"."""
    pos = pos[np.isfinite(pos)]
    neg = neg[np.isfinite(neg)]
    if len(pos) < 3 or len(neg) < 3:
        return float("nan"), float("nan"), len(pos), len(neg)
    u, p = stats.mannwhitneyu(pos, neg, alternative="two-sided")
    return u / (len(pos) * len(neg)), p, len(pos), len(neg)


def report(title: str, df: pd.DataFrame, mask_pos: pd.Series, mask_neg: pd.Series,
           pos_name: str, neg_name: str) -> None:
    print(f"\n{title}")
    print(f"  {pos_name}: {int(mask_pos.sum())}   {neg_name}: {int(mask_neg.sum())}")
    if mask_pos.sum() < 3 or mask_neg.sum() < 3:
        print("  too few rows on one side to say anything")
        return
    print(f"  {'feature':24s} {'AUC':>7s} {'p':>9s} {'n+':>5s} {'n-':>5s}   "
          f"median {pos_name[:12]} / {neg_name[:12]}")
    rows = []
    for f, direction in FEATURES.items():
        if f not in df.columns:
            continue
        v = pd.to_numeric(df[f], errors="coerce").to_numpy(float) * direction
        a, p, npos, nneg = auc(v[mask_pos.to_numpy()], v[mask_neg.to_numpy()])
        if not np.isfinite(a):
            continue
        mp = np.nanmedian(v[mask_pos.to_numpy()]) * direction
        mn = np.nanmedian(v[mask_neg.to_numpy()]) * direction
        rows.append((abs(a - 0.5), f, a, p, npos, nneg, mp, mn))
    for _, f, a, p, npos, nneg, mp, mn in sorted(rows, reverse=True):
        star = "***" if p < 0.001 else "**" if p < 0.01 else "*" if p < 0.05 else ""
        print(f"  {f:24s} {a:7.3f} {p:9.2g} {npos:5d} {nneg:5d}   "
              f"{mp:8.3f} / {mn:8.3f} {star}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", help="the output of nes_accessibility.py")
    ap.add_argument("--source", help="the ScheMatiQ export, for the paper's own burial statement "
                                     "and the mutation evidence")
    ap.add_argument("--ordered-plddt", type=float, default=70.0,
                    help="pLDDT above which a segment counts as ordered (default 70)")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str, low_memory=False).fillna("")
    # Coerced rather than compared to "1" or to 1: the column's dtype depends on the pandas version
    # (3.0 reads strings as str, earlier ones as object), and the wrong guess silently selects no rows.
    covers = pd.to_numeric(df["af_covers_segment"], errors="coerce").fillna(0).astype(int)
    df = df[covers == 1].reset_index(drop=True)
    print(f"{len(df)} segments measured on an AlphaFold model, "
          f"{df.uniprot_accession.nunique()} proteins")

    for f in FEATURES:
        if f in df.columns:
            df[f] = pd.to_numeric(df[f], errors="coerce")
    ordered = df["plddt_mean"] >= args.ordered_plddt
    print(f"  of them ordered (pLDDT >= {args.ordered_plddt:.0f}): {int(ordered.sum())}")

    # The paper's own words, and the mutation evidence, joined from the export.
    stated = pd.Series([""] * len(df), index=df.index)
    verdict = pd.Series([""] * len(df), index=df.index)
    blocking = pd.Series([""] * len(df), index=df.index)
    if args.source:
        src = pd.read_csv(args.source, dtype=str, low_memory=False).fillna("")
        # On the document as well as the unit name. A unit name repeats across papers ("Mek1 NES" in
        # three of them), and joining on it alone would hand one paper's verdict to another's segment.
        key = [c for c in ("Source Document", "Observation Unit") if c in src.columns
               and c in df.columns]
        cols = [c for c in ("Nes Buried In Protein Structure", "Nes Verdict",
                            "Mutations In Nes Blocking Export") if c in src.columns]
        if key and cols:
            dup = src.duplicated(key).sum()
            if dup:
                print(f"  ({dup} export rows share a {' + '.join(key)}; the first of each is used)")
            j = df[key].merge(src[key + cols].drop_duplicates(key), on=key, how="left").fillna("")
            if "Nes Buried In Protein Structure" in cols:
                stated = j["Nes Buried In Protein Structure"].str.split(" - ").str[0] \
                    .str.strip().str.lower()
            if "Nes Verdict" in cols:
                verdict = j["Nes Verdict"].str.split(" - ").str[0].str.strip().str.lower()
            if "Mutations In Nes Blocking Export" in cols:
                blocking = j["Mutations In Nes Blocking Export"].str.strip()
            stated.index = verdict.index = blocking.index = df.index
        else:
            print(f"  (could not join the export: need 'Observation Unit' in both and one of "
                  f"'Nes Verdict', 'Nes Buried In Protein Structure')")

    # ---------------------------------------------------------------- 1. calibration
    print("\n" + "=" * 78)
    print("1. CALIBRATION - does the computed burial agree with what the paper said?")
    print("=" * 78)
    counts = stated[stated != ""].value_counts()
    print("  the paper's own statement, where it made one:")
    for k, v in counts.items():
        print(f"    {v:4d}  {k}")
    report("exposed vs buried, as stated by the paper:", df,
           stated.eq("exposed"), stated.isin(["buried", "partially buried"]),
           "stated exposed", "stated buried")

    # ---------------------------------------------------------------- 2. function
    print("\n" + "=" * 78)
    print("2. FUNCTION - tested and works vs tested and does not")
    print("=" * 78)
    train = df["use_for_training"] == "True"
    pos, neg = train & (df["label"] == "1"), train & (df["label"] == "0")
    report("all measured segments:", df, pos, neg, "functional", "non-functional")
    report(f"ordered segments only (pLDDT >= {args.ordered_plddt:.0f}):", df,
           pos & ordered, neg & ordered, "functional", "non-functional")

    # ---------------------------------------------------------------- 3. the paradox set
    print("\n" + "=" * 78)
    print("3. THE PARADOX SET - a mutation-validated NES and another motif in the same protein")
    print("=" * 78)
    primary = pos & verdict.str.startswith("proven nes") & blocking.ne("")
    prot_with_primary = set(df.loc[primary, "uniprot_accession"]) - {""}
    # Another segment of the same protein that does not overlap any of its primaries.
    def spans(mask):
        out: dict[str, list[tuple[int, int]]] = {}
        for _, r in df[mask].iterrows():
            s = pd.to_numeric(r.get("af_segment_start"), errors="coerce")
            n = pd.to_numeric(r.get("nes_length"), errors="coerce")
            if np.isfinite(s) and np.isfinite(n):
                out.setdefault(r.uniprot_accession, []).append((int(s), int(s + n - 1)))
        return out
    pspans = spans(primary)
    secondary = []
    for i, r in df.iterrows():
        acc = r.uniprot_accession
        if acc not in prot_with_primary or primary.iloc[i]:
            continue
        s = pd.to_numeric(r.get("af_segment_start"), errors="coerce")
        n = pd.to_numeric(r.get("nes_length"), errors="coerce")
        if not (np.isfinite(s) and np.isfinite(n)):
            continue
        a, b = int(s), int(s + n - 1)
        if all(b < x or a > y for x, y in pspans.get(acc, [])):
            secondary.append(i)
    sec = pd.Series(df.index.isin(secondary), index=df.index)
    print(f"  proteins with a mutation-validated primary NES, measured: {len(prot_with_primary)}")
    print(f"  primary segments: {int(primary.sum())}   other segments on those proteins: "
          f"{int(sec.sum())}")
    if sec.sum():
        print("  what the papers concluded about those other segments:")
        for k, v in verdict[sec].replace("", "(none)").value_counts().items():
            print(f"    {v:4d}  {k}")
    report("primary (mutation-validated) vs every other motif on the same proteins:", df,
           primary, sec, "primary", "secondary")
    report("primary vs the other motifs a paper tested and rejected:", df,
           primary, sec & verdict.str.startswith("proven not nes"), "primary", "tested-negative")
    report("primary vs the other motifs that are themselves proven NESs:", df,
           primary, sec & verdict.str.startswith("proven nes"), "primary", "proven second NES")

    # Paired, one number per protein: the confounders a corpus-wide test cannot remove. Which
    # proteins get a mutation-validated NES is not a random sample of proteins - they are the
    # well-studied ones, and regulatory proteins with long disordered regions are over-represented
    # among them - so a corpus-wide AUC can be carried entirely by that and say nothing about burial.
    #
    # Run twice. Against every other motif, and against only the motifs a paper tested and rejected:
    # the first mixes in the second NESs that are themselves proven to work, which the hypothesis
    # expects to be accessible, so including them dilutes the very contrast being measured.
    def paired(label: str, other: pd.Series) -> None:
        print(f"\n  paired within each protein, primary vs {label}:")
        for f in ("phi_rsa_mean", "rsa_mean", "phi_contacts_mean", "contacts_mean", "plddt_mean"):
            if f not in df.columns:
                continue
            pairs = []
            for acc in sorted(prot_with_primary):
                a = df.loc[primary & (df.uniprot_accession == acc), f].dropna()
                b = df.loc[other & (df.uniprot_accession == acc), f].dropna()
                if len(a) and len(b):
                    pairs.append((a.mean(), b.mean()))
            if len(pairs) < 5:
                print(f"    {f:22s} only {len(pairs)} proteins have both kinds - not enough to pair")
                continue
            pa, pb = np.array([x for x, _ in pairs]), np.array([y for _, y in pairs])
            _, p = stats.wilcoxon(pa, pb)
            # Reported as the count as well as the p: with fifty-odd pairs the direction in how many
            # proteins is the number that says whether this would ever work as a per-protein rule.
            print(f"    {f:22s} n={len(pairs):3d} proteins   primary {pa.mean():8.3f}   "
                  f"other {pb.mean():8.3f}   Wilcoxon p={p:.3g}   "
                  f"primary more accessible in {int((pa > pb).sum())}/{len(pairs)}")

    paired("every other motif", sec)
    paired("only the motifs a paper tested and rejected",
           sec & verdict.str.startswith("proven not nes"))

    # ---------------------------------------------------------------- 4. the cost of a filter
    print("\n" + "=" * 78)
    print("4. WHAT A FILTER WOULD COST")
    print("=" * 78)
    print("  Rule: drop a presumed-negative window when it is ordered and its Phi side chains are")
    print("  buried. Read the two right-hand columns together - the second is the price.")
    print(f"\n  {'phi_rsa <':>10s} {'negatives dropped':>19s} {'POSITIVES dropped':>19s} "
          f"{'precision':>10s}")
    npos, nneg = int((pos & ordered).sum()), int((neg & ordered).sum())
    for t in (0.05, 0.10, 0.15, 0.20, 0.25, 0.30, 0.40):
        hit = ordered & (df["phi_rsa_mean"] < t)
        dn, dp = int((hit & neg).sum()), int((hit & pos).sum())
        prec = dn / (dn + dp) if dn + dp else float("nan")
        print(f"  {t:10.2f} {dn:8d} / {nneg:<8d} {dp:8d} / {npos:<8d} {prec:10.2f}")
    print("\n  precision here is the share of dropped segments that really are non-functional. A rule")
    print("  worth using has to beat the base rate, which is what you get by dropping at random:")
    print(f"  {nneg / (npos + nneg):.2f} on these ordered segments.")


if __name__ == "__main__":
    main()
