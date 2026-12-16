"""Position-aware features for an NES window: which hydrophobic slot holds which residue.

Why these exist. The features in build_nes_decoys.sequence_features are all aggregates - counts,
fractions, means, min and max of the Phi spacing. Measured on 454 tested mutants, they move just as much
for a mutation that abolished export (median 15 of 36 features) as for one with no effect (median 16):
they register that a mutation happened and not whether it mattered, because nothing in them says WHICH
position changed. A substitution at a Phi position and one in a spacer shift frac_phi and hydropathy by
about the same amount, and only the first destroys the signal.

So: fit the consensus Phi1-X(a)-Phi2-X(b)-Phi3-X(c)-Phi4 to the window, then describe each slot
separately - the residue standing in it, by property, and the spacer that follows it. A mutation that
turns Phi2 into alanine now moves pos_phi2_* and nothing else; one that changes a spacer residue moves
pos_spacer*_* instead.

Where the consensus cannot be fitted at all, every slot feature is the sentinel NO_MATCH (-9) and
pos_matched is 0. That is a real state, not missing data: a mutation strong enough to break the pattern
is exactly the kind that abolishes export, so the absence must be carried as a value. Nothing here is
ever left empty, for the reason the decoy table's docstring gives - a cell that is empty for one kind of
row and filled for another names the label.

Among several possible fits the one with the most hydrophobic Phi positions wins (ties broken by the
leftmost), so the choice is deterministic and does not depend on the order the spacings are tried.

positional_features(df) mirrors sequence_features(df): same index, concatenate it alongside.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_decoys import KYTE_DOOLITTLE, PHI  # noqa: E402

NO_MATCH = -9          # no consensus could be fitted; see the module docstring
N_SLOTS = 4            # Phi1..Phi4
N_SPACERS = 3          # the gaps between them

# Side-chain volume in cubic angstroms (Zamyatnin 1972), the property an alanine substitution changes
# most sharply: L is 166.7 and A is 88.6, while their hydropathy differs by only 2.0.
VOLUME = {"A": 88.6, "R": 173.4, "N": 114.1, "D": 111.1, "C": 108.5, "Q": 143.8, "E": 138.4,
          "G": 60.1, "H": 153.2, "I": 166.7, "L": 166.7, "K": 168.6, "M": 162.9, "F": 189.9,
          "P": 112.7, "S": 89.0, "T": 116.1, "W": 227.8, "Y": 193.6, "V": 140.0}
ALIPHATIC = set("ILVAM")
AROMATIC = set("FWY")

# The published NES classes' spacings, as (a, b, c) in Phi1-X(a)-Phi2-X(b)-Phi3-X(c)-Phi4. Generated
# rather than listed one by one: every combination the classes cover, so a window is never rejected for
# sitting between two named classes.
#
# The grid is symmetric in a and c on purpose. The forward classes put the tight 1-2 spacer LAST, and an
# earlier version allowed c only 1 or 2 for that reason - but Fung et al. 2015 (eLife 4:e11338) showed a
# peptide can sit in the CRM1 groove in the reverse orientation (the "minus" classes, 1a-R / 1b-R), and
# there the tight spacer comes FIRST, so c reaches 3. Capping c at 2 refused those windows outright.
# Which way round a fitted window is, is reported as pos_reverse rather than assumed, because the four
# consecutive-gap COUNTS the tree model uses (hyd_spacing_3 and the rest) are order-free and cannot say.
SPACINGS = [(a, b, c) for a in (1, 2, 3) for b in (1, 2, 3) for c in (1, 2, 3)]
PATTERNS = {(a, b, c): re.compile(f"(?=([{PHI}]).{{{a}}}([{PHI}]).{{{b}}}([{PHI}]).{{{c}}}([{PHI}]))")
            for a, b, c in SPACINGS}


def best_match(pep: str) -> tuple[int, tuple[int, int, int, int], tuple[int, int, int]] | None:
    """(start, the four Phi offsets, the three spacer lengths) of the best consensus fit, or None.

    Best = the largest total hydropathy over the four Phi positions, because that is what CRM1's groove
    reads; the leftmost fit wins a tie."""
    best = None
    for (a, b, c), pattern in PATTERNS.items():
        for m in pattern.finditer(pep):
            start = m.start()
            offsets = (start, start + 1 + a, start + 2 + a + b, start + 3 + a + b + c)
            score = sum(KYTE_DOOLITTLE.get(pep[o], 0.0) for o in offsets)
            key = (score, -start)
            if best is None or key > best[0]:
                best = (key, start, offsets, (a, b, c))
    if best is None:
        return None
    return best[1], best[2], best[3]


def slot_properties(residue: str) -> dict[str, float]:
    """How a single slot's residue is described. Properties, not identity: a tree splits usefully on
    'the volume at Phi2 dropped by 78' and not on an arbitrary number standing for alanine."""
    return {
        "kd": KYTE_DOOLITTLE.get(residue, 0.0),
        "vol": VOLUME.get(residue, 0.0),
        "is_phi": float(residue in PHI),
        "is_aliphatic": float(residue in ALIPHATIC),
        "is_aromatic": float(residue in AROMATIC),
        "is_small": float(residue in "AGSCT"),
    }


SLOT_PROPS = tuple(slot_properties("L"))       # the property names, in a fixed order


def column_names() -> list[str]:
    cols = ["pos_matched", "pos_offset", "pos_offset_from_c", "pos_span",
            "pos_phi_slots_hydrophobic", "pos_phi_kd_sum", "pos_phi_vol_sum", "pos_phi_kd_min",
            "pos_reverse", "pos_spacer_skew"]
    for i in range(1, N_SLOTS + 1):
        cols += [f"pos_phi{i}_{p}" for p in SLOT_PROPS]
    for i in range(1, N_SPACERS + 1):
        cols += [f"pos_spacer{i}_len", f"pos_spacer{i}_acidic", f"pos_spacer{i}_basic",
                 f"pos_spacer{i}_pro_gly", f"pos_spacer{i}_kd_mean"]
    return cols


def _row(pep: str) -> dict[str, float]:
    out = {c: float(NO_MATCH) for c in column_names()}
    out["pos_matched"] = 0.0
    if not pep:
        return out
    hit = best_match(pep)
    if hit is None:
        return out
    start, offsets, spacers = hit
    residues = [pep[o] for o in offsets]
    props = [slot_properties(r) for r in residues]

    out["pos_matched"] = 1.0
    out["pos_offset"] = float(start)
    out["pos_offset_from_c"] = float(len(pep) - 1 - offsets[-1])
    out["pos_span"] = float(offsets[-1] - offsets[0] + 1)
    out["pos_phi_slots_hydrophobic"] = float(sum(p["is_phi"] for p in props))
    out["pos_phi_kd_sum"] = float(sum(p["kd"] for p in props))
    out["pos_phi_vol_sum"] = float(sum(p["vol"] for p in props))
    out["pos_phi_kd_min"] = float(min(p["kd"] for p in props))
    # Which end the tight spacer is at. 1 = first (the reverse / "minus" arrangement), 0 = last (the
    # forward one), and 0.5 when the two ends are equal and the fit says nothing either way.
    a, _b, c = spacers
    out["pos_reverse"] = 1.0 if a < c else (0.0 if a > c else 0.5)
    out["pos_spacer_skew"] = float(c - a)
    for i, p in enumerate(props, start=1):
        for name, value in p.items():
            out[f"pos_phi{i}_{name}"] = float(value)
    for i, (gap, lo) in enumerate(zip(spacers, offsets), start=1):
        inner = pep[lo + 1:lo + 1 + gap]
        out[f"pos_spacer{i}_len"] = float(gap)
        out[f"pos_spacer{i}_acidic"] = float(sum(a in "DE" for a in inner))
        out[f"pos_spacer{i}_basic"] = float(sum(a in "KR" for a in inner))
        out[f"pos_spacer{i}_pro_gly"] = float(sum(a in "PG" for a in inner))
        out[f"pos_spacer{i}_kd_mean"] = float(
            round(sum(KYTE_DOOLITTLE.get(a, 0.0) for a in inner) / len(inner), 4)) if inner else 0.0
    return out


def positional_features(df: pd.DataFrame) -> pd.DataFrame:
    """One row per row of df, in the same index: the consensus fitted to its nes_peptide, slot by slot."""
    peptides = df["nes_peptide"].fillna("").astype(str).str.upper()
    rows = [_row(p) for p in peptides]
    return pd.DataFrame(rows, index=df.index, columns=column_names())


def main():
    import argparse

    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="any table with a nes_peptide column")
    ap.add_argument("--out", type=Path, help="default: <input>_positional.csv")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    feats = positional_features(df)
    out = args.out or args.table.with_name(args.table.stem + "_positional.csv")
    pd.concat([df, feats], axis=1).to_csv(out, index=False, encoding="utf-8-sig")
    matched = feats["pos_matched"].mean()
    print(f"{len(df)} rows, {len(feats.columns)} positional features, "
          f"consensus fitted in {matched:.1%}")
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
