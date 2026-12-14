"""Positional features anchored by NESmapper's ASSAY-ONLY activity matrix.

The case for this is in README 5g. Our features are position-agnostic - `aa_L` says a leucine is present,
not which Phi pocket it sits in - and three separate results now point at that as the ceiling: tested
mutants move our features as much when export survives as when it is abolished (4b), the dominant
structure k-means finds is peptide length (5c), and four NESmapper class scores read in protein reach
0.692 +/- 0.002 where our 439 columns reach 0.699 +/- 0.021 (5g). What NESmapper has and we do not is a
**register**: a 14-residue frame with the Phi pockets at fixed offsets.

So: let its matrix choose the frame, and put our own features into that frame.

    anchor      the best-scoring 14-mer covering the segment, and which of the four classes scored it.
                This is a pure function of the sequence and the matrix - no label is read - so it may be
                computed for a training row and a held-out row alike.
    features    everything below is then indexed by POSITION IN THAT FRAME rather than by the peptide.

**Which matrix, and why it matters here more than anywhere else.** The default is `NES_profiles.txt`,
the activities as assayed on mutants of four template NESs - NOT `NES_profiles_trained.txt`, the
program's own default, which was optimised on confirmed NESs from the same literature our table is
extracted from. README 5g measured what that distinction is worth: two thirds to three quarters of
NESmapper's apparent gain, and the whole of its apparent gain in carrier specificity. An anchor is a
weaker thing than a score - it picks a frame, it does not rank - but the same caution applies, and there
is no reason to take the risk when the clean matrix is right there. Pass `--profiles` to compare.

The blocks, each switchable so each can be priced on its own:

    cells   (14)  the chosen window's own profile values, position by position - NESmapper's sum taken
                  apart. A window can total the same score by being mildly wrong everywhere or badly
                  wrong at one pocket, and only the decomposition can tell those apart.
    phi     (84)  one-hot of the residue in each of the four Phi pockets of the winning class, plus
                  whether each is a Phi residue at all. README 4b found Phi-anchored representations the
                  best thing it measured on multi-substitution mutants (ESM at the Phi positions,
                  0.758 +/- 0.007); this is the same anchor without the language model.
    chem    (42)  hydropathy, volume and charge at each of the 14 frame positions - the positional
                  version of the composition features.
    frame   (10)  which class won, where the frame sits relative to the segment, the spacer penalty, how
                  many hydrophobics are in the spacer, and the margin between the best class and the
                  second best.

`prov_anchor_in_protein` records whether the frame was found in the protein or in the bare peptide (37
of 634 trainable rows have no usable sequence). It is named `prov_` on purpose: train_nes_tree.py
excludes those by name, because provenance standing in for a label is the mistake that convention exists
to prevent.

Usage (as a library, which is how train_nes_tree.py --anchor uses it):
    from nes_anchor_features import anchor_features
    X = anchor_features(frame)                      # a DataFrame, one row per row of `frame`

Usage (to look at it):
    python backend/scripts/nes_dataset/nes_anchor_features.py <predictor table CSV> [--profiles ...]
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

from published_nes_predictors import (NESMAPPER_CLASSES, NESMAPPER_SPACER_PHI, NESMAPPER_SPACERS,
                                      RESOURCES, NESmapper, load_nesmapper_profiles)

AAS = "ACDEFGHIKLMNPQRSTVWY"
PHI = set("LIVFMWC")

# Kyte & Doolittle 1982 hydropathy, as train_nes_tree.py has it
KD = {"A": 1.8, "R": -4.5, "N": -3.5, "D": -3.5, "C": 2.5, "Q": -3.5, "E": -3.5, "G": -0.4,
      "H": -3.2, "I": 4.5, "L": 3.8, "K": -3.9, "M": 1.9, "F": 2.8, "P": -1.6, "S": -0.8,
      "T": -0.7, "W": -0.9, "Y": -1.3, "V": 4.2}
# Zamyatnin 1972 residue volumes, A^3
VOL = {"A": 88.6, "R": 173.4, "N": 114.1, "D": 111.1, "C": 108.5, "Q": 143.8, "E": 138.4, "G": 60.1,
       "H": 153.2, "I": 166.7, "L": 166.7, "K": 168.6, "M": 162.9, "F": 189.9, "P": 112.7, "S": 89.0,
       "T": 116.1, "W": 227.8, "Y": 193.6, "V": 140.0}
CHARGE = {"D": -1.0, "E": -1.0, "K": 1.0, "R": 1.0, "H": 0.5}

NAN = float("nan")
BLOCKS = ("cells", "phi", "chem", "frame")


def load_templates(path: Path | str | None = None) -> dict[str, str]:
    """The template NES printed above each profile - the sequence whose every cell is the standard
    score, and so the thing the matrix is a description of.

    Read from the file rather than hard-coded, because the Phi pockets are derived from it: a profile
    file with different templates would silently get the wrong pockets otherwise."""
    path = Path(path) if path else RESOURCES / "NES_profiles.txt"
    out: dict[str, str] = {}
    cls = None
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        head = re.match(r"^(class\S*)", line)
        if head:
            cls = head.group(1)
            continue
        if cls and cls not in out and line.startswith("\t"):
            letters = [c.strip() for c in line.split("\t") if c.strip()]
            if len(letters) == 14 and all(len(c) == 1 for c in letters):
                out[cls] = "".join(letters)
    return out


def phi_positions(templates: dict[str, str]) -> dict[str, tuple[int, ...]]:
    """The four Phi pockets of each class: the frame positions that are NOT spacer and that the class's
    own template fills with a hydrophobic residue."""
    out = {}
    for cls, tmpl in templates.items():
        if cls not in NESMAPPER_SPACERS:
            continue
        spacer = set(NESMAPPER_SPACERS[cls])
        out[cls] = tuple(i for i, c in enumerate(tmpl) if i not in spacer and c in NESMAPPER_SPACER_PHI)
    return out


class Anchorer:
    """Finds each segment's frame under a profile matrix, and describes it."""

    def __init__(self, profiles: dict[str, np.ndarray] | None = None,
                 profile_path: Path | str | None = None):
        if profiles is None:
            profiles = load_nesmapper_profiles(profile_path or RESOURCES / "NES_profiles.txt")
        self.profiles = profiles
        self.nm = NESmapper(profiles)
        self.templates = load_templates(profile_path or RESOURCES / "NES_profiles.txt")
        self.phi = phi_positions(self.templates)
        if not all(len(v) == 4 for v in self.phi.values()):
            raise SystemExit(f"expected four Phi pockets per class, got "
                             f"{ {k: len(v) for k, v in self.phi.items()} }")
        self._cache: dict[tuple, tuple] = {}

    # -- finding the frame --------------------------------------------------------------------

    def frame(self, pep: str, protein: str = "", start: int = 0, end: int = 0,
              min_overlap: int = 8) -> tuple[str, str, int, bool, float]:
        """(class, the 14 residues, the frame's offset from the segment start, found in protein,
        margin over the runner-up class).

        In protein when a sequence is available - that is both the better reading (README 5g: 0.638
        against 0.596) and the only one with a trustworthy register, since NESmapper pads a peptide
        shorter than 14 residues with leading S and reads it out of frame. Otherwise the bare peptide,
        padding and all, which is what the tool itself would do."""
        key = (pep, protein, start, end)
        got = self._cache.get(key)
        if got is not None:
            return got
        best = (None, "", 0, False, NAN)
        scores: dict[str, float] = {}
        if protein and start and end and start <= end:
            want = min(min_overlap, end - start + 1)
            lo = max(0, start - 14 + want - 1)
            hi = min(len(protein) - 14, end - want)
            if hi >= lo:
                top = (-np.inf, None, 0)
                for cls in NESMAPPER_CLASSES:
                    s = self.nm.scan(protein, cls)[lo:hi + 1]
                    if not s.size:
                        continue
                    j = int(np.argmax(s))
                    scores[cls] = float(s[j])
                    if s[j] > top[0]:
                        top = (float(s[j]), cls, lo + j)
                if top[1]:
                    i = top[2]
                    best = (top[1], protein[i:i + 14], i + 1 - start, True, NAN)
        if best[0] is None and pep:
            top = (-np.inf, None, "")
            for a, b, w, s, cls in self.nm.windows(pep, flanks=False):
                if b - a != 13:
                    continue                      # the padded N-terminal windows have no clean frame
                if s > scores.get(cls, -np.inf):
                    scores[cls] = s
                if s > top[0]:
                    top = (s, cls, w)
            if top[1]:
                padded = max(0, 14 - len(pep))
                best = (top[1], top[2], -padded, False, NAN)
        if best[0] is not None and len(scores) > 1:
            ranked = sorted(scores.values(), reverse=True)
            best = (*best[:4], ranked[0] - ranked[1])
        self._cache[key] = best
        return best

    # -- describing it ------------------------------------------------------------------------

    def describe(self, pep: str, protein: str = "", start: int = 0, end: int = 0,
                 blocks=BLOCKS) -> dict[str, float]:
        cls, win, offset, in_prot, margin = self.frame(pep, protein, start, end)
        f: dict[str, float] = {}
        if "cells" in blocks:
            f.update({f"anc_cell_{j}": NAN for j in range(14)})
        if "phi" in blocks:
            for k in range(4):
                f.update({f"anc_phi{k}_{a}": NAN for a in AAS})
                f[f"anc_phi{k}_is_phi"] = NAN
        if "chem" in blocks:
            for j in range(14):
                f[f"anc_kd_{j}"] = NAN
                f[f"anc_vol_{j}"] = NAN
                f[f"anc_chg_{j}"] = NAN
        if "frame" in blocks:
            for c in NESMAPPER_CLASSES:
                f[f"anc_is_{c.replace('class-', '')}"] = NAN
            f["anc_offset"] = NAN
            f["anc_spacer_penalty"] = NAN
            f["anc_spacer_phi"] = NAN
            f["anc_class_margin"] = NAN
            f["anc_phi_pockets_filled"] = NAN
        f["prov_anchor_in_protein"] = float(in_prot)
        if cls is None or len(win) != 14:
            return f

        m = self.profiles[cls]
        if "cells" in blocks:
            for j, aa in enumerate(win):
                r = self.nm._row.get(aa)
                f[f"anc_cell_{j}"] = float(m[r, j]) if r is not None else NAN
        if "phi" in blocks:
            for k, j in enumerate(self.phi[cls]):
                aa = win[j]
                for a in AAS:
                    f[f"anc_phi{k}_{a}"] = 1.0 if aa == a else 0.0
                f[f"anc_phi{k}_is_phi"] = 1.0 if aa in PHI else 0.0
        if "chem" in blocks:
            for j, aa in enumerate(win):
                f[f"anc_kd_{j}"] = KD.get(aa, NAN)
                f[f"anc_vol_{j}"] = VOL.get(aa, NAN)
                f[f"anc_chg_{j}"] = CHARGE.get(aa, 0.0)
        if "frame" in blocks:
            for c in NESMAPPER_CLASSES:
                f[f"anc_is_{c.replace('class-', '')}"] = 1.0 if c == cls else 0.0
            f["anc_offset"] = float(offset)
            f["anc_spacer_penalty"] = self.nm._spacer_penalty(win, cls)
            f["anc_spacer_phi"] = float(sum(1 for i in NESMAPPER_SPACERS[cls]
                                            if win[i] in NESMAPPER_SPACER_PHI))
            f["anc_class_margin"] = float(margin)
            f["anc_phi_pockets_filled"] = float(sum(1 for j in self.phi[cls] if win[j] in PHI))
        return f


def anchor_features(frame: pd.DataFrame, profiles=None, profile_path=None, blocks=BLOCKS,
                    starts=None, ends=None) -> pd.DataFrame:
    """One row of anchored features per row of `frame`, in its order.

    `frame` needs `nes_peptide`, and for the in-protein frame `protein_sequence` plus either
    `starts`/`ends` (1-based, inclusive) or a peptide that occurs in the sequence."""
    a = Anchorer(profiles, profile_path)
    peps = [str(p or "").upper() for p in frame["nes_peptide"]]
    if "protein_sequence" in frame:
        prots = [str(p or "").upper() for p in frame["protein_sequence"]]
    else:
        prots = [""] * len(frame)
    if starts is None or ends is None:
        starts, ends = [], []
        for pep, prot in zip(peps, prots):
            i = prot.find(pep) if pep and prot else -1
            starts.append(i + 1 if i >= 0 else 0)
            ends.append(i + len(pep) if i >= 0 else 0)
    rows = [a.describe(p, q, int(s), int(e), blocks)
            for p, q, s, e in zip(peps, prots, starts, ends)]
    return pd.DataFrame(rows, index=frame.index).astype(float)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--profiles", type=Path,
                    help="NESmapper profile file (default NES_profiles.txt, the ASSAY-ONLY matrix)")
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy() if "use_for_training" in df.columns else df
    X = anchor_features(t, profile_path=args.profiles)
    y = (t["label"] == "1").astype(int).to_numpy() if "label" in t.columns else None

    a = Anchorer(profile_path=args.profiles)
    print(f"templates: " + ", ".join(f"{k} {v}" for k, v in a.templates.items()))
    print(f"Phi pockets: " + ", ".join(f"{k} {v}" for k, v in a.phi.items()))
    print(f"\n{len(t)} rows -> {X.shape[1]} anchored columns")
    print(f"frame found in the protein for {int(X['prov_anchor_in_protein'].sum())} rows, "
          f"in the bare peptide for {int((X['prov_anchor_in_protein'] == 0).sum())}")
    got = X["anc_cell_0"].notna()
    print(f"no frame at all: {int((~got).sum())} rows")
    counts = {c.replace("class-", ""): int(X[f"anc_is_{c.replace('class-', '')}"].sum())
              for c in NESMAPPER_CLASSES}
    print(f"winning class: {counts}")
    print(f"Phi pockets actually filled by a hydrophobic: "
          f"mean {X['anc_phi_pockets_filled'].mean():.2f} of 4")
    if y is not None:
        from sklearn.metrics import roc_auc_score
        print("\nsingle-column ROC AUC, the ten strongest (a picture, not a held-out estimate):")
        scores = []
        for c in X.columns:
            if c.startswith("prov_"):
                continue
            v = X[c].to_numpy()
            ok = np.isfinite(v)
            if ok.sum() > 50 and len(set(y[ok])) > 1 and len(set(v[ok])) > 1:
                scores.append((abs(roc_auc_score(y[ok], v[ok]) - 0.5) + 0.5, c,
                               roc_auc_score(y[ok], v[ok])))
        for _, c, raw in sorted(scores, reverse=True)[:10]:
            print(f"   {c:<28}{raw:.3f}")
    if args.out:
        X.to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
