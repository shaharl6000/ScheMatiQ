"""Embed each NES peptide with AAindex: a fixed-length vector of amino-acid properties.

Every AAindex1 index (566 published scales of hydrophobicity, helix propensity, volume, charge, ...) gives one
number per amino acid. Indices with a missing value are dropped, the rest are standardized across the 20
amino acids, and PCA turns them into a few components per residue (8 by default, most of the variance). A
NES of any length becomes the mean, standard deviation, minimum and maximum of each component over its
residues, plus the same means over its first, middle and last third (where the hydrophobic positions sit).

Only the ScheMatiQ peptide (nes_peptide) is used; nothing comes from UniProt.

Usage:
    python backend/scripts/nes_dataset/embed_nes_aaindex.py "C:/Users/.../schematiq_..._predictor_schematiq_only.csv"
Writes <input>_aaindex.csv: the input table plus columns aai_*. Rows without a peptide get empty cells.
"""
from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

AA_ORDER = "ARNDCQEGHILKMFPSTWYV"   # the order of the values in an AAindex1 record
DEFAULT_AAINDEX = Path(__file__).with_name("resources") / "aaindex1"
STATS = ("mean", "std", "min", "max")
THIRDS = ("n", "mid", "c")


def read_aaindex(path: Path) -> tuple[list[str], np.ndarray]:
    """(index ids, matrix of n_indices x 20) from an AAindex1 flat file; indices with an NA value are skipped."""
    ids, rows = [], []
    lines = path.read_text(encoding="latin-1").splitlines()
    i = 0
    while i < len(lines):
        if lines[i].startswith("H "):
            cur = lines[i][2:].strip()
        if lines[i].startswith("I "):
            vals = (lines[i + 1] + " " + lines[i + 2]).split()
            if len(vals) == 20 and "NA" not in vals:
                ids.append(cur)
                rows.append([float(v) for v in vals])
            i += 3
            continue
        i += 1
    return ids, np.array(rows)


def residue_components(matrix: np.ndarray, k: int) -> tuple[dict[str, np.ndarray], np.ndarray]:
    """{amino acid: k PCA components}, and the share of variance each component explains."""
    z = (matrix - matrix.mean(axis=1, keepdims=True)) / matrix.std(axis=1, keepdims=True)
    x = z.T                                     # 20 amino acids x n_indices
    x = x - x.mean(axis=0)
    u, s, _ = np.linalg.svd(x, full_matrices=False)
    comps = u[:, :k] * s[:k]
    comps = comps / comps.std(axis=0)           # each component on the same scale
    explained = s ** 2 / (s ** 2).sum()
    return {aa: comps[j] for j, aa in enumerate(AA_ORDER)}, explained[:k]


def embed(pep: str, code: dict[str, np.ndarray], k: int) -> np.ndarray | None:
    res = [code[a] for a in pep.upper() if a in code]
    if len(res) < 3:
        return None
    m = np.array(res)
    parts = [m.mean(0), m.std(0), m.min(0), m.max(0)]
    for chunk in np.array_split(m, 3):
        parts.append(chunk.mean(0) if len(chunk) else np.zeros(k))
    return np.concatenate(parts)


def column_names(k: int) -> list[str]:
    return [f"aai_{s}_{c + 1}" for s in STATS for c in range(k)] + \
           [f"aai_{t}third_mean_{c + 1}" for t in THIRDS for c in range(k)]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table with a nes_peptide column")
    ap.add_argument("--aaindex", type=Path, default=DEFAULT_AAINDEX, help="AAindex1 flat file")
    ap.add_argument("--components", type=int, default=8, help="PCA components per residue (default 8)")
    ap.add_argument("--out", type=Path, help="output CSV (default: <input>_aaindex.csv)")
    args = ap.parse_args()

    ids, matrix = read_aaindex(args.aaindex)
    code, explained = residue_components(matrix, args.components)
    print(f"AAindex: {len(ids)} indices without missing values; {args.components} components explain "
          f"{explained.sum():.0%} of their variance ({', '.join(f'{e:.0%}' for e in explained)})")

    df = pd.read_csv(args.table, dtype=str).fillna("")
    cols = column_names(args.components)
    emb = [embed(p, code, args.components) for p in df["nes_peptide"]]
    vecs = pd.DataFrame([e if e is not None else [np.nan] * len(cols) for e in emb], columns=cols, index=df.index)
    out = pd.concat([df, vecs.round(4)], axis=1)
    out_path = args.out or args.table.with_name(args.table.stem + "_aaindex.csv")
    out.to_csv(out_path, index=False, encoding="utf-8-sig")
    print(f"Wrote {out_path}: {sum(e is not None for e in emb)} of {len(df)} rows embedded, {len(cols)} columns")


if __name__ == "__main__":
    main()
