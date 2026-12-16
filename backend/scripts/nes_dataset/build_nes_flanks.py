"""The 10 residues on each side of the NES, as two columns - and, with --model, their ESM-2 vectors.

The NES itself is already in the table and already embedded. What is NOT in the model is what sits
immediately around it, and there is a reason to think it matters: CRM1 contacts residues beyond the four
Phi pockets, acidic and proline-rich flanks are part of several published consensus classes, and the ctx
vector the model already has is the MEAN over the NES residues read in the protein - it carries the
protein's influence on those residues, not the neighbours themselves.

So: left = the 10 residues before the NES, right = the 10 after, both read off protein_sequence with the
table's own coordinates. Shorter near a terminus; empty for a row with no protein match.

With --model each flank is also embedded, read IN THE PROTEIN - the window is built exactly as
embed_nes_esm.py builds it (the table's peptide put in place of the stretch it matches, a long protein cut
to a window round the NES), and the flank vectors are the mean of the last-layer vectors over the flank
residues of that window. One ESM pass per row covers both flanks, so this costs what one embedding run
costs.

A warning the output makes measurable, not an argument: a flank can contain a NEIGHBOURING row's NES. In
this table the negatives are often segments of the same proteins as the positives, so a 10-residue flank
sometimes holds an annotated NES of another row - which would hand the model a second NES as a feature of
the first. flank_overlaps_other_nes counts it; check it before believing any gain.

Usage:
    python backend/scripts/nes_dataset/build_nes_flanks.py <predictor table CSV> \
        [--width 10] [--model facebook/esm2_t6_8M_UR50D] [--threads 4]
Writes <table>_flanks.csv always, and <table>_flanks_<model short name>.npz with --model.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

WIDTH = 10


def coordinates(r: pd.Series) -> tuple[int, int] | None:
    """(start, end) of the NES in protein_sequence, from the table's own distance columns."""
    seq = r.get("protein_sequence", "")
    if not seq or not r.get("dist_to_n_terminus", "") or not r.get("dist_to_c_terminus", ""):
        return None
    try:
        s = int(float(r["dist_to_n_terminus"]))
        e = len(seq) - int(float(r["dist_to_c_terminus"]))
    except (TypeError, ValueError):
        return None
    if not (0 <= s < e <= len(seq)):
        return None
    return s, e


def flanks(df: pd.DataFrame, width: int = WIDTH) -> pd.DataFrame:
    """The two flanking windows per row, with their lengths and why they are short when they are."""
    left, right, ln, rn, note = [], [], [], [], []
    for _, r in df.iterrows():
        c = coordinates(r)
        if c is None:
            left.append(""); right.append(""); ln.append(0); rn.append(0)
            note.append("no protein coordinates")
            continue
        s, e = c
        seq = r["protein_sequence"]
        a, b = seq[max(0, s - width):s], seq[e:e + width]
        left.append(a); right.append(b); ln.append(len(a)); rn.append(len(b))
        why = []
        if len(a) < width:
            why.append("near the N terminus")
        if len(b) < width:
            why.append("near the C terminus")
        note.append("; ".join(why))
    return pd.DataFrame({"nes_flank_left": left, "nes_flank_right": right,
                         "flank_left_len": ln, "flank_right_len": rn, "flank_note": note},
                        index=df.index)


def overlaps_other_nes(df: pd.DataFrame, f: pd.DataFrame, width: int = WIDTH) -> pd.Series:
    """Does a row's flank cover a stretch that another row of the SAME protein annotates as its NES?

    Counted per row, not dropped: it is for reading before trusting a gain, because a flank that holds a
    neighbour's NES gives the model a second NES as a feature of the first."""
    by_acc: dict[str, list[tuple[int, int]]] = {}
    for i, r in df.iterrows():
        c = coordinates(r)
        if c and r.get("uniprot_accession", ""):
            by_acc.setdefault(r["uniprot_accession"], []).append((i, c[0], c[1]))
    out = pd.Series(0, index=df.index, dtype=int)
    for i, r in df.iterrows():
        c = coordinates(r)
        if c is None:
            continue
        s, e = c
        spans = [(max(0, s - width), s), (e, e + width)]
        n = 0
        for j, s2, e2 in by_acc.get(r.get("uniprot_accession", ""), []):
            if j == i:
                continue
            if any(s2 < hi and e2 > lo for lo, hi in spans):
                n += 1
        out.loc[i] = n
    return out


def embed(df: pd.DataFrame, f: pd.DataFrame, model_name: str, threads: int, width: int):
    """Mean ESM-2 vector of each flank, read inside the protein window the NES is read in."""
    import torch
    from transformers import AutoTokenizer, EsmModel

    from embed_nes_esm import nes_window, residue_vectors

    torch.set_num_threads(threads)
    tok = AutoTokenizer.from_pretrained(model_name)
    model = EsmModel.from_pretrained(model_name).eval()
    dim = model.config.hidden_size
    L = np.full((len(df), dim), np.nan, dtype=np.float32)
    R = np.full((len(df), dim), np.nan, dtype=np.float32)
    t0 = time.time()
    for k, (i, r) in enumerate(df.iterrows()):
        c = coordinates(r)
        pep = r.get("nes_peptide", "")
        if c and pep:
            s, e = c
            win, ws, we = nes_window(r["protein_sequence"], pep, s, e)
            V = residue_vectors(win, tok, model)
            a, b = V[max(0, ws - width):ws], V[we:we + width]
            if len(a):
                L[k] = a.mean(0)
            if len(b):
                R[k] = b.mean(0)
        if k % 100 == 0:
            print(f"  {k}/{len(df)}  {time.time() - t0:.0f}s", flush=True)
    return L, R, dim


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--width", type=int, default=WIDTH, help="residues on each side (default 10)")
    ap.add_argument("--model", help="an ESM-2 model id; without it only the two columns are written")
    ap.add_argument("--threads", type=int, default=4)
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    df.columns = [c.lstrip("﻿") for c in df.columns]
    f = flanks(df, args.width)
    f["flank_overlaps_other_nes"] = overlaps_other_nes(df, f, args.width)

    out = args.table.with_name(args.table.stem + "_flanks.csv")
    f.to_csv(out, index=False, encoding="utf-8")

    tr = df["use_for_training"] == "True" if "use_for_training" in df.columns else pd.Series(True, df.index)
    ft = f[tr]
    print(f"{len(df)} rows ({tr.sum()} trainable). Flanks of {args.width} residues each side:")
    print(f"  both flanks full          {((ft.flank_left_len == args.width) & (ft.flank_right_len == args.width)).sum()}")
    print(f"  one or both short         {((ft.flank_left_len < args.width) | (ft.flank_right_len < args.width)).sum()}"
          f"  (of which no coordinates at all: {(ft.flank_note == 'no protein coordinates').sum()})")
    ov = ft["flank_overlaps_other_nes"]
    print(f"  flank covers ANOTHER row's annotated NES: {(ov > 0).sum()} rows "
          f"({(ov > 0).mean():.1%}) - read this before trusting any gain")
    if "label" in df.columns:
        y = (df.loc[tr, "label"] == "1")
        print(f"    among positives {(ov[y.values] > 0).mean():.1%}, "
              f"among negatives {(ov[~y.values] > 0).mean():.1%}")
    print(f"wrote {out}")

    if args.model:
        L, R, dim = embed(df, f, args.model, args.threads, args.width)
        short = args.model.split("/")[-1]
        npz = args.table.with_name(f"{args.table.stem}_flanks_{short}.npz")
        np.savez_compressed(npz, row=np.asarray(df.index), left=L, right=R,
                            has_left=~np.isnan(L).any(1), has_right=~np.isnan(R).any(1))
        print(f"wrote {npz}  (dim {dim}, left {(~np.isnan(L).any(1)).sum()}, "
              f"right {(~np.isnan(R).any(1)).sum()})")


if __name__ == "__main__":
    main()
