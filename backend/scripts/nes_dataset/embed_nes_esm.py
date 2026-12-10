"""Embed each NES with ESM-2, a protein language model, in two ways.

- ctx: ESM-2 runs on the protein sequence (protein_sequence, from UniProt) with the ScheMatiQ peptide set in
  place of the stretch it matches, and the per-residue vectors of the NES residues are averaged. The NES is
  read with its surroundings. A protein longer than ESM's limit is cut to a window centred on the NES.
- pep: ESM-2 runs on the ScheMatiQ peptide alone (for rows with no sequence, and for comparison).

The NES itself always comes from ScheMatiQ (nes_peptide, placed by dist_to_n_terminus / dist_to_c_terminus);
UniProt gives only the sequence around it.

Usage:
    python backend/scripts/nes_dataset/embed_nes_esm.py <predictor table CSV> --model facebook/esm2_t12_35M_UR50D [--training-only]
Writes <input>_esm_<model short name>.npz with: row (index into the table), ctx, pep (float32 matrices; a row
without a vector is all NaN), has_ctx, has_pep.
"""
from __future__ import annotations

import argparse
import time
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from transformers import AutoTokenizer, EsmModel

MAX_RESIDUES = 1000   # ESM-2 was trained on up to 1022 residues; longer proteins get a window round the NES


def nes_window(seq: str, pep: str, s: int, e: int) -> tuple[str, int, int]:
    """The sequence with the ScheMatiQ peptide in place of seq[s:e], cut to MAX_RESIDUES round the NES.
    Returns (window, start, end) of the NES inside the window."""
    full = seq[:s] + pep + seq[e:]
    ns, ne = s, s + len(pep)
    if len(full) <= MAX_RESIDUES:
        return full, ns, ne
    mid = (ns + ne) // 2
    lo = min(max(0, mid - MAX_RESIDUES // 2), len(full) - MAX_RESIDUES)
    return full[lo:lo + MAX_RESIDUES], ns - lo, ne - lo


@torch.no_grad()
def residue_vectors(seq: str, tok, model) -> np.ndarray:
    """(len(seq), dim) last-layer vectors, without the start / end tokens."""
    enc = tok(seq, return_tensors="pt", add_special_tokens=True)
    out = model(**enc).last_hidden_state[0]
    return out[1:-1].float().numpy()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--model", default="facebook/esm2_t12_35M_UR50D")
    ap.add_argument("--training-only", action="store_true", help="only rows with use_for_training = True")
    ap.add_argument("--threads", type=int, default=8)
    args = ap.parse_args()
    torch.set_num_threads(args.threads)

    df = pd.read_csv(args.table, dtype=str).fillna("")
    rows = df.index[df["use_for_training"] == "True"] if args.training_only else df.index
    tok = AutoTokenizer.from_pretrained(args.model)
    model = EsmModel.from_pretrained(args.model).eval()
    dim = model.config.hidden_size

    ctx = np.full((len(rows), dim), np.nan, dtype=np.float32)
    pep_v = np.full((len(rows), dim), np.nan, dtype=np.float32)
    t0 = time.time()
    for k, i in enumerate(rows):
        r = df.loc[i]
        pep = r["nes_peptide"]
        seq = r["protein_sequence"]
        if pep:
            pep_v[k] = residue_vectors(pep, tok, model).mean(0)
            if seq and r["dist_to_n_terminus"] and r["dist_to_c_terminus"]:
                s = int(float(r["dist_to_n_terminus"]))
                e = len(seq) - int(float(r["dist_to_c_terminus"]))
                win, ws, we = nes_window(seq, pep, s, e)
                ctx[k] = residue_vectors(win, tok, model)[ws:we].mean(0)
        if k % 50 == 0:
            print(f"  {k}/{len(rows)}  {time.time() - t0:.0f}s", flush=True)

    short = args.model.split("/")[-1]
    out = args.table.with_name(f"{args.table.stem}_esm_{short}.npz")
    np.savez_compressed(out, row=np.asarray(rows), ctx=ctx, pep=pep_v,
                        has_ctx=~np.isnan(ctx).any(1), has_pep=~np.isnan(pep_v).any(1))
    print(f"Wrote {out}  ({len(rows)} rows, dim {dim}, {time.time() - t0:.0f}s; "
          f"{(~np.isnan(ctx).any(1)).sum()} with context, {(~np.isnan(pep_v).any(1)).sum()} with peptide)")


if __name__ == "__main__":
    main()
