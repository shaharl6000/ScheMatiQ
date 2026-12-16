"""ESM-2 per residue, kept per residue: the whole sequence of vectors, not their mean.

embed_nes_esm.py stores `residue_vectors(...).mean(0)` - one vector for the NES. ESM is positional
inside, but the mean throws that away, and it is the same loss the hand-made features suffer: measured on
454 tested mutants, the aggregate features move as much for a mutation that abolished export as for one
with no effect. A point substitution shifts the mean of an 11-residue window by about a ninth of one
residue's change, in a direction that does not say which position moved.

So this keeps the matrix: for every row, the (length x dim) last-layer vectors of the NES residues, read
in the protein (the peptide is set in place of the stretch it matches, and a long protein is cut to a
window round it - the same construction embed_nes_esm.py uses for its ctx vector). Rows with no protein
sequence fall back to the peptide read alone, and a flag says which.

The lengths differ from row to row, so the matrices are stored ragged - one tall array plus offsets -
and whoever reads them chooses the alignment. That way the choice of alignment, which matters and is not
obvious, costs no second pass through ESM. read_residue_npz() returns (list of (L, dim) arrays, flags).

Usage:
    python backend/scripts/nes_dataset/embed_nes_esm_residues.py <table CSV> \
        --model facebook/esm2_t6_8M_UR50D --threads 4
Writes <table>_esmres_<model short name>.npz: vecs (total residues x dim), offsets (n+1), row, in_context.
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))


def read_residue_npz(path: Path) -> tuple[list[np.ndarray], np.ndarray, np.ndarray]:
    """(one (L, dim) array per row, the table indices, whether each was read in its protein)."""
    z = np.load(path)
    vecs, offsets = z["vecs"], z["offsets"]
    return ([vecs[offsets[k]:offsets[k + 1]] for k in range(len(offsets) - 1)],
            z["row"], z["in_context"])


def main():
    import torch
    from transformers import AutoTokenizer, EsmModel

    from embed_nes_esm import nes_window, residue_vectors

    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="any table with nes_peptide, protein_sequence, dist_to_*")
    ap.add_argument("--model", default="facebook/esm2_t6_8M_UR50D")
    ap.add_argument("--training-only", action="store_true")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--out", type=Path)
    args = ap.parse_args()
    torch.set_num_threads(args.threads)

    df = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    rows = df.index[df["use_for_training"] == "True"] if args.training_only else df.index
    tok = AutoTokenizer.from_pretrained(args.model)
    model = EsmModel.from_pretrained(args.model).eval()
    dim = model.config.hidden_size
    print(f"{len(rows)} rows, model {args.model}, dim {dim}")

    chunks: list[np.ndarray] = []
    in_context = np.zeros(len(rows), dtype=bool)
    t0 = time.time()
    for k, i in enumerate(rows):
        r = df.loc[i]
        pep, seq = r["nes_peptide"], r["protein_sequence"]
        if not pep:
            chunks.append(np.zeros((0, dim), dtype=np.float32))
            continue
        got = None
        if seq and r["dist_to_n_terminus"] != "" and r["dist_to_c_terminus"] != "":
            try:
                s = int(float(r["dist_to_n_terminus"]))
                e = len(seq) - int(float(r["dist_to_c_terminus"]))
                win, ws, we = nes_window(seq, pep, s, e)
                got = residue_vectors(win, tok, model)[ws:we]
                in_context[k] = True
            except (ValueError, IndexError):
                got = None
        if got is None or len(got) == 0:
            got = residue_vectors(pep, tok, model)
            in_context[k] = False
        chunks.append(np.asarray(got, dtype=np.float32))
        if k % 50 == 0:
            done = max(k, 1)
            print(f"  {k}/{len(rows)}  {time.time() - t0:.0f}s  "
                  f"(eta {(time.time() - t0) / done * (len(rows) - k):.0f}s)", flush=True)

    lengths = np.array([len(c) for c in chunks], dtype=np.int64)
    offsets = np.concatenate([[0], np.cumsum(lengths)])
    vecs = np.concatenate(chunks, axis=0) if len(chunks) else np.zeros((0, dim), dtype=np.float32)
    short = args.model.split("/")[-1]
    out = args.out or args.table.with_name(f"{args.table.stem}_esmres_{short}.npz")
    np.savez_compressed(out, vecs=vecs, offsets=offsets, row=np.asarray(rows), in_context=in_context)
    print(f"\nwrote {out}  ({len(rows)} rows, {vecs.shape[0]} residues x {dim}, "
          f"{in_context.sum()} read in their protein, {time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
