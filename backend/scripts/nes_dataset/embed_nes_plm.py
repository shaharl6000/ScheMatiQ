"""Embed each NES with a protein language model that is NOT ESM, in the two readings embed_nes_esm.py uses.

Why. Every language-model number in this README comes from one family: ESM-2, at three sizes, and section
4b found the smallest one the best (8M 0.758 > 35M 0.752 > 150M 0.740 at the Phi positions). "A bigger ESM
is not better here" is a statement about ESM, not about language models, and the family shares a training
set (UniRef50), an objective (masked residue) and an architecture (a plain transformer on residues). This
script runs the alternatives - a T5 encoder trained on UniRef50/BFD (ProtT5), one trained on structure as
well as sequence (ProstT5), one trained with a different objective and tokenizer (Ankh), and a BERT
(ProtBert) - through the identical construction, so a difference is the model and not the protocol.

Identical construction means: the ScheMatiQ peptide is set in place of the stretch it matches, a protein
longer than --max-residues is cut to a window centred on the NES (embed_nes_esm.nes_window, the same
function), the model reads that window, and the per-residue vectors of the NES residues are averaged (ctx)
. The peptide read alone is stored too (pep), for rows with no sequence and for comparison.

Residues are located in the output generically, not by a per-model offset: every token is mapped back to
its string and only the single-letter residue tokens are kept, then their count is checked against the
sequence. A model whose tokenizer does something unexpected fails loudly here instead of returning
vectors silently shifted by one, which is the failure this file is most likely to have.

Writes two files, from one forward pass each:
  <table>_plm_<name>.npz      row, ctx, pep, has_ctx, has_pep - the same layout embed_nes_esm.py writes,
                              so train_nes_tree.py --esm and compare_plm_embeddings.py read it unchanged.
  <table>_plmres_<name>.npz   vecs, offsets, row, in_context - the ragged per-residue layout
                              embed_nes_esm_residues.py writes, read by read_residue_npz().

Usage:
    python backend/scripts/nes_dataset/embed_nes_plm.py <predictor table CSV> --plm prot_t5 \
        [--training-only] [--threads 8] [--max-residues 1000] [--quantize] [--limit N]
    python backend/scripts/nes_dataset/embed_nes_plm.py --list
"""
from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

# The residue alphabet, plus the ambiguity codes a protein LM tokenizer may carry. A token is a residue
# iff its string, with a sentencepiece word mark stripped, is one of these letters.
AA = set("ACDEFGHIKLMNPQRSTVWYXBZOU")

# kind: which transformers class loads it. spaced: whether residues must be separated by spaces (every
# non-ESM model here was trained that way). prefix: a leading token the model expects. rare_to_x: whether
# U/Z/O/B have to be mapped to X before tokenizing, which ProtT5 and ProstT5 require and which has to be
# done here, not by the tokenizer, so one token still stands for one residue.
PLMS: dict[str, dict] = {
    "prot_t5":    dict(hf="Rostlab/prot_t5_xl_half_uniref50-enc", kind="t5", spaced=True,
                       prefix="", rare_to_x=True,
                       note="ProtT5-XL encoder, UniRef50, 1.2B params, dim 1024"),
    "prost_t5":   dict(hf="Rostlab/ProstT5", kind="t5", spaced=True,
                       prefix="<AA2fold> ", rare_to_x=True,
                       note="ProstT5, ProtT5 further trained on 3Di structure strings, dim 1024"),
    "ankh_base":  dict(hf="ElnaggarLab/ankh-base", kind="t5", spaced=True,
                       prefix="", rare_to_x=False,
                       note="Ankh base encoder, different objective and tokenizer, dim 768"),
    "ankh_large": dict(hf="ElnaggarLab/ankh-large", kind="t5", spaced=True,
                       prefix="", rare_to_x=False,
                       note="Ankh large encoder, dim 1536"),
    "prot_bert":  dict(hf="Rostlab/prot_bert", kind="bert", spaced=True,
                       prefix="", rare_to_x=False,
                       note="ProtBert, BERT on BFD/UniRef, 420M params, dim 1024"),
    # ESM-2 is here so the incumbent can be re-run through this exact code path - at a reduced
    # --max-residues, say - and compared without the protocol being a difference.
    "esm2_8m":    dict(hf="facebook/esm2_t6_8M_UR50D", kind="esm", spaced=False,
                       prefix="", rare_to_x=False, note="ESM-2 8M, the incumbent"),
    "esm2_35m":   dict(hf="facebook/esm2_t12_35M_UR50D", kind="esm", spaced=False,
                       prefix="", rare_to_x=False, note="ESM-2 35M"),
}


def load_plm(key: str, threads: int = 8, quantize: bool = False, path: str | None = None,
             dtype: str = "float32"):
    """(tokenizer, model, spec, dim). CPU, eval mode, float32.

    `path` loads the weights from a local directory instead of the hub, which is how a model gets here
    when the hub's transfer protocol stalls on a slow link - the weights are the same files.

    `dtype` is float32 unless the machine cannot hold it: ProtT5-XL is 2.3 GB of float16 on disk and
    4.6 GB once widened, which a laptop with other work open may not have. bfloat16 halves that. It is
    not free - the checkpoint is float16, so bfloat16 keeps its range and drops three bits of its
    mantissa - so a run that uses it says so in the file name and wherever its numbers are reported."""
    import torch
    from transformers import AutoTokenizer, BertModel, EsmModel, T5EncoderModel

    spec = dict(PLMS[key])
    torch.set_num_threads(threads)
    src = path or spec["hf"]
    try:
        tok = AutoTokenizer.from_pretrained(src, do_lower_case=False)
    except Exception:
        # ProtT5 ships a sentencepiece model the fast-tokenizer converter rejects ("trained with a
        # different algorithm"); the slow tokenizer reads it, and it is what the authors' own example
        # uses. Ankh ships a tokenizer.json and takes the fast path above.
        tok = AutoTokenizer.from_pretrained(src, do_lower_case=False, use_fast=False)
    cls = {"t5": T5EncoderModel, "bert": BertModel, "esm": EsmModel}[spec["kind"]]
    model = cls.from_pretrained(src, dtype=getattr(torch, dtype)).eval()
    if quantize:
        # Dynamic int8 on the linear layers: the only way a 1.2B encoder reads a few hundred proteins on
        # a laptop CPU in an hour rather than a day. It perturbs the vectors, so a run that uses it says
        # so in the output file name and in the README line it produces.
        model = torch.ao.quantization.quantize_dynamic(model, {torch.nn.Linear}, dtype=torch.qint8)
    dim = getattr(model.config, "hidden_size", None) or model.config.d_model
    return tok, model, spec, dim


def residue_vectors(seq: str, tok, model, spec: dict) -> np.ndarray:
    """(len(seq), dim) last-layer vectors, one per residue, special and prefix tokens dropped.

    The residue positions are found by mapping tokens back to strings rather than by assuming where the
    special tokens sit, and the count is asserted against the sequence."""
    import torch

    s = re.sub(r"[UZOB]", "X", seq) if spec["rare_to_x"] else seq
    text = spec["prefix"] + (" ".join(s) if spec["spaced"] else s)
    enc = tok(text, return_tensors="pt", add_special_tokens=True)
    ids = enc["input_ids"][0].tolist()
    keep = [i for i, t in enumerate(tok.convert_ids_to_tokens(ids)) if t.lstrip("\u2581_") in AA]
    if len(keep) != len(seq):
        raise AssertionError(f"{spec['hf']}: {len(keep)} residue tokens for {len(seq)} residues")
    with torch.no_grad():
        out = model(**enc).last_hidden_state[0]
    return out[keep].float().numpy()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, nargs="?", help="predictor table CSV")
    ap.add_argument("--plm", choices=sorted(PLMS), help="which model to run")
    ap.add_argument("--list", action="store_true", help="print the models this script knows and exit")
    ap.add_argument("--training-only", action="store_true", help="only rows with use_for_training = True")
    ap.add_argument("--threads", type=int, default=8)
    ap.add_argument("--max-residues", type=int, default=1000,
                    help="a longer protein is cut to this window round the NES (ESM-2's own limit, 1000, "
                         "is the default so the readings are comparable)")
    ap.add_argument("--quantize", action="store_true", help="dynamic int8 on the linear layers (faster, "
                                                            "and the vectors are not identical)")
    ap.add_argument("--limit", type=int, help="stop after N rows, to time a run before committing to it")
    ap.add_argument("--model-path", help="a local directory holding the weights, instead of the hub")
    ap.add_argument("--dtype", default="float32", choices=["float32", "bfloat16", "float16"],
                    help="bfloat16 halves the memory a big encoder needs, at three bits of mantissa")
    ap.add_argument("--out-prefix", type=Path, help="write <prefix>_plm_<name>.npz instead of beside the table")
    args = ap.parse_args()

    if args.list:
        for k, v in sorted(PLMS.items()):
            print(f"  {k:12s} {v['hf']:45s} {v['note']}")
        return
    if not args.table or not args.plm:
        ap.error("a table and --plm are required (or --list)")

    import embed_nes_esm as ee
    ee.MAX_RESIDUES = args.max_residues

    df = pd.read_csv(args.table, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    rows = df.index[df["use_for_training"] == "True"] if args.training_only else df.index
    if args.limit:
        rows = rows[:args.limit]
    tok, model, spec, dim = load_plm(args.plm, args.threads, args.quantize, args.model_path, args.dtype)
    print(f"{len(rows)} rows, {spec['hf']}, dim {dim}, window {args.max_residues}, {args.dtype}"
          f"{', int8' if args.quantize else ''}", flush=True)

    ctx = np.full((len(rows), dim), np.nan, dtype=np.float32)
    pep_v = np.full((len(rows), dim), np.nan, dtype=np.float32)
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
                win, ws, we = ee.nes_window(seq, pep, s, e)
                got = residue_vectors(win, tok, model, spec)[ws:we]
                in_context[k] = len(got) > 0
            except (ValueError, IndexError):
                got = None
        if got is not None and len(got):
            ctx[k] = got.mean(0)
        alone = residue_vectors(pep, tok, model, spec)
        pep_v[k] = alone.mean(0)
        # The per-residue file keeps the reading in the protein where there is one, the peptide alone
        # otherwise - the same rule embed_nes_esm_residues.py follows, and in_context says which.
        chunks.append(np.asarray(got if (got is not None and len(got)) else alone, dtype=np.float32))
        if k % 25 == 0:
            done = max(k, 1)
            print(f"  {k}/{len(rows)}  {time.time() - t0:.0f}s  "
                  f"(eta {(time.time() - t0) / done * (len(rows) - k):.0f}s)", flush=True)

    tag = (args.plm + ("_int8" if args.quantize else "")
           + ("" if args.dtype == "float32" else f"_{args.dtype}")
           + ("" if args.max_residues == 1000 else f"_w{args.max_residues}"))
    stem = args.out_prefix or args.table.with_name(args.table.stem)
    mean_out = Path(f"{stem}_plm_{tag}.npz")
    np.savez_compressed(mean_out, row=np.asarray(rows), ctx=ctx, pep=pep_v,
                        has_ctx=~np.isnan(ctx).any(1), has_pep=~np.isnan(pep_v).any(1))
    lengths = np.array([len(c) for c in chunks], dtype=np.int64)
    vecs = np.concatenate(chunks, axis=0) if chunks else np.zeros((0, dim), dtype=np.float32)
    res_out = Path(f"{stem}_plmres_{tag}.npz")
    np.savez_compressed(res_out, vecs=vecs, offsets=np.concatenate([[0], np.cumsum(lengths)]),
                        row=np.asarray(rows), in_context=in_context)
    print(f"\nwrote {mean_out}\n      {res_out}\n"
          f"({len(rows)} rows, dim {dim}, {int(in_context.sum())} read in their protein, "
          f"{vecs.shape[0]} residues, {time.time() - t0:.0f}s)")


if __name__ == "__main__":
    main()
