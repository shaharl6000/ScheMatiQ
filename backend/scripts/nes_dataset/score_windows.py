"""Score the windows of evaluate_protein_level.py with the tree model of train_nes_tree.py.

This is the step the protein-level evaluation leaves to you: it emits every window of every Kirli protein
and asks for a score per window. The model here is the one trained in train_nes_tree.py, fit on every
labelled row of the predictor table (all folds), which is sound for this set because build_kirli_eval_set.py
already dropped every Kirli protein that shares an accession or an MMseqs cluster with a training protein.

Only features that can be computed for an ARBITRARY peptide in an arbitrary protein are used - the
sequence + position block, optionally with AAindex, and with --accessibility the AlphaFold block as well.
ESM-2 is left out on purpose: embedding ~1.8 million windows is a job of its own, not a step at the end of
this one.

--accessibility needs the predictor table's own accessibility CSV (so the model is fit with the block) and
reads every eval protein's AlphaFold model from the cache. The windows of one protein are contiguous in
the file, so each model is parsed, its SASA, helix and contact arrays computed, once - the per-window work
after that is slicing. A protein with no model, or whose model does not match the eval sequence, gets NaN
for the whole block, which is the same state a training row with no model has.

Usage:
    python backend/scripts/nes_dataset/score_windows.py <predictor table CSV> <windows CSV> \
        <eval set CSV> --out scores.csv [--aaindex] [--model xgb|hgb]

Then: evaluate_protein_level.py <eval set CSV> --scores scores.csv --out per_protein.csv
"""
from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd

_HERE = Path(__file__).resolve().parent


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _HERE / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


tnt = _load("train_nes_tree")


def peptide_matrix(peptides: list[str], columns: list[str]) -> np.ndarray:
    """peptide_features of each peptide, as a matrix with the training table's columns."""
    rows = [tnt.peptide_features(p) for p in peptides]
    out = np.full((len(rows), len(columns)), tnt.NAN, dtype=np.float32)
    for k, f in enumerate(rows):
        for j, c in enumerate(columns):
            v = f.get(c)
            if v is not None:
                out[k, j] = v
    return out


def _embed_all(eai, code, k: int, width: int, peptides: list[str]) -> np.ndarray:
    """eai.embed of each peptide; a peptide it cannot embed becomes a row of NaN, as in the table."""
    out = np.full((len(peptides), width), tnt.NAN, dtype=np.float32)
    for i, p in enumerate(peptides):
        v = eai.embed(p, code, k)
        if v is not None:
            out[i] = v
    return out


class _Structures:
    """The AlphaFold block for arbitrary windows, one protein at a time.

    The windows of a protein are contiguous in the file, so only the current protein is held: its model
    is parsed and its SASA, helix and contact arrays computed once, and every window after that is a
    slice. A protein whose model does not line up with the eval sequence is refused rather than offset by
    guesswork - a wrong offset would give every window of it another segment's structure."""

    def __init__(self, models_dir, online, cols):
        self.na = _load("nes_accessibility")
        self.models_dir = models_dir
        self.online = online
        self.cols = list(cols)
        self.current = None          # (accession, [(offset, model, res, helix, contacts)])
        self.no_model = set()
        self.measured = 0
        self.unmeasured = 0

    def _load_protein(self, acc, seq):
        frags = None
        try:
            frags = self.na.fetch_model(acc, self.models_dir, self.online)
        except Exception:
            frags = None
        parsed = []
        for frag in (frags or []):
            model = self.na.parse_pdb(frag["pdb"])
            ms = model.get("sequence", "")
            if not len(ms):
                continue
            # where this fragment sits in the eval sequence; refuse rather than guess
            off = 0 if ms == seq else seq.find(ms)
            if off < 0:
                probe = ms[len(ms) // 2:len(ms) // 2 + 30]
                off = seq.find(probe) - (len(ms) // 2) if len(probe) >= 15 else -1
                if off < 0:
                    continue
            sasa = self.na.atom_sasa(model)
            parsed.append((off, model, self.na.residue_tables(model, sasa),
                           self.na.helix_flags(model), self.na.contact_numbers(model)))
        if not parsed:
            self.no_model.add(acc)
        self.current = (acc, parsed)

    def block(self, accs, starts, lengths, seqs):
        out = np.full((len(accs), len(self.cols)), np.nan, dtype=np.float32)
        for i, (a, st, ln) in enumerate(zip(accs, starts, lengths)):
            if self.current is None or self.current[0] != a:
                self._load_protein(a, seqs.get(a, ""))
            for off, model, res, helix, contacts in self.current[1]:
                s0 = int(st) - off
                if s0 < 0 or s0 + int(ln) > len(model["sequence"]):
                    continue
                f = self.na.segment_features(model, res, helix, contacts, s0, int(ln))
                out[i] = [np.nan if f.get(c) is None else f.get(c, np.nan) for c in self.cols]
                self.measured += 1
                break
            else:
                self.unmeasured += 1
        return out


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV")
    ap.add_argument("windows", type=Path, help="windows CSV from evaluate_protein_level.py --emit-windows")
    ap.add_argument("eval_set", type=Path, help="eval set CSV, for the protein sequences")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--aaindex", action="store_true", help="also use the AAindex embedding of the peptide")
    ap.add_argument("--model", choices=tnt.MODELS, default="xgb")
    ap.add_argument("--chunk", type=int, default=200_000)
    ap.add_argument("--accessibility", type=Path,
                    help="the predictor table's accessibility CSV; the eval windows are then measured "
                         "from their own AlphaFold models, so both sides carry the same block")
    ap.add_argument("--models-dir", type=Path, default=Path.home() / ".cache" / "alphafold")
    ap.add_argument("--offline", action="store_true",
                    help="use only AlphaFold models already in the cache")
    args = ap.parse_args()
    tnt.MODEL = args.model

    # ---- the model, fit on every labelled row
    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).values
    feat = tnt.build_features(t)
    pep_cols = [c for c in feat.columns]
    acc_block = None
    if args.accessibility:
        at = pd.read_csv(args.accessibility, dtype=str).fillna("")
        at.columns = [c.lstrip("\ufeff") for c in at.columns]
        if len(at) != len(df):
            raise SystemExit("the accessibility table has a different number of rows than the table")
        for key in ("uniprot_accession", "nes_peptide", "nes_start"):
            if key in at.columns and key in df.columns and not (at[key] == df[key]).all():
                raise SystemExit(f"the accessibility table is not aligned on {key}")
        acc_cols = [c for c in tnt.ACCESSIBILITY_COLS if c in at.columns]
        acc_block = at.loc[t.index, acc_cols].apply(pd.to_numeric, errors="coerce").values.astype(
            np.float32)
        print(f"accessibility block: {len(acc_cols)} columns, "
              f"{int(np.isfinite(acc_block).any(axis=1).sum())} of {len(t)} training rows measured")
    aai = None
    if args.aaindex:
        eai = _load("embed_nes_aaindex")
        _ids, matrix = eai.read_aaindex(eai.DEFAULT_AAINDEX)
        code, _var = eai.residue_components(matrix, 8)
        width = len(eai.column_names(8))
        aai = (eai, code, width)
        X = np.hstack([feat.values.astype(np.float32), _embed_all(eai, code, 8, width,
                                                                 t["nes_peptide"].tolist())])
    else:
        X = feat.values.astype(np.float32)
    if acc_block is not None:
        X = np.hstack([X, acc_block])
    model = tnt._model().fit(X, y)
    print(f"model fit on {len(t)} labelled rows (1: {y.sum()}, 0: {(1 - y).sum()}), "
          f"{X.shape[1]} features, {args.model}")

    # ---- protein sequences, so a window's position features match the training ones
    ev = pd.read_csv(args.eval_set, dtype=str).fillna("")
    seqs = dict(zip(ev["accession"], ev["sequence"].str.upper()))

    structures = _Structures(args.models_dir, not args.offline,
                             [c for c in tnt.ACCESSIBILITY_COLS]) if args.accessibility else None

    first = True
    done = 0
    for chunk in pd.read_csv(args.windows, dtype={"accession": str, "peptide": str},
                             chunksize=args.chunk):
        peps = chunk["peptide"].fillna("").str.upper().tolist()
        start = chunk["start"].to_numpy(dtype=np.int64)
        length = chunk["length"].to_numpy(dtype=np.int64)
        P = peptide_matrix(peps, pep_cols)

        # the position block, per protein, written into the same columns build_features uses
        acc = chunk["accession"].tolist()
        plen = np.array([len(seqs.get(a, "")) for a in acc], dtype=np.float64)
        prot = {a: tnt.protein_features(seqs.get(a, ""), 0, 0, "") for a in set(acc)}
        col = {c: j for j, c in enumerate(pep_cols)}
        with np.errstate(invalid="ignore", divide="ignore"):
            if "dist_to_n_terminus" in col:
                P[:, col["dist_to_n_terminus"]] = start
            if "dist_to_c_terminus" in col:
                P[:, col["dist_to_c_terminus"]] = plen - (start + length)
            if "protein_length" in col:
                P[:, col["protein_length"]] = np.where(plen > 0, plen, tnt.NAN)
            if "dist_n_rel" in col:
                P[:, col["dist_n_rel"]] = np.where(plen > 0, start / np.where(plen > 0, plen, 1), tnt.NAN)
            for name in ("prot_hyd_frac", "prot_kd_mean"):
                if name in col:
                    P[:, col[name]] = [prot[a].get(name, tnt.NAN) for a in acc]
            if "nes_kd_mean_minus_prot" in col and "kd_mean" in col:
                pk = P[:, col["kd_mean"]].astype(np.float64)
                base = np.array([prot[a].get("prot_kd_mean", tnt.NAN) for a in acc])
                P[:, col["nes_kd_mean_minus_prot"]] = pk - base

        if aai is not None:
            eai, code, width = aai
            M = np.hstack([P, _embed_all(eai, code, 8, width, peps)])
        else:
            M = P
        if structures is not None:
            M = np.hstack([M, structures.block(acc, start, length, seqs)])
        s = model.predict_proba(M)[:, 1]
        out = pd.DataFrame({"accession": chunk["accession"].values, "start": start,
                            "length": length, "score": s})
        out.to_csv(args.out, index=False, mode="w" if first else "a", header=first)
        first = False
        done += len(chunk)
        print(f"  scored {done}", flush=True)

    print(f"wrote {args.out}  ({done} windows)")
    if structures is not None:
        print(f"  AlphaFold: {structures.measured} windows measured, {structures.unmeasured} not; "
              f"{len(structures.no_model)} proteins without a usable model")


if __name__ == "__main__":
    main()
