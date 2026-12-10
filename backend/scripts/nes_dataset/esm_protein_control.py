"""Control for the ESM context result: embeddings that know the protein but NOT where the NES is.
- whole: mean over the whole protein window
- decoy: mean over a random stretch of the same length elsewhere in the same protein
If these score as well as 'NES in its protein', the gain comes from the protein, not from the NES.

    python backend/scripts/nes_dataset/esm_protein_control.py <predictor table CSV> [HuggingFace model]
"""
import sys
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import torch
from transformers import AutoTokenizer, EsmModel

sys.stdout.reconfigure(encoding="utf-8")
table = sys.argv[1]
model_name = sys.argv[2] if len(sys.argv) > 2 else "facebook/esm2_t6_8M_UR50D"
# nes_window and residue_vectors are read from the embedding script beside this one.
spec = importlib.util.spec_from_file_location("e", Path(__file__).with_name("embed_nes_esm.py"))
e = importlib.util.module_from_spec(spec)
spec.loader.exec_module(e)
torch.set_num_threads(4)
df = pd.read_csv(table, dtype=str).fillna("")
rows = df.index[df["use_for_training"] == "True"]
tok = AutoTokenizer.from_pretrained(model_name)
model = EsmModel.from_pretrained(model_name).eval()
dim = model.config.hidden_size
rng = np.random.default_rng(0)
whole = np.full((len(rows), dim), np.nan, np.float32)
decoy = np.full((len(rows), dim), np.nan, np.float32)
for k, i in enumerate(rows):
    r = df.loc[i]
    pep, seq = r["nes_peptide"], r["protein_sequence"]
    if not (pep and seq and r["dist_to_n_terminus"] and r["dist_to_c_terminus"]):
        continue
    s = int(float(r["dist_to_n_terminus"]))
    en = len(seq) - int(float(r["dist_to_c_terminus"]))
    win, ws, we = e.nes_window(seq, pep, s, en)
    v = e.residue_vectors(win, tok, model)
    whole[k] = v.mean(0)
    L = we - ws
    spots = [p for p in range(0, len(win) - L + 1) if p + L <= ws or p >= we]
    if spots:
        p = rng.choice(spots)
        decoy[k] = v[p:p + L].mean(0)
out = table.replace(".csv", "_esmcontrol_" + model_name.split("/")[-1] + ".npz")
np.savez_compressed(out, row=np.asarray(rows), whole=whole, decoy=decoy)
print("wrote", out, "whole:", (~np.isnan(whole).any(1)).sum(), "decoy:", (~np.isnan(decoy).any(1)).sum())
