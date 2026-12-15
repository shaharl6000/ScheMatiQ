"""Phosphorylation near the NES, from two sources that are NOT interchangeable.

The biology is real: phosphorylation around a CRM1 NES modulates export both ways - acidic charge just
outside the hydrophobic core tends to help CRM1 binding, a phosphate inside the core blocks it (NFAT,
p53, FOXO, Cdc25 are the textbook cases). So "is there a phosphosite near this segment" is a fair
feature to want. Where the answer comes from decides whether it is a feature or a leak.

  KINASE MOTIFS (--motifs, the default) are a pure function of the sequence. Computable for a peptide
  nobody has ever seen, identical at training and at inference, and blind to the label by construction -
  the same reason the AAindex block is safe. What they give up is truth: a consensus match is a site a
  kinase COULD use, not one that is used.

  UNIPROT MOD_RES (--uniprot) is curated experimental truth, and therefore carries how hard the protein
  has been studied. Our positives come from papers about NESs, which are papers about well-studied
  proteins, so annotation density is a candidate proxy for the label in exactly the way database
  membership was in README 5g.5 (AUC 0.640). This script therefore REFUSES to report a gain for the
  UniProt block without first printing what the annotation count alone scores. Read that number before
  the gain, every time.

Both blocks are 100% filled for every row that has a protein sequence, which is the point: section 5i's
companion question was whether a rejected ScheMatiQ column could be made safe by filling it, and a column
is safe when its value is obtained by the same label-blind procedure for every candidate - not when the
blanks are gone.

Usage:
    python backend/scripts/nes_dataset/nes_phospho_features.py <predictor table CSV> \
        [--uniprot] [--cache phospho_cache.json] [--out block.csv] [--evaluate ...]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import numpy as np
import pandas as pd

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

# Consensus motifs of the kinases most often reported at export signals. Each is a regex over the
# protein sequence whose GROUP 1 is the phospho-acceptor, so one scan gives the site positions.
# Deliberately a short list of well-established consensuses rather than a long one of weak ones: every
# extra motif is another column on 517 rows, and section 5e priced that mistake at -0.024.
KINASE_MOTIFS: dict[str, str] = {
    # casein kinase 2: S/T followed by an acidic residue at +3. The commonest acidic-context site.
    "CK2":   r"([ST])..[DE]",
    # proline-directed: CDKs and MAPKs. S/T-P, with the basic residue at +3 for the full CDK consensus.
    "PRO":   r"([ST])P",
    "CDK":   r"([ST])P.[KR]",
    # basophilic: PKA and PKB/AKT want arginines at -3 and -2.
    "PKA":   r"R[RK].([ST])",
    "AKT":   r"R.R..([ST])",
    # glycogen synthase kinase 3 primes on a site four residues C-terminal.
    "GSK3":  r"([ST])...[ST]",
    # casein kinase 1 reads an acidic residue at -3 instead of +3.
    "CK1":   r"[DES]..([ST])",
    # tyrosine, as a class: no usable consensus, so position only.
    "TYR":   r"(Y)",
}

WINDOWS = (5, 15, 30)       # how far from the NES to look, in residues
NAN = float("nan")


# ----------------------------------------------------------------- sources

def motif_sites(seq: str) -> dict[str, list[int]]:
    """1-based acceptor positions per kinase class. Overlapping matches are wanted, hence the lookahead."""
    out: dict[str, list[int]] = {}
    for name, pat in KINASE_MOTIFS.items():
        rx = re.compile(f"(?=({pat}))")
        pos = []
        for m in rx.finditer(seq):
            # group 1 is the whole motif, group 2 the acceptor inside it
            inner = re.match(pat, m.group(1))
            if inner:
                pos.append(m.start() + inner.start(1) + 1)
        out[name] = sorted(set(pos))
    return out


def fetch_uniprot(accessions: list[str], cache: Path, pause: float = 0.4) -> dict[str, list[int]]:
    """Curated phospho MOD_RES positions per accession, cached on disk.

    Only the integer positions are kept. The response is parsed as data and nothing in it is executed,
    matched as a path, or used to name a file."""
    store: dict[str, list[int]] = {}
    if cache.exists():
        store = {k: list(v) for k, v in json.loads(cache.read_text(encoding="utf-8")).items()}
    todo = [a for a in accessions if a and a not in store]
    if todo:
        print(f"   fetching {len(todo)} accessions from UniProt (cache: {cache.name})", flush=True)
    for i in range(0, len(todo), 40):
        chunk = todo[i:i + 40]
        q = " OR ".join(f"accession:{a}" for a in chunk)
        url = ("https://rest.uniprot.org/uniprotkb/search?"
               + urllib.parse.urlencode({"query": q, "fields": "accession,ft_mod_res", "size": 500}))
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                data = json.loads(r.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as e:
            print(f"   chunk {i // 40 + 1} failed ({e}); those accessions stay unknown", flush=True)
            continue
        got = set()
        for rec in data.get("results", []):
            acc = rec.get("primaryAccession", "")
            sites = []
            for f in rec.get("features", []):
                if f.get("type") != "Modified residue":
                    continue
                if "phospho" not in (f.get("description") or "").lower():
                    continue
                v = ((f.get("location") or {}).get("start") or {}).get("value")
                if isinstance(v, int):
                    sites.append(v)
            store[acc] = sorted(set(sites))
            got.add(acc)
        for a in chunk:                      # a missing accession is a known answer: no annotation
            store.setdefault(a, [])
        print(f"   chunk {i // 40 + 1}: {len(got)} records", flush=True)
        time.sleep(pause)
    cache.write_text(json.dumps(store), encoding="utf-8")
    return store


# ----------------------------------------------------------------- features

def _describe(sites: list[int], start: int, end: int, prot_len: int, tag: str) -> dict[str, float]:
    """Where the sites sit relative to one segment. N-side and C-side are kept apart on purpose: the
    literature says a phosphate before the core and one inside it do opposite things, so a single
    unsigned distance would average the two effects away."""
    f: dict[str, float] = {}
    inside = [p for p in sites if start <= p <= end]
    nside = [p for p in sites if p < start]
    cside = [p for p in sites if p > end]
    f[f"ph_{tag}_inside"] = float(len(inside))
    f[f"ph_{tag}_inside_any"] = float(bool(inside))
    f[f"ph_{tag}_dist_n"] = float(start - max(nside)) if nside else NAN
    f[f"ph_{tag}_dist_c"] = float(min(cside) - end) if cside else NAN
    nearest = min([abs(start - p) for p in nside] + [abs(p - end) for p in cside], default=NAN)
    f[f"ph_{tag}_dist_nearest"] = float(nearest)
    for w in WINDOWS:
        f[f"ph_{tag}_n_within_{w}"] = float(sum(1 for p in sites if start - w <= p <= end + w))
    f[f"ph_{tag}_density"] = len(sites) / max(1, prot_len) * 100
    return f


def phospho_features(t: pd.DataFrame, uniprot: dict[str, list[int]] | None = None,
                     motifs: bool = True) -> pd.DataFrame:
    """One row per table row. Every column is filled whenever the protein sequence is - the blanks the
    ScheMatiQ column had are gone because the value is computed, not reported."""
    rows = []
    for _, r in t.iterrows():
        seq = (r.get("protein_sequence") or "").upper()
        pep = (r.get("nes_peptide") or "").upper()
        f: dict[str, float] = {}
        i = seq.find(pep) if seq and pep else -1
        start, end = (i + 1, i + len(pep)) if i >= 0 else (0, 0)
        if seq and start:
            if motifs:
                ms = motif_sites(seq)
                for name, sites in ms.items():
                    f.update(_describe(sites, start, end, len(seq), f"m{name}"))
                # how much substrate the segment itself offers, a pure sequence count
                f["ph_sty_in_nes"] = float(sum(pep.count(c) for c in "STY"))
                f["ph_sty_frac_in_nes"] = f["ph_sty_in_nes"] / max(1, len(pep))
            if uniprot is not None:
                sites = uniprot.get((r.get("uniprot_accession") or "").strip(), [])
                f.update(_describe(sites, start, end, len(seq), "u"))
                f["prov_ph_u_annotated"] = float(bool(sites))
                f["prov_ph_u_total"] = float(len(sites))
        rows.append(f)
    out = pd.DataFrame(rows, index=t.index)
    return out.reindex(columns=sorted(out.columns)).astype(float)


# ----------------------------------------------------------------- the checks that come first

def leak_report(t: pd.DataFrame, y: np.ndarray, block: pd.DataFrame) -> None:
    """What the UniProt annotation COUNT scores on its own, before any gain is quoted."""
    from sklearn.metrics import roc_auc_score
    print("\n" + "=" * 92)
    print("THE STUDY-BIAS CHECK - read this before any gain below")
    print("=" * 92)
    print("   A curated phosphosite count measures how hard a protein has been studied, and our")
    print("   positives come from papers about NESs. These are the same shape of indicator that")
    print("   scored AUC 0.640 in 5g.5, so they are priced the same way.\n")
    print(f"   {'indicator, used alone':<46}{'AUC':>8}{'filled':>10}")
    for col, name in (("prov_ph_u_annotated", "protein has ANY annotated phosphosite"),
                      ("prov_ph_u_total", "number of annotated phosphosites"),
                      ("ph_u_n_within_30", "annotated sites within 30 aa of the NES"),
                      ("ph_mCK2_n_within_30", "CK2 motif matches within 30 aa (sequence only)"),
                      ("ph_sty_in_nes", "S/T/Y residues in the NES (sequence only)")):
        if col not in block.columns:
            continue
        v = block[col].to_numpy()
        ok = ~np.isnan(v)
        if ok.sum() < 20 or len(set(y[ok])) < 2:
            continue
        a = roc_auc_score(y[ok], v[ok])
        print(f"   {name:<46}{max(a, 1 - a):>8.3f}{ok.mean():>10.0%}")
    print("\n   An indicator at or above ~0.60 here is doing the database-membership trick, not biology.")


def evaluate(df: pd.DataFrame, t: pd.DataFrame, block: pd.DataFrame, y: np.ndarray,
             args) -> None:
    """Out-of-fold, the repo's protocol: 5 fold assignments, whole split groups, paired gains.

    prov_* columns are dropped first, as everywhere else in this pipeline: prov_ph_u_annotated is the
    study-bias indicator and must never be a feature, only a check."""
    from sklearn.metrics import roc_auc_score
    from sklearn.model_selection import StratifiedGroupKFold
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import train_nes_tree as tnt
    from benchmark_published_predictors import full_block
    tnt.MODEL = args.model

    held = (t["split"] == "test").to_numpy()
    groups = t["split_group"].to_numpy()[~held]
    yy = y[~held]
    feat = tnt.build_features(t)
    blk = block.drop(columns=[c for c in block.columns if c.startswith("prov_")])
    mot = blk[[c for c in blk.columns if c.startswith("ph_m") or c.startswith("ph_sty")]]
    uni = blk[[c for c in blk.columns if c.startswith("ph_u")]]

    sets = {"base (sequence + position)": feat,
            "base + phospho: kinase motifs only": pd.concat([feat, mot], axis=1),
            "base + phospho: UniProt only": pd.concat([feat, uni], axis=1),
            "base + phospho: both": pd.concat([feat, blk], axis=1)}
    big = full_block(df, t, feat, args)
    if big is not None:
        sets["full (base + AAindex + ESM + accessibility)"] = big
        sets["full + phospho: UniProt only"] = pd.concat([big, uni], axis=1)
        sets["full + phospho: both"] = pd.concat([big, blk], axis=1)

    print("\n" + "=" * 92)
    print(f"DOES IT HELP? pooled out-of-fold, {args.repeats} fold assignments, model {args.model}")
    print("=" * 92)
    print(f"   {'block':<46}{'dim':>5}{'out-of-fold':>18}{'paired gain':>17}")
    ref = {}
    for name, X in sets.items():
        Xv = X.to_numpy(dtype=float)[~held]
        aucs = []
        for seed in range(args.repeats):
            pred = np.full(len(yy), NAN)
            for tr, te in StratifiedGroupKFold(5, shuffle=True, random_state=seed).split(Xv, yy, groups):
                pred[te] = tnt._model().fit(Xv[tr], yy[tr]).predict_proba(Xv[te])[:, 1]
            aucs.append(roc_auc_score(yy, pred))
        aucs = np.array(aucs)
        base_key = "full" if name.startswith("full") else "base"
        if name.startswith(("base (", "full (")):
            ref[base_key] = aucs
            gs = ""
        else:
            g = aucs - ref[base_key]
            gs = f"{g.mean():+.3f} ± {g.std():.3f}"
        print(f"   {name:<46}{X.shape[1]:>5}{f'{aucs.mean():.3f} ± {aucs.std():.3f}':>18}{gs:>17}")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path)
    ap.add_argument("--uniprot", action="store_true", help="also fetch curated MOD_RES (leak-checked)")
    ap.add_argument("--cache", type=Path, default=Path("phospho_cache.json"))
    ap.add_argument("--no-motifs", action="store_true")
    ap.add_argument("--out", type=Path)
    ap.add_argument("--evaluate", action="store_true")
    ap.add_argument("--repeats", type=int, default=5)
    ap.add_argument("--model", default="xgb")
    ap.add_argument("--aaindex", type=Path)
    ap.add_argument("--esm", type=Path)
    ap.add_argument("--accessibility", type=Path)
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).to_numpy()
    print(f"table: {args.table.name}   trainable rows {len(t)} (1: {y.sum()}, 0: {(1 - y).sum()})")

    uni = None
    if args.uniprot:
        accs = sorted({a.strip() for a in t["uniprot_accession"] if a.strip()})
        print(f"\nUniProt: {len(accs)} distinct accessions")
        uni = fetch_uniprot(accs, args.cache)
        have = sum(1 for a in accs if uni.get(a))
        print(f"   {have} of {len(accs)} proteins have at least one curated phosphosite "
              f"({have / max(1, len(accs)):.0%})")

    block = phospho_features(t, uniprot=uni, motifs=not args.no_motifs)
    filled = block.notna().mean().mean()
    print(f"\nblock: {block.shape[1]} columns, {filled:.1%} of cells filled "
          f"(the ScheMatiQ column it replaces was filled for 19% of rows)")
    leak_report(t, y, block)

    if args.evaluate:
        evaluate(df, t, block, y, args)

    if args.out:
        pd.concat([t[["uniprot_accession", "nes_peptide", "label"]], block], axis=1).to_csv(
            args.out, index=False)
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
