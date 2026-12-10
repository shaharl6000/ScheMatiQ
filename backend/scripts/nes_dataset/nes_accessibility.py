"""Structural accessibility of every NES-like segment in the table, from its AlphaFold model.

Why this exists. The decoy set in build_nes_decoys.py rests on one argument: a mutation inside the
annotated NES abolished export of the full-length protein, so no other window in that protein can carry
a functional NES. The argument has a known hole, named in that script's docstring - a segment that
works as an isolated peptide but is buried in the folded protein is invisible to that experiment. This
script measures burial, so the hole can be sized instead of assumed.

What is measured, per segment, from the AlphaFold model of the protein:

  pLDDT. The model's own confidence, which is the best available disorder predictor: below 50 the
  coordinates are not a structure at all, they are a statement that the region has none. Reported as
  the mean over the segment and the fraction of its residues under 50 and under 70.

  RSA. Solvent-accessible surface area of each residue (Shrake-Rupley, implemented here so the script
  needs no DSSP binary and no Biopython), over the theoretical maximum for that residue type from Tien
  et al. 2013. 0 is fully buried, 1 fully exposed.

  The same, over the Phi residues alone. This is the number the hypothesis is actually about. CRM1
  does not read the segment; it reads the four or five hydrophobic side chains that insert into the
  pockets of its HEAT-repeat groove. A segment whose backbone sits on the surface while its leucines
  point into the core is inaccessible to CRM1 and would score as exposed on a whole-segment average.

  Contact number. Heavy atoms belonging to residues more than 10 apart in sequence, within 10 A of a
  Phi side-chain atom. Burial by packing against the rest of the chain, which is what has to come
  apart for CRM1 to bind - and unlike RSA it does not fall just because a helix is locally crowded by
  its own neighbours.

  Helicity. A geometric estimate, from the i to i+4 backbone O-N distance: CRM1-bound NESs are helix,
  helix-plus-loop or extended, and an NES in the middle of a long buried helix is a different object
  from one in a loop.

Two cautions that the output carries as columns rather than leaving to the reader:

  af_covers_segment. AlphaFold models one chain of one isoform in isolation. A segment masked by a
  binding partner, or lying in a region the model does not cover, is not measured here, and a protein
  whose numbering differs from the UniProt entry would silently measure the wrong residues. The
  segment is therefore located by matching its peptide in the model's own sequence, never by trusting
  the coordinates in the paper.

  plddt_mean. RSA inside a region of pLDDT under 50 is close to meaningless - the coordinates are
  arbitrary - and such a region is nearly always scored as exposed. Burial and order are one axis at
  the low end, so any test of "buried therefore non-functional" has to be run inside the ordered rows
  as well as over all of them, or it will only rediscover that disordered regions are accessible.

Usage:
  python nes_accessibility.py predictor_table.csv --out nes_accessibility.csv \
      --models-dir ~/.cache/alphafold
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests
from scipy.spatial import cKDTree

AFDB_API = "https://alphafold.ebi.ac.uk/api/prediction/{acc}"
HEADERS = {"User-Agent": "nes-predictor-dataset/1.0"}

PHI = set("LIVMF")                       # the residues that fill the Phi positions of an NES

# van der Waals radii, by element, in Angstrom.
RADII = {"C": 1.70, "N": 1.55, "O": 1.52, "S": 1.80}
PROBE = 1.4                              # a water molecule

# Theoretical maximum accessible surface area per residue, Tien et al. 2013 (PLoS ONE 8:e80635).
MAX_ASA = {"A": 129, "R": 274, "N": 195, "D": 193, "C": 167, "Q": 225, "E": 223, "G": 104,
           "H": 224, "I": 197, "L": 201, "K": 236, "M": 224, "F": 240, "P": 159, "S": 155,
           "T": 172, "W": 285, "Y": 263, "V": 174}

THREE_TO_ONE = {
    "ALA": "A", "ARG": "R", "ASN": "N", "ASP": "D", "CYS": "C", "GLN": "Q", "GLU": "E", "GLY": "G",
    "HIS": "H", "ILE": "I", "LEU": "L", "LYS": "K", "MET": "M", "PHE": "F", "PRO": "P", "SER": "S",
    "THR": "T", "TRP": "W", "TYR": "Y", "VAL": "V",
}
BACKBONE = {"N", "CA", "C", "O", "OXT"}


# ----------------------------------------------------------------------------- the model

def fetch_model(acc: str, models_dir: Path, online: bool) -> list[dict] | None:
    """Every AlphaFold fragment of this accession, as {start, end, pdb}, from disk or from the EBI.

    Cached as one JSON per accession, the API answer and the PDB text together, so a re-run and the
    analysis that follows it need no network. A protein over ~2700 residues is modelled in overlapping
    fragments, and the caller has to pick the one its segment falls in, so all of them are kept."""
    cached = models_dir / f"{acc}.json"
    if cached.exists():
        d = json.loads(cached.read_text(encoding="utf-8"))
        return d["fragments"] or None
    if not online:
        return None
    try:
        r = requests.get(AFDB_API.format(acc=acc), headers=HEADERS, timeout=60)
        if r.status_code == 404:
            cached.write_text(json.dumps({"fragments": []}), encoding="utf-8")
            return None
        r.raise_for_status()
        entries = r.json()
    except (requests.RequestException, ValueError) as e:
        print(f"  AFDB lookup failed for {acc}: {e}", file=sys.stderr)
        return None
    frags = []
    for e in entries:
        try:
            pdb = requests.get(e["pdbUrl"], headers=HEADERS, timeout=120)
            pdb.raise_for_status()
        except (requests.RequestException, KeyError) as exc:
            print(f"  AFDB model download failed for {acc}: {exc}", file=sys.stderr)
            continue
        frags.append({"start": e.get("sequenceStart", 1), "end": e.get("sequenceEnd", 0),
                      "sequence": e.get("sequence", ""), "pdb": pdb.text})
        time.sleep(0.2)
    # An empty list is cached too: a 404 today is a 404 tomorrow, and re-asking for every viral protein
    # on every run is the slowest part of this script.
    cached.write_text(json.dumps({"fragments": frags}), encoding="utf-8")
    return frags or None


def parse_pdb(text: str) -> dict:
    """The atoms of a single-chain AlphaFold model: coordinates, radii, which residue and whether the
    atom is backbone, plus each residue's one-letter code and pLDDT (AlphaFold writes it as the
    B-factor, one value per residue, repeated on every atom of it)."""
    xyz, radius, res_of, is_side, names = [], [], [], [], []
    seq, plddt, resnum = [], [], []
    seen: dict[int, int] = {}
    for line in text.splitlines():
        if not line.startswith("ATOM"):
            continue
        name = line[12:16].strip()
        element = (line[76:78].strip() or name[:1]).upper()
        if element == "H":
            continue
        num = int(line[22:26])
        if num not in seen:
            seen[num] = len(seq)
            seq.append(THREE_TO_ONE.get(line[17:20].strip(), "X"))
            plddt.append(float(line[60:66]))
            resnum.append(num)
        xyz.append((float(line[30:38]), float(line[38:46]), float(line[46:54])))
        radius.append(RADII.get(element, 1.70))
        res_of.append(seen[num])
        is_side.append(name not in BACKBONE)
        names.append(name)
    return {
        "xyz": np.asarray(xyz, float),
        "radius": np.asarray(radius, float),
        "res_of": np.asarray(res_of, int),
        "is_side": np.asarray(is_side, bool),
        "sequence": "".join(seq),
        "plddt": np.asarray(plddt, float),
        "resnum": np.asarray(resnum, int),
    }


# ----------------------------------------------------------------------------- geometry

def sphere_points(n: int) -> np.ndarray:
    """n roughly evenly spaced points on the unit sphere, by the golden spiral."""
    i = np.arange(n) + 0.5
    phi = np.arccos(1 - 2 * i / n)
    theta = np.pi * (1 + 5 ** 0.5) * i
    return np.stack([np.cos(theta) * np.sin(phi), np.sin(theta) * np.sin(phi), np.cos(phi)], axis=1)


def atom_sasa(model: dict, n_points: int = 100) -> np.ndarray:
    """Solvent-accessible surface area of every atom, by Shrake-Rupley.

    Each atom's expanded sphere is sampled, and a sample point counts as accessible when it lies
    outside every other atom's expanded sphere. Implemented here rather than taken from Biopython so
    this script adds no dependency to the project's venv; the neighbour search is a KD-tree, which is
    what makes it fast enough to run over several hundred proteins."""
    xyz, r = model["xyz"], model["radius"]
    expanded = r + PROBE
    unit = sphere_points(n_points)
    tree = cKDTree(xyz)
    # Any atom that can occlude atom i touches its expanded sphere, so it lies within the sum of the
    # two expanded radii. The largest of those bounds the search once, for every atom.
    reach = expanded + expanded.max()
    out = np.zeros(len(xyz))
    for i in range(len(xyz)):
        near = np.asarray(tree.query_ball_point(xyz[i], reach[i]), int)
        near = near[near != i]
        pts = xyz[i] + unit * expanded[i]
        if len(near):
            d2 = ((pts[:, None, :] - xyz[near][None, :, :]) ** 2).sum(-1)
            free = (d2 >= (expanded[near] ** 2)[None, :]).all(axis=1)
        else:
            free = np.ones(n_points, bool)
        out[i] = 4 * np.pi * expanded[i] ** 2 * free.mean()
    return out


def residue_tables(model: dict, sasa: np.ndarray) -> dict:
    """Per-residue total and side-chain SASA, and RSA over the Tien maximum."""
    n = len(model["sequence"])
    total = np.bincount(model["res_of"], weights=sasa, minlength=n)
    side = np.bincount(model["res_of"][model["is_side"]],
                       weights=sasa[model["is_side"]], minlength=n)
    maxasa = np.array([MAX_ASA.get(a, 200) for a in model["sequence"]], float)
    return {"total": total, "side": side, "rsa": total / maxasa}


def helix_flags(model: dict) -> np.ndarray:
    """True where residue i starts an i -> i+4 backbone hydrogen bond, the signature of an alpha helix.

    A geometric call on the O(i)-N(i+4) distance, not DSSP: it needs no extra binary, and the only
    thing asked of it here is to tell a helix from a loop or a strand."""
    n = len(model["sequence"])
    pos_o = np.full((n, 3), np.nan)
    pos_n = np.full((n, 3), np.nan)
    # parse_pdb keeps no atom names, only backbone-or-not; recover N and O from the order PDB files
    # write each residue in, which is N, CA, C, O followed by the side chain.
    first: dict[int, list[int]] = {}
    for idx, res in enumerate(model["res_of"]):
        first.setdefault(int(res), []).append(idx)
    for res, atoms in first.items():
        bb = [a for a in atoms if not model["is_side"][a]]
        if len(bb) >= 4:
            pos_n[res] = model["xyz"][bb[0]]
            pos_o[res] = model["xyz"][bb[3]]
    out = np.zeros(n, bool)
    if n > 4:
        d = np.linalg.norm(pos_o[:-4] - pos_n[4:], axis=1)
        out[:-4] = np.nan_to_num(d, nan=99.0) < 3.5
    return out


def contact_numbers(model: dict, sep: int = 10, cutoff: float = 10.0) -> np.ndarray:
    """Per residue: heavy atoms of residues more than `sep` apart in sequence, within `cutoff` of one
    of its side-chain atoms.

    This is burial as packing against the rest of the chain. The sequence separation is the point: a
    residue in the middle of any helix has many close neighbours, but only a residue pressed into the
    protein's core has close neighbours from far away in the chain.

    `sep` counts positions in the model, not residue numbers in the file. The two are the same thing
    for an AlphaFold model, which numbers its residues 1..N with no gaps; a file with gaps would need
    the numbers instead."""
    n = len(model["sequence"])
    xyz, res_of = model["xyz"], model["res_of"]
    tree = cKDTree(xyz)
    out = np.zeros(n, int)
    for res in range(n):
        atoms = np.flatnonzero((res_of == res) & model["is_side"])
        if not len(atoms):
            atoms = np.flatnonzero(res_of == res)          # glycine has no side chain
        near = set()
        for a in atoms:
            near.update(tree.query_ball_point(xyz[a], cutoff))
        far = [b for b in near if abs(int(res_of[b]) - res) > sep]
        out[res] = len(far)
    return out


# ----------------------------------------------------------------------------- per segment

def locate(peptide: str, sequence: str, hint: float | None) -> int | None:
    """Where the segment sits in the model's sequence, 0-based, or None.

    By substring match, never by the paper's coordinates: papers number from different isoforms and
    different conventions (the export has a whole column, Variant Numbering Basis, because of it), and
    a numbering that is off by a few residues would measure a neighbouring stretch of the structure
    and report it with full confidence. When the peptide occurs more than once, the occurrence nearest
    the position the table placed it at wins."""
    if not peptide or not sequence:
        return None
    hits, at = [], sequence.find(peptide)
    while at != -1:
        hits.append(at)
        at = sequence.find(peptide, at + 1)
    if not hits:
        return None
    if len(hits) == 1 or hint is None or not np.isfinite(hint):
        return hits[0]
    return min(hits, key=lambda h: abs(h - hint))


def segment_features(model: dict, res: dict, helix: np.ndarray, contacts: np.ndarray,
                     start: int, length: int) -> dict:
    """The accessibility of one segment, whole and over its Phi residues alone."""
    sl = slice(start, start + length)
    seq = model["sequence"][sl]
    plddt, rsa, side = model["plddt"][sl], res["rsa"][sl], res["side"][sl]
    phi = np.array([a in PHI for a in seq], bool)

    def stat(v, mask=None):
        v = v[mask] if mask is not None else v
        return float(np.mean(v)) if len(v) else None

    out = {
        "af_segment_start": start + 1,
        "af_segment_seq": seq,
        "plddt_mean": round(float(plddt.mean()), 2),
        "plddt_min": round(float(plddt.min()), 2),
        "frac_plddt_lt50": round(float((plddt < 50).mean()), 3),
        "frac_plddt_lt70": round(float((plddt < 70).mean()), 3),
        "rsa_mean": round(stat(rsa), 4),
        "rsa_min": round(float(rsa.min()), 4),
        "frac_rsa_lt25": round(float((rsa < 0.25).mean()), 3),
        "sidechain_sasa_mean": round(stat(side), 2),
        "n_phi_in_segment": int(phi.sum()),
        "helix_frac": round(float(helix[sl].mean()), 3),
        "contacts_mean": round(stat(contacts[sl].astype(float)), 2),
    }
    # The Phi residues alone: what CRM1 has to reach. A segment with no Phi at all cannot be scored
    # this way, and the columns are left empty rather than filled with a whole-segment number that
    # would mean something different from the rest of the column.
    if phi.any():
        out["phi_rsa_mean"] = round(stat(rsa, phi), 4)
        out["phi_rsa_max"] = round(float(rsa[phi].max()), 4)
        out["phi_sidechain_sasa_mean"] = round(stat(side, phi), 2)
        out["phi_frac_rsa_lt25"] = round(float((rsa[phi] < 0.25).mean()), 3)
        out["phi_contacts_mean"] = round(stat(contacts[sl].astype(float), phi), 2)
    else:
        for c in ("phi_rsa_mean", "phi_rsa_max", "phi_sidechain_sasa_mean",
                  "phi_frac_rsa_lt25", "phi_contacts_mean"):
            out[c] = None
    return out


def analyse_protein(frags: list[dict], rows: pd.DataFrame) -> list[dict]:
    """Every segment of one protein, measured on whichever fragment covers it."""
    out = []
    parsed: dict[int, tuple] = {}
    for i, frag in enumerate(frags):
        model = parse_pdb(frag["pdb"])
        if not len(model["sequence"]):
            continue
        sasa = atom_sasa(model)
        parsed[i] = (model, residue_tables(model, sasa), helix_flags(model),
                     contact_numbers(model))
    for idx, row in rows.iterrows():
        pep = str(row.get("nes_peptide", "") or "")
        hint = pd.to_numeric(row.get("dist_to_n_terminus"), errors="coerce")
        protein = str(row.get("protein_sequence", "") or "")
        rec = {"_row": idx, "af_covers_segment": 0, "af_note": "", "af_located_by": ""}
        for i, (model, res, helix, contacts) in parsed.items():
            at = locate(pep, model["sequence"], hint if pd.notna(hint) else None)
            how = "peptide"
            if at is None:
                # Fall back to where the table already placed the segment. Only when the model's
                # sequence is the very sequence the table measured that placement against, so the
                # offset means the same thing in both - otherwise it would point at the wrong
                # residues and report them with full confidence.
                #
                # This fallback is what keeps the columns usable for training. A decoy window is cut
                # out of protein_sequence, so its peptide is always found; a real row's peptide comes
                # from a paper and is found about two times in three. Without the fallback these
                # columns would be missing for a third of the labelled rows and for no decoy at all,
                # and "is this cell empty" would separate decoys from labelled rows - which is most
                # of the label. See check_symmetry in build_nes_decoys.py.
                if (pd.notna(hint) and protein and protein == model["sequence"]
                        and pep and 0 <= int(hint) <= len(protein) - len(pep)):
                    at, how = int(hint), "placement"
            if at is None:
                continue
            rec.update(segment_features(model, res, helix, contacts, at, len(pep)))
            rec["af_covers_segment"] = 1
            rec["af_fragment"] = i + 1
            rec["af_located_by"] = how
            break
        if not rec["af_covers_segment"]:
            rec["af_note"] = ("no peptide" if not pep else
                              "peptide not in the AlphaFold sequence")
        out.append(rec)
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="the predictor table from build_nes_predictor_table.py")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--models-dir", type=Path, default=Path.home() / ".cache" / "alphafold",
                    help="where AlphaFold models are cached (default ~/.cache/alphafold)")
    ap.add_argument("--offline", action="store_true", help="use only cached models")
    ap.add_argument("--limit-proteins", type=int, help="only the first N proteins (for a quick test)")
    args = ap.parse_args()

    args.models_dir.mkdir(parents=True, exist_ok=True)
    table = pd.read_csv(args.table, dtype=str, low_memory=False).fillna("")
    for c in ("uniprot_accession", "nes_peptide"):
        if c not in table.columns:
            sys.exit(f"The table has no {c!r} column - is it the output of "
                     f"build_nes_predictor_table.py?")

    have = table[(table.uniprot_accession != "") & (table.nes_peptide != "")]
    accs = sorted(have.uniprot_accession.unique())
    if args.limit_proteins:
        accs = accs[:args.limit_proteins]
    print(f"{len(table)} rows, {len(have)} with an accession and a peptide, "
          f"{len(accs)} distinct proteins")

    records, no_model = [], []
    for k, acc in enumerate(accs, 1):
        frags = fetch_model(acc, args.models_dir, not args.offline)
        rows = have[have.uniprot_accession == acc]
        if not frags:
            no_model.append(acc)
            records += [{"_row": i, "af_covers_segment": 0, "af_note": "no AlphaFold model"}
                        for i in rows.index]
            continue
        records += analyse_protein(frags, rows)
        if k % 10 == 0 or k == len(accs):
            print(f"  {k}/{len(accs)} proteins", flush=True)

    feat = pd.DataFrame(records).set_index("_row")
    res = table.join(feat)
    res["af_covers_segment"] = res["af_covers_segment"].fillna(0).astype(int)
    res.to_csv(args.out, index=False, encoding="utf-8-sig")

    n = int(res.af_covers_segment.sum())
    print(f"\nWrote {args.out}  ({len(res)} rows, {n} measured on a structure)")
    print(f"  proteins with no AlphaFold model: {len(no_model)}")
    notes = res.loc[res.af_covers_segment == 0, "af_note"].value_counts()
    for note, count in notes.items():
        if note:
            print(f"  {count:5d}  {note}")
    if "af_located_by" in res.columns:
        for how, count in res["af_located_by"].value_counts().items():
            if how:
                print(f"  located by {how}: {count}")
    # The number that decides whether these columns can go into the training table at all.
    if "use_for_training" in res.columns and "label" in res.columns:
        tr = res[res.use_for_training == "True"]
        if len(tr):
            print("\n  measured, among training rows, by label (these rates have to match the rate")
            print("  for decoys, which is ~100% because a decoy is cut out of protein_sequence):")
            for lab in ("1", "0"):
                s = tr[tr.label == lab]
                if len(s):
                    print(f"    label {lab}: {len(s):5d} rows, measured "
                          f"{s.af_covers_segment.mean():.1%}")
    if n:
        m = res[res.af_covers_segment == 1]
        print(f"\n  pLDDT mean over measured segments : {pd.to_numeric(m.plddt_mean).mean():.1f}")
        print(f"  RSA mean                          : {pd.to_numeric(m.rsa_mean).mean():.3f}")
        print(f"  Phi RSA mean                      : "
              f"{pd.to_numeric(m.phi_rsa_mean, errors='coerce').mean():.3f}")


if __name__ == "__main__":
    main()
