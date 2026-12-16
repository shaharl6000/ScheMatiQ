"""Decoy (presumed-negative) windows for the NES predictor, and a sliding-window evaluation set.

The labelled table from build_nes_predictor_table.py holds only segments somebody chose to test, so
every row of it - positive and negative - sits inside the region of sequences that already look like an
NES. A model trained on it alone has never seen a window that looks nothing like an NES, and its prior
(68% positive) is about 1150x away from the one it meets on a proteome (1 NES per ~540 windows of 15).
This script supplies the missing part: windows drawn from the proteins that are known CRM1 cargoes,
away from every segment any paper reported.

Why these windows may be called negative without anyone having tested them. The protein is a confirmed
CRM1 cargo whose export was abolished by mutating the one annotated NES. Had another window carried a
functional NES, that mutation could not have abolished export - so the experiment that proves the
positive is also evidence against every other window in the same protein. --tier mutation keeps only
the proteins where that evidence exists. It is evidence, not proof: it cannot rule out an NES that only
works as an isolated fragment and is buried in the folded protein (c-Abl is the known case), nor one
gated by phosphorylation. Report these as unlabelled windows treated as negative, with the estimated
contamination, not as certain negatives.

Two ways this would leak the label, both handled here, both invisible in the finished table:

  Length. A real NES runs 8-25 residues; a window of one fixed width would make nes_length separate the
  classes on its own. Decoy lengths are drawn from the empirical length distribution of the positives.

  The prose columns. "Charged Residues Near Nes", "Phosphorylation Sites" and the rest come from a
  paper, so they are empty for every decoy and filled for most real rows: "is this cell empty" would
  predict the label perfectly. They are therefore dropped, not blanked. This costs nothing real - at
  deployment you hold a sequence and nothing else, so a model that needs them cannot be run on a
  proteome at all.

Grouping. Decoys inherit cluster_id, split_group and fold from their protein, so a decoy can never land in
a different fold from the labelled rows of the same protein or of a homolog.

The evaluation set is separate and needs no negative proteins: it is every window of every held-out
protein, with is_true_nes marking the annotated one. Score them all and ask where the real NES ranks.
A window scored high that turns out to be a genuine unannotated NES makes the measurement pessimistic,
which is the safe direction.

Usage:
  python build_nes_decoys.py predictor_table.csv \
      --source schematiq_export.csv --out-prefix nes_decoys --per-protein 40
"""

from __future__ import annotations

import argparse
import re
import sys

import numpy as np
import pandas as pd

# Columns that come from a paper rather than from the sequence. A decoy cannot have them, so keeping
# them would let their emptiness name the label. See the module docstring.
PROSE_COLUMNS = [
    "Source Document", "Observation Unit", "Full Name", "Alternative Names",
    "Nes Peptide Sequence", "Nes Coordinates", "Distance To N Terminus", "Distance To C Terminus",
    "Protein Size  Kda ", "Charged Residues Near Nes", "Phosphorylation Sites",
    "Nls In The Same Protein", "Disorder Propensity", "Secondary Structure Of Export Signal",
    "Crm1 Binding Affinity", "uniprot_match", "distance_from", "missing_nes_peptide",
    "nes_confirmed_by_peptide", "training_note", "overlaps_opposite_label", "length_outside_8_25",
    "label_group",
]

# Where the mutation evidence lives in the ScheMatiQ export.
MUTATION_COLUMNS = ["Mutations In Nes Blocking Export", "Mutations That Affect Crm1 Binding"]

# The v9 column that says what the paper claims about export signals elsewhere in the same protein, and
# the value that makes a protein safe to draw background windows from. Counting the NES rows already in
# the table cannot replace it: one row means either one NES or two with one of them missing, and those
# two cases call for opposite treatment. Absent from an export made before v9, in which case the
# strongest tier is simply unavailable and the run says so.
OTHER_REGIONS_COLUMN = "Other Regions Addressed"
ONLY_NES_STATED = "only nes stated"

COORD = re.compile(r"(\d+)\s*[-‐-―]\s*(\d+)")


def reported_spans(df: pd.DataFrame) -> dict[str, list[tuple[int, int]]]:
    """Every segment any row reports for each protein, as 0-based [start, end): where the row was placed
    in the sequence, and, when it was placed somewhere else or not at all, its stated coordinates too.
    Both go in, because a decoy must avoid anything a paper has ever pointed at."""
    spans: dict[str, list[tuple[int, int]]] = {}
    for _, r in df.iterrows():
        acc, seq = r.get("uniprot_accession", ""), r.get("protein_sequence", "")
        if not acc or not seq:
            continue
        here = spans.setdefault(acc, [])
        n, c = r.get("dist_to_n_terminus", ""), r.get("dist_to_c_terminus", "")
        if n != "" and c != "":
            here.append((int(float(n)), len(seq) - int(float(c))))
        m = COORD.search(str(r.get("Nes Coordinates", "")))
        if m:
            a, b = int(m.group(1)), int(m.group(2))
            if 0 < a <= b <= len(seq):
                here.append((a - 1, b))
    return spans


def blocked_residues(n: int, spans: list[tuple[int, int]], margin: int) -> np.ndarray:
    """Residues no decoy window may touch: every reported span, widened by margin on each side."""
    bad = np.zeros(n, bool)
    for s, e in spans:
        bad[max(0, s - margin):min(n, e + margin)] = True
    return bad


def allowed_starts(bad: np.ndarray, length: int) -> np.ndarray:
    """The window starts of this length that touch no blocked residue."""
    n = len(bad)
    if length > n:
        return np.array([], int)
    run = np.concatenate([[0], np.cumsum(bad)])
    free = (run[length:] - run[:-length]) == 0      # one entry per start in [0, n - length]
    return np.flatnonzero(free)


def sequence_columns(df: pd.DataFrame) -> list[str]:
    return [c for c in df.columns if c not in PROSE_COLUMNS]


PHI = "LIVMF"                         # the hydrophobic residues that fill the Phi positions
# The common PKI-type consensus, and a loose four-Phi pattern that keeps far more of the real NESs.
CONSENSUS = re.compile(f"[{PHI}].{{2,3}}[{PHI}].{{2,3}}[{PHI}].[{PHI}]")
LOOSE = re.compile(f"[{PHI}WY].{{1,3}}[{PHI}WY].{{1,3}}[{PHI}WY].{{0,3}}[{PHI}WY]")
KYTE_DOOLITTLE = {"A": 1.8, "R": -4.5, "N": -3.5, "D": -3.5, "C": 2.5, "Q": -3.5, "E": -3.5,
                  "G": -0.4, "H": -3.2, "I": 4.5, "L": 3.8, "K": -3.9, "M": 1.9, "F": 2.8,
                  "P": -1.6, "S": -0.8, "T": -0.7, "W": -0.9, "Y": -1.3, "V": 4.2}


def sequence_features(df: pd.DataFrame) -> pd.DataFrame:
    """Everything about a window that follows from its own residues and where it sits, computed the same
    way for a labelled row and for a decoy. Running it over the combined table is what keeps the two
    kinds comparable: a feature derived here can never be filled for one kind and empty for the other,
    which is how a column ends up naming the label instead of describing the sequence."""
    pep = df["nes_peptide"].fillna("").astype(str)
    n = pd.to_numeric(df["dist_to_n_terminus"], errors="coerce")
    c = pd.to_numeric(df["dist_to_c_terminus"], errors="coerce")
    # 0 becomes nan, not pd.NA: these go through arithmetic and rounding, which nan supports.
    plen = df["protein_sequence"].fillna("").astype(str).str.len().replace(0, np.nan)
    L = pep.str.len().replace(0, np.nan)

    out = pd.DataFrame(index=df.index)
    out["protein_length"] = plen
    # Position, absolute and relative. A terminus-anchored NES is a real pattern, and the relative form
    # is the only one comparable between a 200-residue protein and a 2000-residue one.
    out["rel_pos_in_protein"] = ((n + L / 2) / plen).round(4)
    out["dist_to_nearest_terminus"] = pd.concat([n, c], axis=1).min(axis=1)
    out["in_terminal_50"] = (out["dist_to_nearest_terminus"] <= 50).astype("Int64")

    # Composition. Counts stay alongside fractions: a short window and a long one can share a fraction
    # while differing in how many Phi there are to space out.
    for name, residues in (("phi", PHI), ("leu", "L"), ("acidic", "DE"), ("basic", "KR"),
                           ("pro", "P"), ("gly", "G"), ("ser_thr", "ST"), ("aromatic", "FWY")):
        cnt = pep.str.count(f"[{residues}]")
        out[f"n_{name}"] = cnt
        out[f"frac_{name}"] = (cnt / L).round(4)
    out["net_charge"] = pep.str.count("[KR]") - pep.str.count("[DE]")
    out["hydropathy"] = [round(sum(KYTE_DOOLITTLE.get(a, 0) for a in p) / len(p), 4) if p else None
                         for p in pep]

    # The Phi spacing itself - what the Kosugi classes and the Gorlich matrix are both built on.
    #
    # A window may hold no Phi at all, or only one, and then it has no first offset and no spacer. That
    # absence is real signal, but it must not be carried as an empty cell: a background window is far
    # likelier to lack a Phi than a real NES is, so "this cell is empty" would name the label while
    # looking like missing data. Every such column is therefore always filled - NO_PHI where there is
    # nothing to measure - and has_phi / has_phi_spacer say so outright, as a feature.
    NO_PHI = -1
    gaps, first, last, span = [], [], [], []
    for p in pep:
        idx = [i for i, a in enumerate(p) if a in PHI]
        first.append(idx[0] if idx else NO_PHI)
        last.append(len(p) - 1 - idx[-1] if idx else NO_PHI)
        span.append(idx[-1] - idx[0] + 1 if idx else NO_PHI)
        gaps.append([b - a - 1 for a, b in zip(idx, idx[1:])])
    out["has_phi"] = [int(x != NO_PHI) for x in first]
    out["has_phi_spacer"] = [int(bool(d)) for d in gaps]
    out["phi_first_offset"] = first
    out["phi_last_offset"] = last
    out["phi_span"] = span
    out["n_phi_spacers"] = [len(d) for d in gaps]
    out["phi_spacer_min"] = [min(d) if d else NO_PHI for d in gaps]
    out["phi_spacer_max"] = [max(d) if d else NO_PHI for d in gaps]
    out["phi_spacer_mean"] = [round(sum(d) / len(d), 3) if d else NO_PHI for d in gaps]
    out["phi_pattern"] = [".".join(str(x) for x in d) if d else "none" for d in gaps]
    out["matches_pki_consensus"] = pep.str.contains(CONSENSUS).astype("Int64")
    out["matches_loose_4phi"] = pep.str.contains(LOOSE).astype("Int64")
    return out


def check_symmetry(df: pd.DataFrame, tol: float = 0.02) -> list[tuple[str, float, float]]:
    """Features that are missing at different rates for labelled rows and decoys.

    Any such feature leaks: a model reads "this cell is empty" and recovers which kind of row it is,
    which is most of the label. It is the easiest mistake to make here and the hardest to see in the
    finished table, so it is checked on every run rather than left to a reviewer."""
    real, dec = df[df.is_decoy == "False"], df[df.is_decoy == "True"]
    if not len(real) or not len(dec):
        return []
    skip = {"Organism", "label", "uniprot_accession", "protein_sequence", "nes_peptide", "group_id",
            "use_for_training", "cluster_id", "split_group", "fold", "is_decoy", "decoy_evidence",
            "phi_pattern"}
    out = []
    for c in df.columns:
        if c in skip:
            continue
        a, b = real[c].isna().mean(), dec[c].isna().mean()
        if abs(a - b) > tol:
            out.append((c, a, b))
    return out


def nes_regions(table: pd.DataFrame) -> dict[str, list[list]]:
    """Each protein's confirmed NESs merged into non-overlapping regions, as [start, end, {documents}].
    Two rows describing the same NES in different papers become one region; a genuine second NES stays
    separate."""
    out: dict[str, list[list]] = {}
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    for _, r in pos.iterrows():
        acc, seq = r.get("uniprot_accession", ""), r.get("protein_sequence", "")
        n, c = r.get("dist_to_n_terminus", ""), r.get("dist_to_c_terminus", "")
        if not acc or not seq or n == "" or c == "":
            continue
        s, e, doc = int(float(n)), len(seq) - int(float(c)), r.get("Source Document", "")
        here = out.setdefault(acc, [])
        for g in here:
            if not (e <= g[0] or s >= g[1]):
                g[0], g[1] = min(g[0], s), max(g[1], e)
                g[2].add(doc)
                break
        else:
            here.append([s, e, {doc}])
    return out


def available_starts(table: pd.DataFrame, accs: set[str], margin: int, length: int) -> int:
    """How many window starts of this length the decoy sampler may choose from, over these proteins.
    This is the pool a decoy is drawn from, so it is the denominator the contamination rate needs - not
    the number of decoys actually drawn."""
    spans = reported_spans(table)
    by_acc = table[table.uniprot_accession.isin(accs) & (table.protein_sequence != "")] \
        .drop_duplicates("uniprot_accession")
    total = 0
    for _, p in by_acc.iterrows():
        bad = blocked_residues(len(p.protein_sequence), spans.get(p.uniprot_accession, []), margin)
        total += len(allowed_starts(bad, length))
    return total


def audit_contamination(table: pd.DataFrame, n_starts: int, length: int) -> dict:
    """How often a real NES would have been swept into the decoys, measured rather than assumed.

    Leave-one-paper-out: when two different papers report NESs at different places in one protein, a
    corpus holding only the first would have treated the second one's residues as background. Those
    regions are exactly the mistake the decoy set makes with the NESs no paper in the corpus reports, so
    their rate estimates the contamination.

    It is a lower bound in two ways, both pointing the same way: it can only see NESs that a second
    paper you already hold revealed, and the fact that a second paper still reveals new NESs means the
    corpus has not saturated, so the papers you do not hold would reveal more."""
    regions = nes_regions(table)
    hidden = []
    for acc, groups in regions.items():
        if len(groups) > 1 and len({d for g in groups for d in g[2]}) > 1:
            # Keep the regions after the first: the ones a single-paper corpus would have missed.
            for g in sorted(groups)[1:]:
                hidden.append((acc, g[0], g[1]))
    # A decoy of this length overlaps such a region from length-1 residues before it to its end.
    starts = sum((e - s) + length - 1 for _, s, e in hidden)
    multi = sum(1 for g in regions.values() if len(g) > 1)
    return {
        "proteins": len(regions),
        "multi_nes": multi,
        "multi_nes_needing_two_papers": sum(
            1 for g in regions.values() if len(g) > 1 and len({d for x in g for d in x[2]}) > 1),
        "hidden_regions": len(hidden),
        "hidden_residues": sum(e - s for _, s, e in hidden),
        "rate": starts / n_starts if n_starts else 0.0,
    }


def only_nes_stated(source: pd.DataFrame, table: pd.DataFrame) -> set[str] | None:
    """Accessions whose paper states the row's NES is the protein's only one.

    This is the strongest licence to treat the rest of a protein as background: the paper looked and
    said there is nothing else. Returns None when the export predates the v9 column, so the caller can
    tell "no protein qualifies" from "the question was never asked"."""
    key = "Observation Unit"
    if OTHER_REGIONS_COLUMN not in source.columns:
        return None
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    j = pos.merge(source[[key, OTHER_REGIONS_COLUMN]].drop_duplicates(key), on=key, how="left").fillna("")
    said = j[OTHER_REGIONS_COLUMN].str.strip().str.lower().str.startswith(ONLY_NES_STATED)
    return set(j.loc[said, "uniprot_accession"]) - {""}


def mutation_validated(source: pd.DataFrame, table: pd.DataFrame) -> set[str]:
    """Accessions whose confirmed NES was validated by a mutation that blocked export or CRM1 binding."""
    key = "Observation Unit"
    if key not in source.columns or key not in table.columns:
        sys.exit(f"Both tables need an {key!r} column to join the mutation evidence.")
    have = [c for c in MUTATION_COLUMNS if c in source.columns]
    if not have:
        sys.exit(f"The source table has none of the mutation columns: {', '.join(MUTATION_COLUMNS)}")
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    j = pos.merge(source[[key] + have].drop_duplicates(key), on=key, how="left").fillna("")
    ok = np.zeros(len(j), bool)
    for c in have:
        ok |= j[c].str.strip() != ""
    return set(j.loc[ok, "uniprot_accession"]) - {""}


def make_decoys(table: pd.DataFrame, accs: set[str], tiers: dict[str, str], args, rng) -> pd.DataFrame:
    """Windows of each protein in accs, away from every reported segment, with lengths drawn from the
    length distribution of the real positives."""
    spans = reported_spans(table)
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    lengths = pd.to_numeric(pos.nes_length, errors="coerce").dropna().astype(int)
    lengths = lengths[(lengths >= args.min_len) & (lengths <= args.max_len)].to_numpy()
    if not len(lengths):
        sys.exit("No positive row has a usable nes_length, so decoy lengths cannot be matched to them.")

    # One row per protein, for the sequence and the grouping the decoys inherit.
    by_acc = table[table.uniprot_accession.isin(accs) & (table.protein_sequence != "")] \
        .drop_duplicates("uniprot_accession").set_index("uniprot_accession")
    out = []
    for acc, p in by_acc.iterrows():
        seq = p.protein_sequence
        bad = blocked_residues(len(seq), spans.get(acc, []), args.margin)
        picked: set[tuple[int, int]] = set()
        for _ in range(args.per_protein * 4):          # a few tries per wanted window
            if len(picked) >= args.per_protein:
                break
            L = int(rng.choice(lengths))
            starts = allowed_starts(bad, L)
            if not len(starts):
                continue
            s = int(rng.choice(starts))
            if (s, L) in picked:
                continue
            picked.add((s, L))
            win = seq[s:s + L]
            if len(win) != L or "X" in win or "U" in win:   # ambiguous residues help nobody
                picked.discard((s, L))
                continue
            out.append({
                "label": "0",
                "decoy_evidence": tiers[acc],
                "is_decoy": "True",
                "use_for_training": "True",
                "uniprot_accession": acc,
                "Organism": p.get("Organism", ""),
                "protein_sequence": seq,
                "nes_peptide": win,
                "nes_start": s + 1,
                "nes_end": s + L,
                "nes_length": L,
                "dist_to_n_terminus": s,
                "dist_to_c_terminus": len(seq) - (s + L),
                "group_id": p.get("group_id", acc),
                "cluster_id": p.get("cluster_id", ""),
                "split_group": p.get("split_group", ""),
                "fold": p.get("fold", ""),
            })
    return pd.DataFrame(out)


def eval_windows(table: pd.DataFrame, accs: set[str], step: int, width: int) -> pd.DataFrame:
    """Every window of each held-out protein, with is_true_nes on the ones overlapping an annotated NES."""
    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    true_spans: dict[str, list[tuple[int, int]]] = {}
    for _, r in pos.iterrows():
        acc, seq = r.uniprot_accession, r.protein_sequence
        if acc in accs and seq and r.dist_to_n_terminus != "" and r.dist_to_c_terminus != "":
            true_spans.setdefault(acc, []).append(
                (int(float(r.dist_to_n_terminus)), len(seq) - int(float(r.dist_to_c_terminus))))
    by_acc = table[table.uniprot_accession.isin(accs) & (table.protein_sequence != "")] \
        .drop_duplicates("uniprot_accession").set_index("uniprot_accession")
    out = []
    for acc, p in by_acc.iterrows():
        seq = p.protein_sequence
        for s in range(0, max(0, len(seq) - width + 1), step):
            win = seq[s:s + width]
            # A window counts as the true NES when its centre falls inside an annotated one.
            mid = s + width // 2
            hit = any(a <= mid < b for a, b in true_spans.get(acc, []))
            out.append({
                "is_true_nes": str(hit),
                "uniprot_accession": acc,
                "Organism": p.get("Organism", ""),
                "protein_sequence": seq,
                "nes_peptide": win,
                "nes_start": s + 1,
                "nes_end": s + width,
                "nes_length": width,
                "dist_to_n_terminus": s,
                "dist_to_c_terminus": len(seq) - (s + width),
                "group_id": p.get("group_id", acc),
                "cluster_id": p.get("cluster_id", ""),
                "split_group": p.get("split_group", ""),
                "fold": p.get("fold", ""),
            })
    return pd.DataFrame(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", help="the predictor table from build_nes_predictor_table.py")
    ap.add_argument("--source", help="the ScheMatiQ export, for the mutation-evidence columns "
                                     "(required for --tier mutation)")
    ap.add_argument("--out-prefix", required=True)
    ap.add_argument("--tier", choices=["only-nes-stated", "mutation", "any"], default="mutation",
                    help="which proteins may supply background windows. only-nes-stated: the paper says "
                         f"this is the protein's sole NES ({OTHER_REGIONS_COLUMN!r}, v9 and later) - the "
                         "strongest licence. mutation: a mutation in the NES abolished export or CRM1 "
                         "binding, so no other window in the protein suffices (default). any: every "
                         "protein with a confirmed NES")
    ap.add_argument("--per-protein", type=int, default=40, help="decoy windows per protein (default 40)")
    ap.add_argument("--margin", type=int, default=10,
                    help="residues of clearance around every reported segment (default 10)")
    ap.add_argument("--min-len", type=int, default=8)
    ap.add_argument("--max-len", type=int, default=25)
    ap.add_argument("--holdout-frac", type=float, default=0.2,
                    help="fraction of split groups kept out of training, for the evaluation set")
    ap.add_argument("--eval-width", type=int, default=15)
    ap.add_argument("--eval-step", type=int, default=1)
    ap.add_argument("--eval-all", action="store_true",
                    help="emit the eval windows of EVERY protein, not only the held-out ones, and put "
                         "every protein in the train table. For fold-wise ranking: each fold's proteins "
                         "are then scored by a model trained on the other folds (--holdout-frac is "
                         "ignored, and the two files overlap, so never train on the whole train table "
                         "and score these windows)")
    ap.add_argument("--seed", type=int, default=0)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    table = pd.read_csv(args.table, dtype=str, low_memory=False).fillna("")
    for c in ("label", "use_for_training", "uniprot_accession", "protein_sequence", "split_group"):
        if c not in table.columns:
            sys.exit(f"The predictor table has no {c!r} column - is it the output of "
                     f"build_nes_predictor_table.py?")

    pos = table[(table.use_for_training == "True") & (table.label == "1")]
    with_seq = set(pos[pos.protein_sequence != ""].uniprot_accession) - {""}
    validated, sole = set(), None
    if args.source:
        src = pd.read_csv(args.source, dtype=str, low_memory=False).fillna("")
        validated = mutation_validated(src, table)
        sole = only_nes_stated(src, table)
    if args.tier != "any" and not args.source:
        sys.exit(f"--tier {args.tier} needs --source, the ScheMatiQ export with the evidence columns.")
    if args.tier == "only-nes-stated":
        if sole is None:
            sys.exit(f"The export has no {OTHER_REGIONS_COLUMN!r} column, so no paper has been asked "
                     f"whether its NES is the protein's only one. Re-extract with the v9 schema, or use "
                     f"--tier mutation.")
        accs = with_seq & sole
    elif args.tier == "mutation":
        accs = with_seq & validated
    else:
        accs = with_seq
    # The strongest evidence each protein carries, recorded per decoy so a run can be repeated on a
    # narrower tier and the two compared.
    tiers = {a: ("only NES stated" if sole and a in sole else
                 "mutation" if a in validated else "reported") for a in accs}
    print(f"proteins with a confirmed NES and a sequence : {len(with_seq)}")
    if args.source:
        print(f"  of those, validated by a mutation          : {len(with_seq & validated)}")
        if sole is None:
            print(f"  stated to be the protein's only NES        : column {OTHER_REGIONS_COLUMN!r} is "
                  f"not in this export (pre-v9), so unknown")
        else:
            print(f"  stated to be the protein's only NES        : {len(with_seq & sole)}")
    print(f"drawing decoys from                          : {len(accs)} proteins (--tier {args.tier})")
    if not accs:
        sys.exit("No protein qualifies, so there is nothing to draw from.")

    # Hold out whole split groups, so a held-out protein shares no fold with its homologs.
    groups = sorted({g for g in table[table.uniprot_accession.isin(accs)].split_group if g})
    n_hold = 0 if args.eval_all else int(round(len(groups) * args.holdout_frac))
    held = set(rng.permutation(groups)[:n_hold].tolist())
    acc_group = table[table.uniprot_accession.isin(accs)].drop_duplicates("uniprot_accession") \
        .set_index("uniprot_accession").split_group.to_dict()
    train_accs = {a for a in accs if acc_group.get(a) not in held}
    held_accs = accs - train_accs
    if args.eval_all:
        print(f"split groups: {len(groups)}, --eval-all: no protein held out; all {len(accs)} go to both "
              f"files, to be split by fold at evaluation time")
    else:
        print(f"split groups: {len(groups)}, held out {len(held)} "
              f"({len(train_accs)} proteins for training, {len(held_accs)} for evaluation)")

    decoys = make_decoys(table, train_accs, tiers, args, rng)
    real = table[(table.use_for_training == "True") & (~table.split_group.isin(held))].copy()
    # A decoy always knows where it sits, so a labelled row that does not would make every positional
    # feature missing for labelled rows only - and "dist_to_n_terminus is empty" would name the label.
    placed = (real.protein_sequence != "") & (real.dist_to_n_terminus != "") \
        & (real.dist_to_c_terminus != "")
    dropped = int((~placed).sum())
    real = real[placed]
    real["is_decoy"] = "False"
    real["decoy_evidence"] = ""
    keep = sequence_columns(real)
    train = pd.concat([real[keep], decoys.reindex(columns=keep, fill_value="")], ignore_index=True)
    train = pd.concat([train, sequence_features(train)], axis=1)
    train_path = f"{args.out_prefix}_train.csv"
    train.to_csv(train_path, index=False, encoding="utf-8-sig")

    ev = eval_windows(table, accs if args.eval_all else held_accs, args.eval_step, args.eval_width)
    if len(ev):
        ev = pd.concat([ev, sequence_features(ev)], axis=1)
    eval_path = f"{args.out_prefix}_eval_windows.csv"
    ev.to_csv(eval_path, index=False, encoding="utf-8-sig")

    n_pos = (train.label == "1").sum()
    n_hard = ((train.label == "0") & (train.is_decoy == "False")).sum()
    n_dec = (train.is_decoy == "True").sum()
    prior = n_pos / len(train) if len(train) else 0
    print()
    print(f"{train_path}")
    print(f"  positives {n_pos}, hard negatives {n_hard}, decoys {n_dec}  -> {100 * prior:.2f}% positive")
    print(f"  {len(train.columns)} columns, all derived from the sequence")
    if dropped:
        print(f"  dropped {dropped} labelled rows with no placement in a sequence: a decoy always has "
              f"one, so keeping them would make the positional features missing for labelled rows only")
    asym = check_symmetry(train)
    if asym:
        print("  MISSINGNESS LEAK - these are missing at different rates for labelled rows and decoys,")
        print("  so a model can read the label off which cells are empty:")
        for c, a, b in asym:
            print(f"    {c:28s} labelled {100 * a:5.1f}%   decoys {100 * b:5.1f}%")
    else:
        print("  no missingness leak: every feature is missing at the same rate on both kinds of row")
    if n_dec:
        print(f"  decoy lengths: median {pd.to_numeric(decoys.nes_length).median():.0f}, "
              f"positives: {pd.to_numeric(pos.nes_length, errors='coerce').median():.0f}")
        print(f"  columns dropped as paper-only: {len(PROSE_COLUMNS)} "
              f"(they are empty for every decoy, so their emptiness would name the label)")
    print(f"{eval_path}")
    if len(ev):
        n_true = (ev.is_true_nes == "True").sum()
        print(f"  {len(ev)} windows over {ev.uniprot_accession.nunique()} held-out proteins, "
              f"{n_true} on an annotated NES")
        print(f"  (not a positive rate: a {args.eval_width}-wide window steps across each NES, so one "
              f"NES marks several windows. Score per NES - did any window on it reach the top k - "
              f"not per window.)")

    if n_dec:
        med = int(pd.to_numeric(decoys.nes_length).median())
        pool = available_starts(table, train_accs, args.margin, med)
        a = audit_contamination(table, n_starts=pool, length=med)
        print()
        print("Contamination of the decoy set, measured by leave-one-paper-out:")
        print(f"  {a['multi_nes']} of {a['proteins']} proteins hold more than one NES region, "
              f"{a['multi_nes_needing_two_papers']} of them found only by reading two papers")
        print(f"  those {a['hidden_regions']} regions ({a['hidden_residues']} residues) are what a "
              f"corpus one paper short would have called background")
        print(f"  -> about {100 * a['rate']:.3f}% of the {pool} window starts a decoy may be drawn "
              f"from are expected to be real NESs. "
              f"A lower bound: the corpus has not saturated, so the papers you do not hold hide more.")
    print()
    print("Train with the decoys weighted to the prior you will deploy at, and correct the scores "
          "before reading them as probabilities. Group the folds by split_group.")


if __name__ == "__main__":
    main()
