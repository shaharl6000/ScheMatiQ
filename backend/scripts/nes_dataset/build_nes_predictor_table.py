"""Build the training table for a predictor of CRM1-exported NESs from a ScheMatiQ NES table.

Follows the plan "תוכנית: אילו עמודות נכנסות לפרדיקטור של NES":

- Label: 1 = NESdb calls it an NES (mutation only / reporter / reporter and mutation), the paper's verdict is
  "Proven NES" and there is evidence of CRM1 dependence. 0 = "Not an NES" or "NES in doubt", with the verdict
  "Proven not NES" (an experiment showed the segment does not export). Rows whose export is shown not to go
  through CRM1 are flagged for a check by hand. A row whose "Source Of Nes Boundaries" is a prediction tool is
  never labelled, whatever the experiment showed. Every other row has no label.
- Features: everything about the NES comes from ScheMatiQ. Its columns are copied as they are (see
  SCHEMATIQ_COLUMNS), and nes_peptide / nes_start / nes_end / nes_length are read from its peptide and
  coordinate cells. From UniProt only the protein is taken: its accession and its sequence
  (protein_sequence). The row's names, organism and peptide are used only to find that entry.
  dist_to_n_terminus / dist_to_c_terminus are counted from where the ScheMatiQ peptide sits in that sequence
  (distance_from says how it was placed); no other UniProt data is used.

Usage:
    python backend/scripts/nes_dataset/build_nes_predictor_table.py "C:/Users/.../schematiq_build-a-table_2026-11-26 (1).csv"
Writes <input>_predictor.csv next to the input, and caches UniProt replies in
<input folder>/nes_predictor_cache.json, so a second run needs no network.

cluster_id groups the proteins by sequence similarity (MMseqs2 cluster, 30% identity, 80% coverage by
default). split_group joins the rows of one protein, of one MMseqs2 cluster (homologs), and rows whose NES
peptides are similar (see add_split_groups). fold (0 .. --folds-1) is the
cross-validation split: whole split groups go to one fold, each fold holding about the same number of training
rows and the same share of 1s, chosen with --seed (see assign_folds). Train on the other folds and score the
held-out one, so every labelled row is scored once. split is the same thing as a single held-out set: fold 0
is "test", the rest "train".
Without mmseqs installed, cluster_id falls back to the UniProt accession, so homologs from different species
are not joined.

Not features (bookkeeping, or they give the label away): label, label_group, use_for_training, training_note,
group_id, cluster_id, uniprot_accession, uniprot_match, nes_confirmed_by_peptide, overlaps_opposite_label,
length_outside_8_25, missing_nes_peptide, distance_from, split_group, fold, split.
"""
from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np
import pandas as pd
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from split_identity_check import find_pairs as find_local_pairs     # noqa: E402

HEADERS = {"User-Agent": "nes-predictor-table/1.0"}
UNIPROT_SEARCH = "https://rest.uniprot.org/uniprotkb/search"
UNIPROT_FIELDS = "accession,reviewed,protein_name,gene_names,organism_name,length,sequence"

MIN_NES_LEN = 8     # shortest consensus class (2) spans 8 residues; a shorter segment is a mutation site
MAX_NES_LEN = 25    # a longer segment is a deletion region or a large fragment, not the NES itself
OVERLAP = 4         # residues two segments of one protein must share to be the same NES

# ------------------------------------------------------------------ labels

POSITIVE_CLASSES = {"NES - mutation only", "NES - reporter", "NES - reporter and mutation"}
CRM1_EVIDENCE = re.compile(r"LMB sensitive|Binds CRM1|Mislocalized in crm1|Inhibited by other CRM1", re.I)


# Verdicts that say the segment worked / did not work. Later exports also write the test-outcome wording
# ("Functional", "Not functional") in the verdict column.
POSITIVE_VERDICTS = {"Proven NES", "Functional"}
NEGATIVE_VERDICTS = {"Proven not NES", "Not functional"}
# "Source Of Nes Boundaries" naming a prediction tool: the segment was picked by a predictor (NetNES,
# LocNES, ...). Such rows never enter training, whatever the experiment showed: a predictor trained on
# them would learn the old predictors' choices.
FROM_PREDICTOR = re.compile(r"prediction tool", re.I)


def verdict_kind(verdict: str) -> str:
    return (verdict or "").split(" - ")[0].strip()


def label_row(row: pd.Series) -> tuple[str, str]:
    """(label, group): label is '1', '0' or '' (not in training)."""
    cls = (row.get("Nesdb Classification") or "").strip()
    verdict = row.get("Nes Verdict") or ""
    kind = verdict_kind(verdict)
    if FROM_PREDICTOR.search(row.get("Source Of Nes Boundaries") or ""):
        return "", "source is a prediction tool"
    crm1 = bool(CRM1_EVIDENCE.search(row.get("Crm1 Dependence Of This Nes") or ""))
    # The NES's own CRM1 column is often left empty while the protein-level column has the LMB / CRM1
    # binding result. Such rows are positives too, in a group of their own so they can be dropped.
    crm1_protein = bool(CRM1_EVIDENCE.search(row.get("Experimental Evidence For Crm1 Mediated Export") or ""))
    # Checked before "Not an NES": a segment exported by another route is not a CRM1 negative by itself.
    if kind.startswith("Not CRM1 export"):
        if "not tested" in verdict.lower():
            return "", "not CRM1 export, but CRM1 not tested"
        return "", "negative candidate: not CRM1 export - check by hand"
    if cls in POSITIVE_CLASSES and kind in POSITIVE_VERDICTS:
        if crm1:
            return "1", "positive"
        if crm1_protein:
            return "1", "positive: CRM1 evidence at protein level only"
        return "", "exported, no CRM1 evidence"
    # A negative needs the experiment too: the class alone is sometimes "Not an NES" for a segment that was
    # never tested, or that the same row calls a proven NES.
    if cls == "Not an NES":
        if kind in NEGATIVE_VERDICTS:
            return "0", "negative: Not an NES"
        return "", f"Not an NES, but verdict {kind or 'empty'}"
    if cls == "NES in doubt" and kind in NEGATIVE_VERDICTS:
        return "0", "negative: NES in doubt + Proven not NES"
    if cls == "Predicted only":
        return "", "predicted only"
    if cls == "NES in doubt":
        return "", f"NES in doubt + {kind or 'no verdict'}"
    if kind == "Contradicted":
        return "", "contradicted"
    return "", f"other: {cls or 'no class'} + {kind or 'no verdict'}"


# ------------------------------------------------------------------ UniProt

class Cache:
    def __init__(self, path: Path):
        self.path = path
        self.data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        self.data.setdefault("search", {})
        self.data.setdefault("peptide", {})
        self.dirty = 0

    def save(self, force: bool = False):
        if self.dirty and (force or self.dirty >= 25):
            self.path.write_text(json.dumps(self.data), encoding="utf-8")
            self.dirty = 0


def clean_org(org: str) -> str:
    org = re.sub(r"\(.*?\)", "", org or "").strip()
    return org.replace('"', "")


def search_uniprot(name: str, org: str, cache: Cache, online: bool) -> list[dict]:
    key = f"{name}|{org}"
    if key in cache.data["search"]:
        return cache.data["search"][key]
    if not online:
        return []
    q = f'(protein_name:"{name}" OR gene:"{name}")'
    if org:
        q += f' AND organism_name:"{org}"'
    try:
        r = requests.get(UNIPROT_SEARCH, params={"query": q, "fields": UNIPROT_FIELDS, "format": "json", "size": 5},
                         headers=HEADERS, timeout=60)
        r.raise_for_status()
        recs = [slim_record(x) for x in r.json().get("results", [])]
    except requests.RequestException as e:
        print(f"  UniProt search failed for {key}: {e}", file=sys.stderr)
        return []
    time.sleep(0.1)
    if not recs:
        # Not cached, as in search_by_peptide: a name that finds nothing today may be a transient
        # failure or a name UniProt learns later, and a cached empty answer would never be retried.
        return []
    cache.data["search"][key] = recs
    cache.dirty += 1
    cache.save()
    return recs


PEPTIDE_SEARCH = "https://peptidesearch.uniprot.org/asyncrest"
MIN_SEARCH_PEPTIDE = 8   # shorter peptides match too many unrelated proteins
MAX_PEPTIDE_HITS = 25


def search_by_peptide(pep: str, cache: Cache | None, online: bool) -> list[dict]:
    """UniProt entries whose sequence holds pep exactly (UniProt Peptide Search), as slim records.
    For rows whose names find no entry holding the peptide: a garbage name, another strain or isoform, a
    viral polyprotein. A failed search is not cached, so the next run tries again."""
    if cache is None or len(pep) < MIN_SEARCH_PEPTIDE:
        return []
    if pep in cache.data["peptide"]:
        return cache.data["peptide"][pep]
    if not online:
        return []
    try:
        job = requests.post(PEPTIDE_SEARCH, data={"peps": pep, "lEQi": "off", "spOnly": "off"},
                            headers=HEADERS, timeout=60, allow_redirects=False)
        job.raise_for_status()
        url, accs = job.headers.get("Location"), None
        for _ in range(60):
            if not url:
                break
            r = requests.get(url, headers=HEADERS, timeout=60, allow_redirects=False)
            if r.status_code == 200:
                accs = [a for a in r.text.strip().split(",") if a]
                break
            time.sleep(2)
        if accs is None:
            raise requests.RequestException("peptide search did not finish")
        recs = []
        if accs:
            q = " OR ".join(f"accession:{a}" for a in accs[:MAX_PEPTIDE_HITS])
            r = requests.get(UNIPROT_SEARCH, params={"query": q, "fields": UNIPROT_FIELDS, "format": "json",
                                                     "size": MAX_PEPTIDE_HITS}, headers=HEADERS, timeout=60)
            r.raise_for_status()
            recs = [slim_record(x) for x in r.json().get("results", [])]
    except requests.RequestException as e:
        print(f"  UniProt peptide search failed for {pep}: {e}", file=sys.stderr)
        return []
    cache.data["peptide"][pep] = recs
    cache.dirty += 1
    cache.save()
    return recs


def same_species(a: str, b: str) -> bool:
    a, b = clean_org(a).lower().split()[:2], clean_org(b).lower().split()[:2]
    return bool(a) and a == b


def slim_record(x: dict) -> dict:
    """Only what identifies the protein and its sequence; no annotations are kept."""
    return {
        "acc": x.get("primaryAccession"),
        "reviewed": "unreviewed" not in (x.get("entryType") or "").lower(),
        "organism": x.get("organism", {}).get("scientificName", ""),
        "seq": x.get("sequence", {}).get("value", ""),
    }


def _edit_distance(a: str, b: str) -> int:
    prev = list(range(len(b) + 1))
    for i, ca in enumerate(a, 1):
        cur = [i]
        for j, cb in enumerate(b, 1):
            cur.append(min(prev[j] + 1, cur[j - 1] + 1, prev[j - 1] + (ca != cb)))
        prev = cur
    return prev[-1]


MUT_MAX_SHARE = 0.25   # a mutation experiment changes a few residues of the NES, not a quarter of it


def same_nes_mutated(a: str, b: str) -> bool:
    """True when two peptides are one NES written twice, once with a mutation: the shorter sits inside the
    longer with residues substituted and nothing inserted or removed (1 to MUT_MAX_SHARE of its residues).
    Not true when they are identical or one is exactly a part of the other - that is the same NES drawn with
    other boundaries, not a mutation."""
    short, long = sorted((a, b), key=len)
    if len(short) < 5:
        return False
    worst = max(1, int(len(short) * MUT_MAX_SHARE))
    best = min((sum(x != y for x, y in zip(short, long[o:])) for o in range(len(long) - len(short) + 1)),
               default=len(short))
    return 0 < best <= worst


def best_hit(pep: str, seq: str) -> tuple[int, int, int] | None:
    """(start, end, edits) of the stretch of seq closest to pep, if close enough: at most 2 edits, or 20% of
    the peptide. The paper's peptide often has a typo, a swapped residue or one residue too many. Only
    stretches that share a 4-residue word with pep are tried."""
    if not pep or len(pep) < 5:
        return None
    i = seq.find(pep)
    if i >= 0:
        return i, i + len(pep), 0
    allowed = max(2, len(pep) // 5)
    seeds = set()
    for k in range(len(pep) - 3):
        for m in re.finditer(f"(?={pep[k:k + 4]})", seq):
            seeds.add(m.start() - k)
    best = None
    for s0 in seeds:
        for s in range(s0 - allowed, s0 + allowed + 1):
            for ln in range(len(pep) - allowed, len(pep) + allowed + 1):
                if s < 0 or s + ln > len(seq) or ln < 5:
                    continue
                d = _edit_distance(pep, seq[s:s + ln])
                if d <= allowed and (best is None or d < best[2]):
                    best = (s, s + ln, d)
    return best


def candidate_names(row: pd.Series) -> list[str]:
    names = [row.get("Full Name") or ""]
    names += re.split(r"[;,/]", row.get("Alternative Names") or "")[:4]
    # the file name starts with the protein ("AP1-gamma_26673895_full"), unless it is a title
    stem = (row.get("Source Document") or "").split("_")
    if len(stem) == 3 and stem[1].isdigit():
        names.append(stem[0])
    out = []
    for n in names:
        n = re.sub(r"\(.*?\)", "", n).replace('"', "").strip()
        if 2 <= len(n) <= 80 and n.lower() not in {x.lower() for x in out}:
            out.append(n)
    return out


AA_WORD = re.compile(r"[ACDEFGHIKLMNPQRSTVWY]{5,}")


def peptide_of(row: pd.Series) -> str:
    """The longest whole word of amino-acid letters in the cell. Letters are not glued across spaces,
    dashes or words ("SLWGEHILALKN LKL", "residues 75-85"), and a consensus written with x ("LxxxLxxLxL")
    is not a peptide."""
    best = ""
    for word in re.findall(r"[A-Za-z]+", row.get("Nes Peptide Sequence") or ""):
        w = word.upper()
        if AA_WORD.fullmatch(w) and len(w) > len(best):
            best = w
    return best


def coords_of(row: pd.Series) -> tuple[int, int] | None:
    m = re.search(r"(\d+)\s*[-–]\s*(\d+)", row.get("Nes Coordinates") or "")
    if not m:
        return None
    a, b = int(m.group(1)), int(m.group(2))
    return (a, b) if 1 <= a <= b else None


def find_protein(row: pd.Series, cache: Cache, online: bool) -> tuple[dict | None, str]:
    """The UniProt record of the row's protein: the first hit (reviewed first) whose sequence holds the
    row's peptide, or has room for its coordinates. Returns (record, how)."""
    pep, co = peptide_of(row), coords_of(row)
    org = clean_org(row.get("Organism") or "")
    by_name = []     # the organism-constrained hits, for the coordinate fallback at the end
    for use_org in ([org, ""] if org else [""]):
        hits = []
        for name in candidate_names(row):
            hits += search_uniprot(name, use_org, cache, online)
        hits.sort(key=lambda h: not h["reviewed"])
        where = "" if use_org else " (searched without organism)"
        exact = [h for h in hits if pep and pep in h["seq"]]
        if exact:
            # Of the entries holding the peptide, prefer one where it sits at the paper's coordinates, then
            # one long enough for them: a fragment entry (a partial viral polyprotein, say) would put the
            # peptide near the start and give wrong distances to the termini.
            if co:
                exact.sort(key=lambda h: (h["seq"].find(pep) != co[0] - 1, len(h["seq"]) < co[1]))
            return exact[0], "peptide in sequence" + where
        close = [(hit[2], h) for h in hits if pep and (hit := best_hit(pep, h["seq"]))]
        if close:
            return min(close, key=lambda x: x[0])[1], "peptide in sequence, with differences" + where
        if use_org:
            by_name = hits          # kept for the coordinate fallback, after the peptide search
    # The entries that hold the peptide itself. Prefer the row's species, then the entry where the peptide
    # sits at the paper's coordinates, then a reviewed one.
    found = [h for h in search_by_peptide(pep, cache, online) if pep in h["seq"]]
    if found:
        found.sort(key=lambda h: (not same_species(org, h["organism"]),
                                  bool(co) and h["seq"].find(pep) != co[0] - 1, not h["reviewed"]))
        best = found[0]
        return best, "found by peptide search" + ("" if same_species(org, best["organism"]) else " (other organism)")
    # Last resort: no entry anywhere holds the peptide, so fall back to an entry found by name that is long
    # enough for the coordinates. With no peptide there is nothing better; with one, the row is a segment
    # this protein's sequence does not contain - a mutant of the NES above all, whose coordinates are still
    # the wild-type ones. Both leave nes_confirmed_by_peptide at 0, and the two cases are named apart so a
    # wrong protein can be told from a mutated peptide.
    if co:
        for h in by_name:
            if co[1] <= len(h["seq"]):
                return h, ("coordinates fit (peptide not found)" if pep
                           else "coordinates fit (no peptide to confirm)")
    return None, "no UniProt match"


# ------------------------------------------------------------------ features

# The ScheMatiQ columns copied into the table as they are. Everything about the NES comes from here; UniProt
# gives only the protein and its sequence. The label's own columns (NESdb class, verdict, CRM1 evidence,
# test outcomes) are not copied: they would give the label away.
SCHEMATIQ_COLUMNS = [
    "Source Document", "Observation Unit", "Full Name", "Alternative Names", "Organism",
    "Nes Peptide Sequence", "Nes Coordinates", "Distance To N Terminus", "Distance To C Terminus",
    "Protein Size  Kda ", "Charged Residues Near Nes", "Phosphorylation Sites", "Nls In The Same Protein",
    "Disorder Propensity", "Secondary Structure Of Export Signal", "Crm1 Binding Affinity",
]
# Left out because whether the cell is filled, or what it says, gives the label away (leakage check,
# 2026-12-02): Nearby Nes Candidate Within 6 Residues, Evolutionary Conservation Of Nes, Similarity To Other
# Ness, Nes Class, Other Residues Important For Export, Nes Buried In Protein Structure. Observation Unit is
# kept only to identify the row: its wording ("putative", "candidate") gives the label away, so it is never a
# feature.


def features(row: pd.Series, cache: Cache, online: bool) -> dict:
    """UniProt: the protein (accession) and its sequence, nothing else. The NES peptide, its start, end and
    length are read from the ScheMatiQ cells."""
    out = {}
    rec, how = find_protein(row, cache, online)
    out["uniprot_accession"] = rec["acc"] if rec else ""
    out["uniprot_match"] = how
    out["protein_sequence"] = rec["seq"] if rec else ""
    pep, co = peptide_of(row), coords_of(row)
    out["nes_peptide"] = pep
    if co:
        out["nes_start"], out["nes_end"] = co
    if pep:
        out["nes_length"] = len(pep)
    elif co:
        out["nes_length"] = co[1] - co[0] + 1
    if rec:
        pos = place_in_sequence(pep, co, rec["seq"])
        if pos:
            s, e, how = pos
            out["dist_to_n_terminus"] = s           # residues before the NES
            out["dist_to_c_terminus"] = len(rec["seq"]) - e   # residues after it
            out["distance_from"] = how
    return out


def place_in_sequence(pep: str, co: tuple[int, int] | None, seq: str) -> tuple[int, int, str] | None:
    """0-based [start, end) of the ScheMatiQ NES in the protein sequence: where its peptide sits (the copy
    nearest the ScheMatiQ coordinates when it occurs twice), the closest stretch when the peptide differs in
    a few residues, else the ScheMatiQ coordinates when they fit the sequence."""
    if pep:
        starts = [m.start() for m in re.finditer(f"(?={pep})", seq)]
        if starts:
            s = min(starts, key=lambda x: abs(x - (co[0] - 1))) if co else starts[0]
            return s, s + len(pep), "peptide in sequence"
        hit = best_hit(pep, seq)
        if hit:
            return hit[0], hit[1], f"peptide in sequence with {hit[2]} differences"
    # The peptide is not in the sequence, or differs too much for best_hit (which allows only
    # max(2, len/5) edits). A mutant of the NES is the case that matters: an alanine scan replacing
    # every hydrophobic residue is far past that tolerance, yet the paper's coordinates are the
    # wild-type ones and place it exactly. Without this the row gets no distances to the termini, and
    # embed_nes_esm.py then leaves its context vector NaN without saying so.
    if co and co[1] <= len(seq):
        return co[0] - 1, co[1], "coordinates" + (" (peptide not found)" if pep else " (no peptide)")
    return None


# ------------------------------------------------------------------ homology clusters (MMseqs2)

def find_mmseqs(given: str | None) -> str | None:
    """Path to the mmseqs executable: the one given, else mmseqs on PATH. For the Windows build's
    mmseqs.bat, its bin\\mmseqs.exe is used: the .bat always exits 0, so a failure would go unnoticed."""
    path = given if given and (Path(given).exists() or shutil.which(given)) else None
    if not given:
        path = shutil.which("mmseqs") or shutil.which("mmseqs.bat")
    if path and path.lower().endswith(".bat"):
        exe = Path(path).parent / "bin" / "mmseqs.exe"
        if exe.exists():
            return str(exe)
    return path


def parse_cluster_tsv(text: str) -> dict[str, str]:
    """MMseqs2 *_cluster.tsv (representative <tab> member per line) -> {member: representative}."""
    out = {}
    for line in text.splitlines():
        parts = line.strip().split("\t")
        if len(parts) == 2:
            out[parts[1]] = parts[0]
    return out


def cluster_proteins(seqs: dict[str, str], mmseqs: str, min_id: float, cov: float) -> dict[str, str]:
    """Cluster whole protein sequences by similarity: {accession: accession of the cluster's representative}.
    Homologs (orthologs, paralogs) land in one cluster, so a split by cluster keeps a protein family on one
    side of train / validation."""
    # createdb / cluster / createtsv rather than easy-cluster: easy-cluster's last step (result2flat, which
    # only writes the representatives' FASTA) crashes in the Windows build. Run inside the temp folder with
    # relative names, so spaces in paths do not reach the tool.
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "proteins.fasta").write_text("".join(f">{acc}\n{seq}\n" for acc, seq in seqs.items()),
                                               encoding="ascii")
        # --shuffle 0: createdb's shuffle allocates a large write buffer and fails with "Cannot allocate
        # buffer for DBWriter" when free memory is short; the order it changes does not affect the clusters.
        steps = [["createdb", "proteins.fasta", "db", "--shuffle", "0"],
                 ["cluster", "db", "clu", "work", "--min-seq-id", str(min_id), "-c", str(cov), "--cov-mode", "0"],
                 ["createtsv", "db", "db", "clu", "clu.tsv"]]
        # Few threads: mmseqs allocates a write buffer per thread, and with every core it can fail with
        # "Cannot allocate buffer for DBWriter" when memory is short. A few hundred proteins need no more.
        for step in steps:
            subprocess.run([mmseqs, *step, "--threads", "2", "-v", "1"], cwd=tmp, check=True,
                           capture_output=True, text=True)
        return parse_cluster_tsv(Path(tmp, "clu.tsv").read_text(encoding="ascii"))


def add_clusters(res: pd.DataFrame, cache: Cache, args) -> None:
    """Adds cluster_id: the MMseqs2 cluster of the row's protein, or its group_id when there is no
    clustering. Split train / validation by this column (e.g. sklearn GroupKFold(groups=cluster_id))."""
    res["cluster_id"] = res["group_id"]
    if args.no_cluster:
        return
    mmseqs = find_mmseqs(args.mmseqs)
    if not mmseqs:
        print("\nWARNING: mmseqs not found (pass --mmseqs PATH); cluster_id = UniProt accession, so homologs "
              "from different species can still land on both sides of the split.", file=sys.stderr)
        return
    # Both caches: a protein found by peptide search is only in the "peptide" one, and leaving it out
    # kept it from MMseqs2 altogether, so its homologs could land on both sides of the split.
    seqs = {}
    for store in ("search", "peptide"):
        for recs in cache.data.get(store, {}).values():
            for r in recs:
                if r.get("acc") and r.get("seq"):
                    seqs[r["acc"]] = r["seq"]
    accs = set(res["uniprot_accession"].dropna()) - {""}
    seqs = {a: s for a, s in seqs.items() if a in accs}
    try:
        rep = cluster_proteins(seqs, mmseqs, args.cluster_min_id, args.cluster_cov)
    except (subprocess.CalledProcessError, OSError) as e:
        detail = getattr(e, "stderr", "") or str(e)
        print(f"\nWARNING: mmseqs failed, cluster_id = UniProt accession: {detail[-500:]}", file=sys.stderr)
        return
    mapped = res["uniprot_accession"].map(rep)
    res["cluster_id"] = mapped.where(mapped.notna() & (mapped != ""), res["group_id"])


NES_MIN_IDENTITY = 0.7   # two NES peptides at least this identical are one family for the split. At 0.6
# unrelated leucine-rich 10-mers chain into one group of 217 of 571 training rows; at 0.7 the largest group is
# the 8 NESs of one protein.

# Two PROTEINS sharing an ungapped stretch this long at this identity are one family for the split too.
# The three older rules compare proteins only through MMseqs and compare the NES peptides only to each
# other, which split_identity_check.py showed is not enough: human PBX1 (P40424) and its Drosophila
# ortholog Extradenticle (P40427) each got a singleton MMseqs cluster, landed on opposite sides of the
# split, and share a 95% identical 20-mer that an annotated NES sits on. Two HCV core proteins from
# different isolates (P27954, Q68865) were in different groups at 95%, and fly Cycle / mouse BMAL1 at 90%.
LOCAL_WINDOW = 20        # residues
LOCAL_IDENTITY = 0.9     # over that window, ungapped
LOCAL_MIN_ENTROPY = 2.0  # bits; below this the window is a His tag or polyQ, which matches everywhere


def add_split_groups(res: pd.DataFrame, local_window: int = LOCAL_WINDOW,
                     local_identity: float = LOCAL_IDENTITY) -> None:
    """Adds split_group, the column to split train / test by (GroupKFold(groups=split_group)): rows are joined
    when they share a protein (group_id), when their proteins are in one MMseqs2 cluster (cluster_id:
    orthologs and paralogs), when their NES peptides are similar (at least NES_MIN_IDENTITY identity over
    the longer peptide: the same NES from another paper, or the NES of an ortholog with no UniProt match),
    or when their PROTEIN SEQUENCES share an ungapped stretch of local_window residues at local_identity.
    So all NESs of one protein family, and similar NESs of different proteins, end up on the same side.

    The fourth rule exists because the first three missed real homologs: MMseqs clusters at 30% identity
    with 80% coverage, so an ortholog whose alignment does not cover enough of either protein gets a
    singleton cluster, and the peptide rule only ever compares the annotated NESs to each other. Pass
    local_window=0 to switch it off and reproduce a table built before 2026-12-13."""
    parent = list(range(len(res)))

    def find(i):
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def join(i, j):
        parent[find(i)] = find(j)

    for col in ("group_id", "cluster_id"):
        if col not in res:
            continue
        first = {}
        for i, g in enumerate(res[col].fillna("").tolist()):
            if g:
                join(i, first.setdefault(g, i))
    peps = [(i, p) for i, p in enumerate(res["nes_peptide"].fillna("").tolist()) if p]
    for x, (i, a) in enumerate(peps):
        for j, b in peps[x + 1:]:
            longer = max(len(a), len(b))
            if abs(len(a) - len(b)) > (1 - NES_MIN_IDENTITY) * longer or find(i) == find(j):
                continue
            if 1 - _edit_distance(a, b) / longer >= NES_MIN_IDENTITY:
                join(i, j)
    if local_window and "protein_sequence" in res and "uniprot_accession" in res:
        accs = res["uniprot_accession"].fillna("").tolist()
        seqs_col = res["protein_sequence"].fillna("").tolist()
        seqs: dict[str, str] = {}
        rows_of: dict[str, list[int]] = {}
        for i, (acc, seq) in enumerate(zip(accs, seqs_col)):
            if acc and seq:
                seqs.setdefault(acc, seq)
                rows_of.setdefault(acc, []).append(i)
        before = len({find(i) for i in range(len(res))})
        pairs, _ = find_local_pairs(seqs, local_window, local_identity, LOCAL_MIN_ENTROPY)
        joined = 0
        for pair in pairs:
            a, b = rows_of.get(pair["acc_a"], []), rows_of.get(pair["acc_b"], [])
            if a and b and find(a[0]) != find(b[0]):
                joined += 1
            for i in a:
                join(i, b[0])
        after = len({find(i) for i in range(len(res))})
        print(f"  local identity: {len(pairs)} protein pairs share {local_window} aa at "
              f">= {local_identity:.0%}; {joined} of them were in different groups, "
              f"{before - after} groups merged")

    roots = [find(i) for i in range(len(res))]
    names = {r: f"S{k}" for k, r in enumerate(dict.fromkeys(roots))}
    res["split_group"] = [names[r] for r in roots]


def assign_folds(res: pd.DataFrame, n_folds: int = 5, seed: int = 0) -> None:
    """Adds fold (0 .. n_folds-1) and split. Evaluation is n_folds-fold cross-validation: train on the other
    folds, score the held-out one, so every labelled row is scored exactly once as a held-out row.

    A whole split_group goes to one fold, so no protein, homolog or similar NES of a held-out row is in the
    folds it was trained on. Groups are visited in an order fixed by seed, largest first (a big group placed
    late would unbalance whatever fold it landed in), and each goes to the emptiest fold - emptiest counted
    against each fold's goal of 1s and of 0s separately, so a fold that is already heavy in positives draws
    the next 1-heavy group last. The folds end up holding about equally many rows, with about the same share
    of positives. Groups with no training row follow the same order, round robin.

    split is kept for a single held-out set, derived so the two never disagree: fold 0 is "test", the rest
    "train"."""
    rng = np.random.default_rng(seed)
    groups = list(dict.fromkeys(res["split_group"].tolist()))
    order = [groups[k] for k in rng.permutation(len(groups))]
    train_rows = res["use_for_training"].astype(str).eq("True")
    lab = res["label"].astype(str)
    pos = res[train_rows & lab.eq("1")].groupby("split_group").size()
    neg = res[train_rows & lab.eq("0")].groupby("split_group").size()
    # largest first, ties in the seeded order
    rank = {g: k for k, g in enumerate(order)}
    order.sort(key=lambda g: (-(int(pos.get(g, 0)) + int(neg.get(g, 0))), rank[g]))

    got1 = [0] * n_folds
    got0 = [0] * n_folds
    # each fold's share of the 1s and of the 0s; max(…, 1) only so an all-one-label table cannot divide by 0
    goal1, goal0 = max(pos.sum() / n_folds, 1), max(neg.sum() / n_folds, 1)
    fold = {}
    spare = 0
    for g in order:
        a, b = int(pos.get(g, 0)), int(neg.get(g, 0))
        if a + b == 0:
            fold[g] = spare % n_folds
            spare += 1
            continue
        # the emptiest fold once this group is added, each label counted against its own goal: an empty fold
        # must win over one already at its goal, so this is a deficit, never a distance from the goal
        best = min(range(n_folds),
                   key=lambda k: ((got1[k] + a) / goal1 + (got0[k] + b) / goal0, k))
        fold[g] = best
        got1[best] += a
        got0[best] += b
    res["fold"] = res["split_group"].map(fold).astype(int)
    res["split"] = np.where(res["fold"].values == 0, "test", "train")


def dedupe(df: pd.DataFrame) -> pd.DataFrame:
    """One training row per (protein, NES).

    - Same NES with opposite labels: none of its rows is used.
    - Segments of one protein that share OVERLAP residues and have the same label are one NES with
      boundaries from different papers: only the first is used.
    - Of two overlapping segments with opposite labels, a negative that is the positive NES with residues
      substituted is dropped: it is that NES mutated, not another one (same_nes_mutated).
    - Other overlapping segments with opposite labels are kept (a core that fails inside a longer segment
      that works is a real hard negative) and flagged in overlaps_opposite_label.
    - Segments shorter than MIN_NES_LEN or longer than MAX_NES_LEN are used, and flagged in
      length_outside_8_25: their features depend on how the paper drew the boundaries.
    """
    labeled = df["label"].isin(["0", "1"])
    located = df["nes_peptide"].fillna("").ne("")
    length = pd.to_numeric(df.get("nes_length"), errors="coerce")
    df["use_for_training"] = labeled & located
    df["training_note"] = ""
    df.loc[labeled & ~located, "training_note"] = "no NES peptide in ScheMatiQ"
    # Kept, only flagged: most such rows are real tested segments, a short hydrophobic core (Ataxin-3
    # LNSLLT failed in Rev(1.4)-GFP) or a 26-42 residue fragment on a reporter; a few are a mutated range.
    df["length_outside_8_25"] = ((length < MIN_NES_LEN) | (length > MAX_NES_LEN)).astype(int)

    # Of two rows for one NES, the one placed by its peptide is kept over one placed by coordinates alone.
    confirmed = df["nes_confirmed_by_peptide"] if "nes_confirmed_by_peptide" in df else pd.Series(1, index=df.index)
    priority = sorted(df.index, key=lambda i: (-int(confirmed[i]), i))

    # group_id, not the accession: rows with no UniProt match share an empty accession
    group = df["group_id"] if "group_id" in df else df["uniprot_accession"]
    key = group.fillna("") + ":" + df["nes_peptide"].fillna("")
    lab = df.loc[[i for i in priority if df.at[i, "use_for_training"]]]
    for k, g in lab.groupby(key[lab.index], sort=False):
        if g["label"].nunique() > 1:
            df.loc[g.index, "use_for_training"] = False
            df.loc[g.index, "training_note"] = "conflicting labels for the same NES"
        elif len(g) > 1:
            df.loc[g.index[1:], "use_for_training"] = False
            df.loc[g.index[1:], "training_note"] = f"duplicate of row {g.index[0]}"

    df["overlaps_opposite_label"] = 0
    # Where the NES sits in the protein sequence, which a row can have without ScheMatiQ coordinates
    # (dist_to_n_terminus is counted from the peptide's place in the sequence); else its coordinates.
    def num(col):
        return pd.to_numeric(df[col], errors="coerce") if col in df \
            else pd.Series(float("nan"), index=df.index)

    # Where place_in_sequence put the NES, read back from both distances, so the span is the one that was
    # actually placed: best_hit can match a stretch of another length, and a row placed by its coordinates
    # has no peptide to measure. Falls back to the ScheMatiQ coordinates when there are no distances.
    prot_len = df["protein_sequence"].fillna("").str.len() if "protein_sequence" in df \
        else pd.Series(0, index=df.index)
    start = (num("dist_to_n_terminus") + 1).fillna(num("nes_start"))
    end = (prot_len - num("dist_to_c_terminus")).where(prot_len > 0).fillna(num("nes_end"))
    placed = [i for i in priority if df.at[i, "use_for_training"] and pd.notna(start[i]) and pd.notna(end[i])]
    for acc, g in df.loc[placed].groupby(group[placed], sort=False):
        idx = list(g.index)
        for i, a in enumerate(idx):
            for b in idx[i + 1:]:
                if not df.at[a, "use_for_training"] or not df.at[b, "use_for_training"]:
                    continue
                if min(end[a], end[b]) - max(start[a], start[b]) < OVERLAP:
                    continue
                if df.at[a, "label"] == df.at[b, "label"]:
                    df.at[b, "use_for_training"] = False
                    df.at[b, "training_note"] = f"overlaps row {a} with the same label"
                elif same_nes_mutated(df.at[a, "nes_peptide"], df.at[b, "nes_peptide"]):
                    # The mutated copy of an NES that works is the same NES, not a second, negative one:
                    # the mutation experiment is what proves the positive. Only the positive row is used.
                    neg = a if df.at[a, "label"] == "0" else b
                    df.at[neg, "use_for_training"] = False
                    df.at[neg, "training_note"] = (
                        f"the NES of row {b if neg == a else a} with a mutation, not another NES")
                else:
                    df.at[a, "overlaps_opposite_label"] = df.at[b, "overlaps_opposite_label"] = 1
    return df


# The columns every label and every NES feature is read from, in the spelling the ScheMatiQ export uses
# (its headers are title-cased: "NESdb Classification" arrives as "Nesdb Classification").
REQUIRED_COLUMNS = [
    "Nesdb Classification", "Nes Verdict", "Crm1 Dependence Of This Nes",
    "Experimental Evidence For Crm1 Mediated Export", "Nes Peptide Sequence", "Nes Coordinates",
    "Full Name", "Organism", "Source Of Nes Boundaries",
]


def require_columns(df: pd.DataFrame) -> None:
    """Stop when a column the labels come from is missing. Without this the export renaming or
    re-casing one header makes every row unlabelled and the run still writes a table, with no training
    rows and no error."""
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        sys.exit(f"The table is missing {len(missing)} column(s) the labels are read from: "
                 f"{', '.join(missing)}\nIt has: {', '.join(df.columns)}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="ScheMatiQ NES table (CSV)")
    ap.add_argument("--out", type=Path, help="output CSV (default: <input>_predictor.csv)")
    ap.add_argument("--offline", action="store_true", help="use only the cache, no UniProt requests")
    ap.add_argument("--limit", type=int, help="only the first N rows (for a quick test)")
    ap.add_argument("--mmseqs", help="path to the mmseqs executable (default: mmseqs on PATH)")
    ap.add_argument("--cluster-min-id", type=float, default=0.3, help="MMseqs2 --min-seq-id (default 0.3)")
    ap.add_argument("--cluster-cov", type=float, default=0.8, help="MMseqs2 -c coverage (default 0.8)")
    ap.add_argument("--no-cluster", action="store_true", help="skip MMseqs2; cluster_id = UniProt accession")
    ap.add_argument("--local-window", type=int, default=LOCAL_WINDOW, metavar="N",
                    help=f"join two proteins into one split group when they share an ungapped stretch of "
                         f"N residues at --local-identity (default {LOCAL_WINDOW}; 0 switches the rule "
                         f"off and reproduces a table built before 2026-12-13)")
    ap.add_argument("--local-identity", type=float, default=LOCAL_IDENTITY, metavar="F",
                    help=f"the identity that stretch needs (default {LOCAL_IDENTITY})")
    ap.add_argument("--folds", type=int, default=5, help="cross-validation folds (default 5)")
    ap.add_argument("--seed", type=int, default=0, help="seed of the fold assignment (default 0)")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    require_columns(df)
    if args.limit:
        df = df.head(args.limit)
    out_path = args.out or args.table.with_name(args.table.stem + "_predictor.csv")
    cache = Cache(args.table.with_name("nes_predictor_cache.json"))

    labels = df.apply(label_row, axis=1, result_type="expand")
    df["label"], df["label_group"] = labels[0], labels[1]

    rows = []
    for i, row in df.iterrows():
        if i % 50 == 0:
            print(f"row {i}/{len(df)}", flush=True)
        rows.append(features(row, cache, not args.offline))
    cache.save(force=True)
    feat = pd.DataFrame(rows, index=df.index)

    keep = [c for c in SCHEMATIQ_COLUMNS if c in df.columns]
    res = pd.concat([df[keep + ["label", "label_group"]], feat], axis=1)
    res["missing_nes_peptide"] = res["nes_peptide"].fillna("").eq("").astype(int)
    # 1 = the UniProt entry was confirmed by the row's peptide; 0 = taken by name and coordinates alone
    res["nes_confirmed_by_peptide"] = res["uniprot_match"].fillna("").str.contains("peptide").astype(int)
    res["group_id"] = res["uniprot_accession"].where(res["uniprot_accession"].fillna("") != "", res["Full Name"])
    res = dedupe(res)
    add_clusters(res, cache, args)
    add_split_groups(res, args.local_window, args.local_identity)
    assign_folds(res, args.folds, args.seed)
    res.to_csv(out_path, index=False, encoding="utf-8-sig")

    print(f"\nWrote {out_path}  ({len(res)} rows)")
    print(res["label_group"].value_counts().to_string())
    t = res[res["use_for_training"]]
    print(f"\nTraining rows: {len(t)}  (1: {(t.label == '1').sum()}, 0: {(t.label == '0').sum()}), "
          f"proteins: {t['group_id'].nunique()}, homology clusters: {t['cluster_id'].nunique()}, "
          f"split groups: {t['split_group'].nunique()}")
    largest = t["split_group"].value_counts()
    if len(largest):
        print(f"largest split group: {largest.iloc[0]} training rows ({largest.iloc[0] / len(t):.0%})")
    for k in sorted(t["fold"].unique()):
        part = t[t["fold"] == k]
        share = (part.label == "1").mean() if len(part) else float("nan")
        print(f"  fold {k}: {len(part)} rows (1: {(part.label == '1').sum()}, "
              f"0: {(part.label == '0').sum()}, share of 1s {share:.0%}), "
              f"proteins: {part['group_id'].nunique()}, split groups: {part['split_group'].nunique()}")
    print(res["uniprot_match"].value_counts().to_string())
    print("\nMissing rate in training rows, by label (should be close between 0 and 1):")
    for col in [c for c in res.columns if c.startswith("missing_")]:
        # missing_nes_peptide is 0 for every training row by construction (use_for_training needs a
        # peptide), so printing it says nothing; only columns that actually vary are informative.
        if t[col].nunique() < 2:
            print(f"  {col:32s} constant in training rows, nothing to compare")
            continue
        print(f"  {col:32s} 0: {t[t.label == '0'][col].mean():.0%}   1: {t[t.label == '1'][col].mean():.0%}")


if __name__ == "__main__":
    main()
