"""Compare a ScheMatiQ NES table with NESdb using regular expressions only - no Gemini calls.

Runs the same pipeline as compare_with_nesdb_v2.py (NESdb loading, row-to-NES matching, UniProt check,
per-NES and per-signal reports, precision/recall), but the free-text columns that v2 hands to Gemini are
scored by rules built from the values NESdb and the extraction actually use:

  * evidence             NESdb records a closed list of evidence kinds (LMB sensitive, binds CRM1, mislocalized
                         in xpo1 mutants, reporter activity with CRM1 co-expression, competition with other CRM1
                         cargos, permeabilized-cell assay, KPT sensitive). Both sides are reduced to the kinds
                         they state - in the vocabulary or in prose ("retained in the nucleus by leptomycin B",
                         "co-immunoprecipitates with CRM1") - and match when they share one. A clause that
                         negates ("no CRM1 binding was detected", "LMB insensitive", "CRM1-independent") states none.
  * secondary structure  helix / strand / loop-turn-coil / disordered / extended; match when they share one.
  * other residues       residue numbers ("S89", "Ser 392", "H46R"), ranges ("516-646") and NESdb's
                         "418 PEPTIDE 492" regions; match when a residue or range overlaps.
  * organism             species by binomial or common name (human, murine, baker's yeast...), from NESdb's own
                         list; viruses by name with type numbers and known synonyms normalised.
  * alternative names    v2's name rules, plus species prefixes (hMLH1, mBmal1), yeast "p" suffixes (Gln3p),
                         names in brackets and gene symbols inside NESdb's run-together names - against NESdb's
                         names and the protein's UniProt names (protein and gene names and synonyms, fetched once
                         by NESdb's accession into uniprot_names.json next to the NESdb cache; --no-uniprot-fetch
                         uses only what is cached). A symbol inside a relation to another protein ("Homologous to
                         SIR2") or another family member (Akt3 for Akt1) does not match.
  * mutations            v2's notations, plus "LL779/781AA", "LSL289ASA", "368A/370A", "Leu-19/21-Ala", prose
                         ("leucines at positions 83, 87 and 91 to alanine") and NESdb's "82 LLM 84 mutated to A";
                         match on a shared (position, new residue). Deletions match only the same deleted residues,
                         however written: "Δ336-345", "del377-391", "deletion of residues 85-95", "136-146aaDel",
                         "336 LHGTMRPLSL 345 by Deletion", "L1035del/K1036del" = "T1035 by Deletion/V1036 by Deletion".

  * NES columns          stricter than v2 (which takes any 8 identical residues in a row, or any overlapping range):
                         a peptide is aligned residue by residue on NESdb's NES and every aligned residue must be
                         identical (--nes-identity 0.9 allows one in ten to differ), over at least 8 aligned
                         residues (or the whole shorter one; a shifted boundary is fine), and, when NESdb has the protein
                         sequence, must sit at NESdb's position in it. A cell with a peptide is judged by the
                         peptide only, so right coordinates don't rescue a wrong peptide. A range alone matches
                         when at least half of it lies on the NES ("438-447" in "321-504", not "112-172" for 149-158).

Which NES a row is about, the protein sequence, UniProt IDs and PMIDs keep v2's rules.

Writes, into a "regex" folder next to the CSV (or to --out-dir):
  <name>_vs_nesdb.csv             the table + per-row "NES Match" and "Recovered" columns
                                  and a footer row with how many values each column recovered
  <name>_vs_nesdb_per_nes.csv     per NES ID: how many NESdb fields any row recovered
  <name>_vs_nesdb_per_signal.csv  per paper and NESdb signal: found by sequence / location / missed
  <name>_vs_nesdb_cells.csv       every compared cell, side by side with NESdb
  <name>_vs_nesdb_precision_recall.csv  per column: precision and recall over the cells NESdb has a value
                                  for (an empty cell counts only against recall); per NES: precision per row
                                  giving an NES, recall per NESdb NES
  <name>_vs_nesdb_summary.csv     the printed summary, with a note on how each number was reached

NESdb pages are scraped once and cached in --cache.

This file is compare_with_nesdb_v2.py and compare_with_nesdb_regex.py in one, with v2's Gemini judge left out.

Usage (from the repo root):
    .venv\Scripts\python.exe backend\scripts\compare_with_nesdb_regex_merged.py <export.csv>
        [--nes-identity 0.9] [--name-col "Full Name"] [--map "CSV column=field" ...] [--skip "CSV column" ...]
        [--docs-dir <project documents folder>] [--score-external] [--include-uncited] [--include-doubt] [--refresh]
        [--no-uniprot-fetch]

--docs-dir is the project's documents folder (backend/data/<session id>/documents): every
paper in it is checked, including papers that produced no rows.

Fields for --map: name, alt_names, organism, uniprot, evidence, mutations,
mutations_export, mutations_crm1, signals, secondary_structure, other_residues,
sequence, pmids.
"""

import argparse
import csv
import html
import json
import re
import statistics
import sys
import time
from collections import Counter, defaultdict
from difflib import SequenceMatcher
from pathlib import Path
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

BASE_URL = "http://prodata.swmed.edu/LRNes/IndexFiles/"
PAGES = {"good": "namesGood.php", "doubt": "namesDoubt.php"}
HEADERS = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/124.0 Safari/537.36"}
DEFAULT_CACHE = Path.home() / "Downloads" / "NES" / "nesdb_entries.json"

ID_COLUMNS = {"doc name", "row name", "observation unit", "unit name", "source document"}
NO_VALUE = {"", "unknown", "undetermined", "none", "n/a", "na", "-", "not reported", "not mentioned", "not specified", "null"}
HEAD_TO_FIELD = {
    "alternative names": "alt_names",
    "organism": "organism",
    "experimental evidence for crm1-mediated export": "evidence",
    "mutations that affect nuclear export": "mutations_export",
    "mutations that affect crm1 binding": "mutations_crm1",
    "functional export signals": "signals",
    "secondary structure of export signal": "secondary_structure",
    "other residues important for export": "other_residues",
}
# Header keyword rules, checked in order: the first rule whose keywords all appear wins.
HEADER_RULES = [
    (("uniprot",), "uniprot"), (("accession",), "uniprot"),
    (("organism",), "organism"), (("species",), "organism"),
    (("alternative",), "alt_names"), (("alias",), "alt_names"), (("synonym",), "alt_names"),
    (("gene",), "alt_names"), (("short", "name"), "alt_names"), (("abbrev",), "alt_names"),
    (("mutation", "crm1"), "mutations_crm1"), (("mutation", "binding"), "mutations_crm1"),
    (("mutation",), "mutations"), (("mutant",), "mutations"),
    (("secondary",), "secondary_structure"), (("helix",), "secondary_structure"),
    (("other", "residue"), "other_residues"), (("contact",), "other_residues"),
    (("full", "sequence"), "sequence"), (("protein", "sequence"), "sequence"), (("coordinat",), "signals"),
    (("nes", "sequence"), "signals"), (("export", "signal"), "signals"), (("nes", "motif"), "signals"),
    (("nes", "position"), "signals"), (("evidence",), "evidence"),
    (("pmid",), "pmids"), (("pubmed",), "pmids"),
]
# Columns named exactly like an NESdb field (as ScheMatiQ exports a schema seeded from NESdb).
EXACT_HEADERS = {"alternative names": "alt_names", "sequence": "sequence", "uniprot": "uniprot",
                 **{" ".join(re.sub(r"[^a-z0-9]+", " ", h).split()): f for h, f in HEAD_TO_FIELD.items()}}
GREEK = {"α": "alpha", "β": "beta", "γ": "gamma", "δ": "delta", "ε": "epsilon", "κ": "kappa", "λ": "lambda", "μ": "mu", "σ": "sigma"}
STOPWORDS = {"the", "a", "an", "of", "and", "or", "in", "to", "with", "by", "for", "is", "was", "on", "at", "as", "protein"}
THREE_LETTER = {"ala": "A", "arg": "R", "asn": "N", "asp": "D", "cys": "C", "gln": "Q", "glu": "E", "gly": "G",
                "his": "H", "ile": "I", "leu": "L", "lys": "K", "met": "M", "phe": "F", "pro": "P", "ser": "S",
                "thr": "T", "trp": "W", "tyr": "Y", "val": "V"}
_AA3 = "|".join(THREE_LETTER)
# Leu308Ala, Leu-544 to Ala, L619-A, L300->R, L172A
MUTATION3_RE = re.compile(rf"\b({_AA3})[\s\-]?(\d{{1,4}})\s*(?:to|->|→|>|-)?\s*({_AA3})\b", re.I)
MUTATION_RE = re.compile(r"\b([A-Z])-?(\d{1,4})\s*(?:->|→|>|-)?\s*([A-Z])\b")
# L348/352A, L348,352A and 14,16L->A: one substitution applied at several positions
# (?<![\d/,]): a list is read from its first number only, not again from each later one (quadratic on long lists).
MUTATION_LIST_RE = re.compile(
    r"\b([A-Z])?(?<![\d/,])(\d{1,4}(?:\s*[/,]\s*\d{1,4})+)\s*([A-Z])?\s*(?:->|→|>|to)?\s*([A-Z])\b")
ORGANISM_ADJECTIVES = {"canine": "dog", "murine": "mouse", "porcine": "pig", "equine": "horse",
                       "feline": "cat", "ovine": "sheep", "simian": "monkey"}
GENERIC_NAME_WORDS = {"kinase", "factor", "receptor", "domain", "subunit", "homolog", "transcription factor",
                      "protein kinase", "nes", "complex", "enzyme", "helicase", "phosphatase"}
GENERIC_ORGANISM_WORDS = {"virus", "cells", "cell", "strain", "mammal", "mammalian", "in vitro", "yeast cells"}
# Whole numbers only, so a PMID or a longer number is not read as part of a residue range.
RANGE_RE = re.compile(r"(?<!\d)(\d{1,4})\s*(?:-|–|—|to|\.\.)\s*(\d{1,4})(?!\d)")
UNIPROT_RE = re.compile(r"\b([OPQ][0-9][A-Z0-9]{3}[0-9]|[A-NR-Z][0-9](?:[A-Z][A-Z0-9]{2}[0-9]){1,2})\b")
# NESdb fields that describe one NES rather than the protein: not comparable for a row about another NES.
SIGNAL_FIELDS = {"signals", "secondary_structure", "other_residues", "mutations", "mutations_export", "mutations_crm1"}
# NESdb takes these from UniProt, not from the paper.
EXTERNAL_FIELDS = {"sequence", "uniprot"}
SOURCE_RE = re.compile(r"(.*)_(\d{5,9})_full")


# ---------------------------------------------------------------- NESdb scraping

def parse_details(page_html: str) -> dict:
    soup = BeautifulSoup(page_html, "html.parser")
    entry: dict = {"pmids": sorted(set(re.findall(r"list_uids=(\d+)", page_html)))}
    for head in soup.select("div.head"):
        content = head.find_next_sibling("div", class_="content")
        if content is None:
            continue
        key = " ".join(head.get_text(" ", strip=True).split()).lower()
        if key == "full name":
            link = content.find("a", class_="swiss")
            entry["uniprot"] = link["href"].strip().rstrip("/").split("/")[-1] if link else ""
        if key == "sequence":
            fasta = content.find("pre", id="toggleFasta")
            entry["sequence"] = "".join(fasta.get_text().splitlines()[1:]).strip() if fasta else ""
            continue
        for ref in content.select("sup:has(a.ref)"):
            ref.decompose()
        for note in content.select("div.notes"):
            note.decompose()
        if key == "functional export signals":
            entry["signals"] = [
                {"start": int(s), "seq": seq, "end": int(e)}
                for s, seq, e in re.findall(r"<sup>(\d+)</sup>\s*([A-Za-z]+)\s*<sup>(\d+)</sup>", str(content))
            ]
        text = content.get_text(" ", strip=True).replace("\xa0", " ")
        text = re.sub(r"\s*UniProt\s*$", "", " ".join(text.split()))
        if key == "full name":
            entry["full_name"] = text
        elif key in HEAD_TO_FIELD:
            entry[HEAD_TO_FIELD[key] + ("_text" if key == "functional export signals" else "")] = text
    return entry


def scrape_nesdb(include_doubt: bool) -> list[dict]:
    entries = []
    for kind in ["good", "doubt"] if include_doubt else ["good"]:
        soup = BeautifulSoup(requests.get(urljoin(BASE_URL, PAGES[kind]), headers=HEADERS, timeout=60).text, "html.parser")
        rows = {}
        for tr in soup.select("tr"):
            link = tr.select_one("td:nth-of-type(1) a")
            if link and "details.php" in link.get("href", ""):
                rows.setdefault(urljoin(BASE_URL, link["href"]), html.unescape(link.get_text(strip=True)))
        print(f"NESdb {kind}: {len(rows)} entries")
        for n, (url, name) in enumerate(rows.items(), 1):
            for attempt in range(3):
                try:
                    page = requests.get(url, headers=HEADERS, timeout=60).text
                    break
                except requests.RequestException as e:
                    if attempt == 2:
                        print(f"  skipped {url}: {e}")
                        page = None
                    time.sleep(2)
            if page is not None:
                entry = parse_details(page)
                entry.update(nes_id=url.split("=")[-1], name=name, set=kind, url=url)
                entries.append(entry)
            if n % 50 == 0:
                print(f"  {n}/{len(rows)}")
            time.sleep(0.2)
    return entries


def load_nesdb(cache: Path, include_doubt: bool, refresh: bool) -> list[dict]:
    if cache.exists() and not refresh:
        entries = json.loads(cache.read_text(encoding="utf-8"))
        if include_doubt and not any(e["set"] == "doubt" for e in entries):
            print("Cache has no 'in doubt' entries - re-scraping (or drop --include-doubt)")
        else:
            return [e for e in entries if include_doubt or e["set"] == "good"]
    entries = scrape_nesdb(include_doubt)
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps(entries, indent=1, ensure_ascii=False), encoding="utf-8")
    print(f"Cached {len(entries)} NESdb entries in {cache}")
    return entries


# ---------------------------------------------------------------- normalising

def norm(text) -> str:
    text = html.unescape(str(text or "")).lower()
    for g, word in GREEK.items():
        text = text.replace(g, f" {word} ")
    return " ".join(re.sub(r"[^a-z0-9]+", " ", text).split())


def has_value(value) -> bool:
    n = norm(value)  # "unknown (NES not included in PDB)" records nothing to recover either
    return n not in NO_VALUE and not n.startswith("unknown ")


def entry_names(entry: dict) -> list[str]:
    names = [entry.get("full_name", ""), entry.get("name", "")]
    names += re.split(r"[,;]", entry.get("alt_names", ""))
    return [n for n in (norm(x) for x in names) if n and n not in NO_VALUE]


def name_score(csv_name: str, entry: dict) -> float:
    target = norm(csv_name)
    if not target:
        return 0.0
    best = 0.0
    for n in entry_names(entry):
        if n == target:
            return 1.0
        best = max(best, SequenceMatcher(None, target, n).ratio())
    return best


# ---------------------------------------------------------------- comparators
# Each returns (truth_text, result) where result is True/False, or None when NESdb has no value.

def organism_text(text) -> str:
    v = norm(text)
    v = re.sub(r"\btype (\d)", r"\1", v)  # "herpes simplex virus type 1" = "... virus 1"
    return ORGANISM_ADJECTIVES.get(v, v)


def base_cmp_organism(value, entry, args):
    """v2's organism rule; cmp_organism below adds species and virus names to it."""
    truth = entry.get("organism", "")
    if not has_value(truth):
        return truth, None
    parts = [p for p in (organism_text(x) for x in re.split(r"[()]", truth)) if p]
    v = organism_text(value)
    # The value may itself be "Name (abbrev)" or "Mouse / Human"; any substantial piece may carry the species.
    pieces = [v] + [p for p in (organism_text(x) for x in re.split(r"[()/,;]", value))
                    if len(p) >= 4 and p not in GENERIC_ORGANISM_WORDS]
    return truth, bool(v) and any(p in q or q in p for p in parts for q in pieces)


def compact_name(text) -> set[str]:
    """Spelling variants of a name with spaces dropped: Greek letters as words and as letters (IκBα = IkBa)."""
    raw = html.unescape(str(text or "")).lower()
    short = raw
    for g, word in GREEK.items():
        short = short.replace(g, word[0])
    return {re.sub(r"[^a-z0-9]+", "", norm(raw)), re.sub(r"[^a-z0-9]+", "", short)}


def cmp_names(value, entry, args):
    truth = "; ".join([entry.get("name", ""), entry.get("alt_names", "")]).strip("; ")
    raw_names = [entry.get("full_name", "")] + re.split(r"[,;/]", f"{entry.get('name', '')};{entry.get('alt_names', '')}")
    names = [n for n in raw_names if norm(n) and norm(n) not in NO_VALUE]
    variants = set().union(*(compact_name(n) for n in names)) if names else set()
    # NESdb runs several alternative names together ("Protein kinase B (PKB) Protein kinase B alpha ..."),
    # so a CSV name also counts when it appears as a whole phrase inside one of them - a single word only
    # when the rest of that name is generic ("APC" in "APC Protein"), so "ERK" does not match "ERK kinase 1".
    padded = [f" {norm(n)} " for n in names]
    generic = STOPWORDS | GENERIC_NAME_WORDS | {"protein", "transcription"}
    items = [x for x in re.split(r"[,;/|]", value) if norm(x)] + [value]
    for item in items:
        n = norm(item)
        if n in NO_VALUE or n in STOPWORDS or n in GENERIC_NAME_WORDS:
            continue
        if compact_name(item) & variants:
            return truth, True
        if " " in n and any(f" {n} " in p for p in padded):
            return truth, True
        if len(n) >= 3 and any(f" {n} " in p and set(p.replace(f" {n} ", " ", 1).split()) <= generic for p in padded):
            return truth, True
        # "Mek1 kinase" vs "MEK1": a one-word NESdb name inside the CSV name.
        if any(len(m) >= 3 and " " not in m and f" {m} " in f" {n} " for m in (norm(x) for x in names)):
            return truth, True
    return truth, False


def v2_mutation_set(text: str) -> set[tuple[str, str]]:
    """(position, new residue) of each substitution in any common notation. The original residue is left out
    so that a residue NESdb or the paper names differently at the same position still counts."""
    text = text or ""
    found = {(pos, THREE_LETTER[new.lower()]) for _, pos, new in MUTATION3_RE.findall(text)}
    found |= {(pos, new) for _, pos, new in MUTATION_RE.findall(text)}
    for _, positions, _, new in MUTATION_LIST_RE.findall(text):
        found |= {(pos, new) for pos in re.findall(r"\d+", positions)}
    return found


AMINO_ACIDS = frozenset("ACDEFGHIKLMNPQRSTVWY")
# Greek letters spelled out in a mixed-case word mark a protein name ("STRADalpha", "TFIIAalpha").
NAME_PART_RE = re.compile(r"alpha|beta|gamma|delta|kappa|sigma")
# An upper-case word this long is a sequence, read in pieces around a stray letter ("...LDDEGGOVSYPSM").
LONG_SEQUENCE = 15


def find_peptides(value: str) -> list[str]:
    """The peptides written in a value, upper case. A peptide is a whole word of 6+ letters, every one an amino-acid
    letter - never part of a longer word, except a long upper-case sequence with a stray letter. Lower case marks an
    ordinary word, so a lower-case or capitalised word ("signal", "terminal", "Mediates") is not a peptide; a
    mixed-case word counts when at least 5 of its letters, and a third of them, are upper case, as papers write
    non-consensus residues in lower case ("LDtLLdsLsL", "MtLgmIwtIiLr"), but not names like "RanGTP", "NetNES",
    "STRADalpha" or a plural like "HNSCCs"."""
    found = []
    for word in re.findall(r"[A-Za-z]{6,}", value):
        if not set(word.upper()) <= AMINO_ACIDS:
            if word.isupper() and len(word) >= LONG_SEQUENCE:  # a sequence with a typo or an X, not an acronym
                found += re.findall(r"[ACDEFGHIKLMNPQRSTVWY]{6,}", word)
            continue
        upper = sum(c.isupper() for c in word)
        if upper < len(word) and (NAME_PART_RE.search(word) or (upper == len(word) - 1 and word.endswith("s"))):
            continue
        if upper == len(word) or (upper >= 5 and 3 * upper >= len(word)):
            found.append(word.upper())
    return found


def residues(value: str) -> str:
    """The value as one run of residues when it is nothing but a peptide - spaced ("L V V L"), numbered
    ("L165AGKM169SNLVL174"), starred or in three-letter code ("Cys-Gly-Gln") - else ''."""
    words = re.findall(r"[A-Za-z]+", value)
    if words and re.fullmatch(rf"(?:(?:{_AA3})[\s\-]*)+", value.strip(), re.I):
        return "".join(THREE_LETTER[w.lower()] for w in re.findall(_AA3, value, re.I))
    compact = re.sub(r"[\s\-\*\d]+", "", value)
    return compact if len(compact) >= 5 and re.fullmatch(r"[ACDEFGHIKLMNPQRSTVWY]+", compact) else ""


def cmp_mutations(fields):
    def compare(value, entry, args):
        truth = ", ".join(dict.fromkeys(entry.get(f, "") for f in fields if has_value(entry.get(f, ""))))
        expected = mutation_set(truth)
        if not expected:
            return truth, None
        return truth, bool(expected & mutation_set(value))
    return compare


def longest_common(a: str, b: str) -> int:
    return SequenceMatcher(None, a, b, autojunk=False).find_longest_match(0, len(a), 0, len(b)).size


def entry_signals(entry: dict) -> list[dict]:
    """NESdb's NESs for an entry: the scraped ones plus any the signal text adds. The <sup>start</sup> seq
    <sup>end</sup> scrape misses a long region whose sequence NESdb breaks with spaces ("224 TEPS...LPKT
    DEVF 287"), also when another NES of the same protein was scraped, so the text is always read; a missing
    end is taken from the sequence length."""
    scraped = list(entry.get("signals") or [])
    starts = {s["start"] for s in scraped}
    return scraped + [s for s in _signals_from_text(entry) if s["start"] not in starts]


def _signals_from_text(entry: dict) -> list[dict]:
    parsed = []
    for piece in str(entry.get("signals_text", "")).split(","):
        m = re.fullmatch(r"\s*(\d{1,5})\s+([A-Za-z][A-Za-z\s]*?)\s*(\d{1,5})?\s*", piece)
        if not m:
            continue
        seq = re.sub(r"\s+", "", m.group(2)).upper()
        if not re.fullmatch(r"[ACDEFGHIKLMNPQRSTVWY]{4,}", seq):
            continue
        start = int(m.group(1))
        parsed.append({"start": start, "seq": seq, "end": int(m.group(3)) if m.group(3) else start + len(seq) - 1})
    return parsed


def signal_text(s: dict) -> str:
    return f"{s['start']}-{s['end']} {s['seq']}"


def signal_hit(value: str, s: dict) -> str | None:
    """'sequence' if the value gives this NES's peptide, 'location' if only an overlapping residue range."""
    whole = residues(value)
    for seq in [whole] if whole else find_peptides(value):
        if longest_common(seq, s["seq"].upper()) >= min(8, len(seq), len(s["seq"])):
            return "sequence"
    for start, end in RANGE_RE.findall(value):
        if int(start) <= s["end"] and int(end) >= s["start"]:
            return "location"
    return None


def is_peptide(value: str) -> bool:
    """A short run of residues (an NES), as opposed to a whole protein sequence or no sequence."""
    seq = residues(value) or "".join(find_peptides(value))
    return 0 < len(seq) < 50


def gives_signal(value: str) -> bool:
    """The value states some NES: a peptide or a residue range."""
    return bool(residues(value) or find_peptides(value) or RANGE_RE.search(value))



def cmp_sequence(value, entry, args):
    truth = entry.get("sequence", "")
    if not truth:
        return "", None
    if is_peptide(value):  # an NES, not the whole protein
        return cmp_signals(value, entry, args)
    seq = residues(value) or "".join(find_peptides(value))
    return truth[:30] + "...", bool(seq) and (seq in truth or truth in seq)


def cmp_uniprot(value, entry, args):
    truth = entry.get("uniprot", "").strip()  # older caches kept the link's trailing newline
    if not truth:
        return truth, None
    return truth, truth.split("-")[0] in {u.split("-")[0] for u in UNIPROT_RE.findall(value.upper())}


def cmp_pmids(value, entry, args):
    truth = set(entry.get("pmids") or [])
    if not truth:
        return "", None
    return ", ".join(sorted(truth)), bool(truth & set(re.findall(r"\b\d{6,9}\b", value)))


# ---------------------------------------------------------------- evidence

CRM1 = r"(?:crm-?1p?|xpo-?1p?|exportin(?:[- ]?1)?|crmi)"
EVIDENCE_KINDS = {
    "LMB sensitive": re.compile(r"\blmb\b|leptomycin|\blb treatment"),
    "KPT sensitive": re.compile(r"\bkpt\b|kpt-?\d+|selinexor|verdinexor"),
    "binds CRM1": re.compile(
        rf"\bbind\w*\b[^;]{{0,40}}{CRM1}|{CRM1}[^;]{{0,25}}\b(?:binds?|binding|interaction|complex)"
        rf"|\b(?:interact\w*|associat\w*|complex\w*|co-?immunoprecipit\w*|co-?precipit\w*|pull-?down|two-hybrid)"
        rf"\b[^;]{{0,40}}{CRM1}"),
    "mislocalized in xpo1 mutants": re.compile(
        rf"{CRM1}[-\s]?1?\b[^;]{{0,30}}(?:mutant|temperature|\bts\b|strain)|mislocali[sz]\w* in {CRM1}"),
    "reporter activity with CRM1 co-expression": re.compile(
        rf"(?:co-?express\w*|over-?express\w*)[^;]{{0,30}}{CRM1}|{CRM1}[^;]{{0,20}}(?:co-?express\w*|over-?express\w*)"),
    "inhibited by other CRM1 cargos": re.compile(r"other (?:crm1 )?cargo|\bcompet\w*[^;]{0,30}(?:cargo|rev|nes)"),
    "permeabilized-cell assay": re.compile(r"permeabili[sz]\w*|digitonin"),
}
NEGATION_RE = re.compile(r"\b(?:no|not|non|without|failed|insensitive|independent|unaffected|refractory|neither|nor)\b")
CLAUSE_SPLIT_RE = re.compile(r";|\.(?:\s|$)|\bbut\b|\bhowever\b|\bwhereas\b")


def evidence_kinds(text: str) -> set[str]:
    """The evidence kinds the text states. A mention negated close by ("no CRM1 binding", "LMB insensitive",
    "not blocked by LMB") does not count; a negation elsewhere in the sentence does not cancel it."""
    kinds = set()
    for clause in CLAUSE_SPLIT_RE.split(str(text or "").lower().replace("-independent", " independent")):
        for kind, rx in EVIDENCE_KINDS.items():
            if any(not NEGATION_RE.search(clause[max(0, m.start() - 30):m.end() + 15]) for m in rx.finditer(clause)):
                kinds.add(kind)
    return kinds


def cmp_evidence(value, entry, args):
    truth = entry.get("evidence", "")
    expected = evidence_kinds(truth)
    if not has_value(truth) or not expected:
        return truth, None
    return truth, bool(expected & evidence_kinds(value))


# ---------------------------------------------------------------- secondary structure

STRUCTURE_KINDS = {
    "helix": re.compile(r"helix|helices|helical|α|\balpha\b|\ba-hel"),
    "strand": re.compile(r"strand|sheet|β|\bbeta\b|\bb\d\b"),
    "loop": re.compile(r"loop|turn|coil"),
    "disordered": re.compile(r"disorder|unstructured|random coil"),
    "extended": re.compile(r"extended"),
}


def structure_kinds(text: str) -> set[str]:
    t = str(text or "").lower()
    return {kind for kind, rx in STRUCTURE_KINDS.items() if rx.search(t)}


def cmp_structure(value, entry, args):
    truth = entry.get("secondary_structure", "")
    expected = structure_kinds(truth)
    if not has_value(truth) or not expected:
        return truth, None
    return truth, bool(expected & structure_kinds(value))


# ---------------------------------------------------------------- other residues

RESIDUE_RE = re.compile(rf"\b(?:[ACDEFGHIKLMNPQRSTVWY]|(?i:{_AA3})[\s-]?)(\d{{1,4}})(?:[ACDEFGHIKLMNPQRSTVWY])?\b")
REGION_RE = re.compile(r"\b(\d{1,4})\s+[A-Z][A-Z\s]*?\s+(\d{1,4})\b")  # NESdb's "418 LTTGENY... 492"


def residue_spans(text: str) -> list[tuple[int, int]]:
    text = str(text or "")
    spans = [(int(a), int(b)) for a, b in REGION_RE.findall(text)]
    spans += [(int(a), int(b)) for a, b in RANGE_RE.findall(text)]
    spans += [(int(p), int(p)) for p in RESIDUE_RE.findall(text)]
    return [(min(a, b), max(a, b)) for a, b in spans]


def cmp_residues(value, entry, args):
    truth = entry.get("other_residues", "")
    expected = residue_spans(truth)
    if not has_value(truth) or not expected:
        return truth, None
    # A range counts when at least half of it lies on NESdb's residues, so "1-285" does not match "126 VGK 128".
    return truth, any(min(b, d) - max(a, c) + 1 >= (b - a + 1) / 2
                      for a, b in residue_spans(value) for c, d in expected)


# ---------------------------------------------------------------- organism

COMMON_SPECIES = {
    "human": "homo sapiens", "humans": "homo sapiens", "mouse": "mus musculus", "mice": "mus musculus",
    "murine": "mus musculus", "rat": "rattus norvegicus", "rats": "rattus norvegicus",
    "baker s yeast": "saccharomyces cerevisiae", "budding yeast": "saccharomyces cerevisiae",
    "fission yeast": "schizosaccharomyces pombe", "african clawed frog": "xenopus laevis",
    "fruit fly": "drosophila melanogaster", "chicken": "gallus gallus", "zebrafish": "danio rerio",
    "pig": "sus scrofa", "porcine": "sus scrofa", "dog": "canis familiaris", "canine": "canis familiaris",
    "cow": "bos taurus", "bovine": "bos taurus", "rhesus macaque": "macaca mulatta", "american toad": "bufo americanus",
}
VIRUS_SYNONYMS = [  # (pattern, replacement) on norm()ed text
    (r"\bminute virus of mice\b", "murine minute virus"),
    (r"\bpseudorabies virus\b", "suid alphaherpesvirus 1"),
    (r"\bnucleopolyhedrovirus\b", "nuclear polyhedrosis virus"),
    (r"\bsars coronavirus\b|\bsevere acute respiratory syndrome coronavirus\b", "sars cov"),
    (r"\bparainfluenza (\d) virus\b", r"parainfluenza virus \1"),
    (r"\bt cell\b", "t-cell"),
]
ROMAN = {"i": "1", "ii": "2", "iii": "3", "iv": "4", "v": "5"}
_known_species: set[str] = set()


def known_species() -> set[str]:
    """Binomials NESdb uses, plus those the common names stand for."""
    if not _known_species:
        cache = DEFAULT_CACHE
        for e in json.loads(cache.read_text(encoding="utf-8")) if cache.exists() else []:
            words = norm(re.split(r"\(", e.get("organism", ""))[0]).split()
            if len(words) >= 2 and "virus" not in " ".join(words):
                _known_species.add(" ".join(words[:2]))
        _known_species.update(COMMON_SPECIES.values())
    return _known_species


def species(text: str) -> set[str]:
    t = f" {norm(text)} "
    found = {s for s in known_species() if f" {s} " in t}
    found |= {s for s in known_species() if f" {s[0]} {s.split()[1]} " in t}  # "S. cerevisiae"
    found |= {s for name, s in COMMON_SPECIES.items() if f" {name} " in t}
    return found


def virus_text(text: str) -> str:
    t = norm(text)
    for pattern, repl in VIRUS_SYNONYMS:
        t = re.sub(pattern, repl, t)
    t = re.sub(r"\b(type|htlv|hiv|virus) (i{1,3}|iv|v)\b", lambda m: f"{m.group(1)} {ROMAN[m.group(2)]}", t)
    return re.sub(r"\btype (\d)", r"\1", t)


def is_virus(text: str) -> bool:
    return bool(re.search(r"virus|viral|phage|\bhiv\b|\bhtlv\b|\bebv\b|\bhpv\b", norm(text)))


def cmp_organism(value, entry, args):
    truth = entry.get("organism", "")
    if not has_value(truth):
        return truth, None
    if not is_virus(truth):
        expected, stated = species(truth), species(value)
        if expected and stated:  # a value naming a species is right only if it is NESdb's ("Mouse" != Human)
            return truth, bool(expected & stated)
    elif species(value) and not is_virus(value):  # the host ("Human"), not the virus ("Human herpesvirus 1")
        return truth, False
    # A genus alone ("Xenopus"), or a virus: v2's rule, then again with virus names normalised.
    return truth, base_cmp_organism(value, entry, args)[1] or any(
        virus_text(value) in virus_text(part) or virus_text(part) in virus_text(value)
        for part in re.split(r"[()]", truth) if len(virus_text(part)) >= 4) and bool(virus_text(value))


# ---------------------------------------------------------------- alternative names

def name_keys(text: str) -> set[str]:
    """Spellings of each name in the text: as written, without a species or protein prefix (hMLH1, cZyx, pUL84), without a yeast
    protein's trailing p (Gln3p), and the names in brackets on their own."""
    keys = set()
    for piece in re.split(r"[,;/()\[\]]", str(text or "")):
        piece = piece.strip()
        variants = {piece}
        if re.fullmatch(r"[hmxdyzcp][A-Z0-9][A-Za-z0-9-]+", piece):  # hMLH1, mBmal1, cZyx, pUL84
            variants.add(piece[1:])
        for v in list(variants):
            if re.fullmatch(r"[A-Za-z0-9-]*\d[pP]", v):
                variants.add(v[:-1])
        for v in variants:
            keys |= {k for k in compact_name(v) if len(k) >= 2 and k not in NO_VALUE}
    return keys


# A symbol inside a name that is about another protein: "Homologous to SIR2", "Modulator of KLF7 activity",
# "TAP-like protein", "Rev homolog", "Baculoviral IAP repeat-containing".
RELATION_BEFORE_RE = re.compile(r"\b(?:to|of|for|by|with|against)\s*$", re.I)
RELATION_AFTER_RE = re.compile(r"^(?:-?\s*(?:like|homolog\w*|related|interacting|binding|associated|activity|repeat"
                               r"|target|substrate|regulated|dependent|responsive|family|domain|motif)\b)", re.I)


# A family name followed by the member's number or Greek letter: "MAPKK 1", "MST-1", "aPKC-lambda" name one member,
# so "MAPKK" alone does not match them ("E1A 32 kDa" is a size, not a member).
MEMBER_AFTER_RE = re.compile(r"^[\s-]?(?:\d{1,2}|[α-ω]|alpha|beta|gamma|delta|epsilon|zeta|eta|theta|iota|kappa"
                             r"|lambda)\b(?!\s*kda)", re.I)


def names_protein(symbol: str, text: str) -> bool:
    """The symbol occurs in the text as a word that names the protein, not as part of a relation to another
    and not as the family of a numbered member."""
    for m in re.finditer(rf"(?<![A-Za-z0-9]){re.escape(symbol)}(?![A-Za-z0-9])", text, re.I):
        after = text[m.end():]
        if not (RELATION_BEFORE_RE.search(text[:m.start()]) or RELATION_AFTER_RE.search(after)
                or MEMBER_AFTER_RE.search(after)):
            return True
    return False


# A member number is one digit (Akt1, MEK2, Fbxo7); two or more are a size or a clone (Stat91 = p91, PR61).
SYMBOL_FAMILY_RE = re.compile(r"\b([A-Za-z]{2,})-?(\d)\b")


def family_clash(value: str, nesdb: str) -> bool:
    """The value names another member of the protein's family: Akt3 (or Akt2) for Akt1, ADD2 for ADD1,
    AMPKα1 for AMPKα2."""
    def members(text):
        for g, word in GREEK.items():
            text = text.replace(g, word)
        return {(f.lower(), n) for f, n in SYMBOL_FAMILY_RE.findall(text)}
    ours, theirs = members(value), members(nesdb)
    their_families = {f for f, _ in theirs}
    return any(f in their_families and (f, n) not in theirs for f, n in ours)


SYMBOL_RE = re.compile(r"\b(?=[A-Za-z0-9-]*\d)(?=[A-Za-z0-9-]*[A-Za-z]{2})[A-Za-z][A-Za-z0-9-]{2,}\b")


UNIPROT_NAMES_URL = "https://rest.uniprot.org/uniprotkb/accessions"
UNIPROT_NAMES_CACHE = DEFAULT_CACHE.with_name("uniprot_names.json")
_uniprot_names: dict[str, list[str]] = {}


def names_from_uniprot(record: dict) -> list[str]:
    """Protein names (recommended, alternative, submitted, short, and those of the chains a polyprotein contains)
    and gene names (name, synonyms, ORF and locus names) of one UniProt record."""
    names = []

    def protein(desc):
        for group in [desc.get("recommendedName")] + desc.get("alternativeNames", []) + desc.get("submissionNames", []):
            if group:
                names.append(group.get("fullName", {}).get("value", ""))
                names.extend(s.get("value", "") for s in group.get("shortNames", []))
        for part in desc.get("includes", []) + desc.get("contains", []):
            protein(part)

    protein(record.get("proteinDescription", {}))
    for gene in record.get("genes", []):
        names.append(gene.get("geneName", {}).get("value", ""))
        for key in ("synonyms", "orfNames", "orderedLocusNames"):
            names.extend(s.get("value", "") for s in gene.get(key, []))
    # UniProt names can hold commas ("Nuclear factor, erythroid derived 2, like 1"), which the name rules split on.
    return list(dict.fromkeys(n.replace(",", " ") for n in names if n))


def load_uniprot_names(fetch: bool) -> None:
    """Fill _uniprot_names for every NESdb accession, from the cache and - for the missing ones - from UniProt."""
    if UNIPROT_NAMES_CACHE.exists():
        _uniprot_names.update(json.loads(UNIPROT_NAMES_CACHE.read_text(encoding="utf-8")))
    entries = json.loads(DEFAULT_CACHE.read_text(encoding="utf-8")) if DEFAULT_CACHE.exists() else []
    missing = sorted({e["uniprot"].strip().split("-")[0] for e in entries if e.get("uniprot", "").strip()}
                     - set(_uniprot_names))
    if not missing or not fetch:
        return
    print(f"Fetching UniProt names for {len(missing)} accessions")
    for i in range(0, len(missing), 100):
        batch = missing[i:i + 100]
        reply = requests.get(UNIPROT_NAMES_URL, params={"accessions": ",".join(batch), "format": "json",
                                                        "fields": "accession,protein_name,gene_names"}, timeout=60)
        reply.raise_for_status()
        for record in reply.json().get("results", []):
            _uniprot_names[record["primaryAccession"]] = names_from_uniprot(record)
        for acc in batch:  # obsolete or merged accessions: remember that there is nothing to fetch
            _uniprot_names.setdefault(acc, [])
    UNIPROT_NAMES_CACHE.write_text(json.dumps(_uniprot_names, indent=1, ensure_ascii=False), encoding="utf-8")


# A UniProt name about another protein ("Regulatory protein SIR2 homolog 1", "Rev homolog"): fine to equal
# as a whole, but not to look a word up in.
RELATION_NAME_RE = re.compile(r"\b(?:homolog\w*|ortholog\w*|like|related|similar)\b", re.I)


def with_uniprot_names(entry: dict, relations: bool) -> dict:
    """The entry with its protein's UniProt names added to NESdb's alternative names."""
    extra = _uniprot_names.get(entry.get("uniprot", "").strip().split("-")[0], [])
    if not relations:
        extra = [n for n in extra if not RELATION_NAME_RE.search(n)]
    return {**entry, "alt_names": "; ".join([entry.get("alt_names", "")] + extra)} if extra else entry


def cmp_alt_names(value, entry, args):
    truth, hit = cmp_names(value, entry, args)  # NESdb's own names, as the cells file shows them
    nesdb_all = "; ".join([entry.get("full_name", ""), entry.get("name", "")]
                          + with_uniprot_names(entry, True).get("alt_names", "").split("; "))
    if not has_value(value) or family_clash(value, nesdb_all):
        return truth, False if has_value(value) else hit
    if hit or cmp_names(value, with_uniprot_names(entry, False), args)[1]:
        return truth, True
    if name_keys(value) & name_keys(nesdb_all):
        return truth, True
    entry = with_uniprot_names(entry, False)
    nesdb = "; ".join([entry.get("full_name", ""), entry.get("name", ""), entry.get("alt_names", "")])
    # A gene symbol (letters and a digit: MDM2, NMD3) or a symbol-like name (E7, NS2, E1A) standing as a name
    # inside NESdb's names: "HPV16 E7", "NS2-P", "p53-binding protein Mdm2", "Early E1A 32 kDa protein".
    items = [x.strip() for x in re.split(r"[,;/]", value) if x.strip()]
    symbols = set(SYMBOL_RE.findall(value)) | {x for x in items if len(x) >= 2
                                               and re.fullmatch(r"[A-Za-z]*[A-Z0-9][A-Za-z0-9]*", x)}
    if any(names_protein(s, nesdb) for s in symbols):
        return truth, True
    # The same name with a generic word swapped: "DEAD box helicase 17" = "DEAD box protein 17".
    generic = STOPWORDS | GENERIC_NAME_WORDS | {"protein", "helicase"}
    core = [set(norm(x).split()) - generic for x in items]
    nesdb_core = [set(norm(x).split()) - generic for x in re.split(r"[,;/]", nesdb)]
    return truth, any(len(c) >= 2 and c in nesdb_core for c in core)


# ---------------------------------------------------------------- mutations

AA_NAMES = {"alanine": "A", "arginine": "R", "asparagine": "N", "aspartate": "D", "aspartic acid": "D",
            "cysteine": "C", "glutamine": "Q", "glutamate": "E", "glutamic acid": "E", "glycine": "G",
            "histidine": "H", "isoleucine": "I", "leucine": "L", "lysine": "K", "methionine": "M",
            "phenylalanine": "F", "proline": "P", "serine": "S", "threonine": "T", "tryptophan": "W",
            "tyrosine": "Y", "valine": "V"}
_AA_WORD = "|".join(sorted(AA_NAMES, key=len, reverse=True))
_AA_ANY = rf"(?:{_AA_WORD}|{_AA3})"
_ONE = "ACDEFGHIKLMNPQRSTVWY"


def aa_letter(word: str) -> str:
    w = word.lower()
    if w not in AA_NAMES and w not in THREE_LETTER and w.endswith("s"):
        w = w[:-1]
    return AA_NAMES.get(w) or THREE_LETTER.get(w, "")


# Leu400 to alanine, Phe404 to serine
PAIR_RE = re.compile(rf"\b{_AA_ANY}s?[\s-]?(\d{{1,4}})\s*(?:to|->|→|>)\s*(?:an?\s+)?({_AA_ANY})s?\b", re.I)
# Leu-19/21-Ala, Leu 72, 75 to Ala
LIST3_RE = re.compile(rf"\b{_AA_ANY}[\s-]*(\d{{1,4}}(?:\s*(?:/|,|and)\s*\d{{1,4}})+)\s*(?:-|to|→|->)\s*({_AA_ANY})\b", re.I)
# LL779/781AA, LI104/5 to AG
RUN_LIST_RE = re.compile(rf"\b([{_ONE}]{{2,}})(\d{{1,4}}(?:\s*/\s*\d{{1,4}})+)\s*(?:to|->|→)?\s*([{_ONE}]{{2,}})\b")
# LSL289ASA
RUN_RE = re.compile(rf"\b([{_ONE}]{{2,}})(\d{{1,4}})([{_ONE}]{{2,}})\b")
# 368A/370A/441A - only as a slash list, so "293T cells" is not read as a mutation
BARE_LIST_RE = re.compile(rf"(?<![\w])\d{{2,4}}[{_ONE}](?:\s*/\s*\d{{2,4}}[{_ONE}])+\b")
BARE_RE = re.compile(rf"(\d{{2,4}})([{_ONE}])")
# "... to alanine", "alanine substitution of ...", "alanine was substituted for ..."
TARGET_RES = [re.compile(rf"\b(?:to|with|into|by)\s+(?:an?\s+)?({_AA_ANY})s?\b", re.I),
              re.compile(rf"\b({_AA_ANY})s?[\s-]+(?:substitution|substituted|replacement|scan)", re.I),
              re.compile(rf"\b({_AA_WORD})s?\s+(?:was|were)\s+substituted", re.I)]
_ITEM = rf"(?:{_AA_ANY}[\s-]?|[{_ONE}])?\d{{1,4}}"  # 91, L91, Ile90, Leu-91
POSITIONS_RE = re.compile(rf"\b(?:{_AA_ANY}s?|residues?|positions?|amino acids?)(?![a-z])(?:\s+(?:at|residues?|positions?))*"
                          rf"[\s-]*({_ITEM}(?:\s*(?:,\s*(?:and|or)?|/|\band\b|\bor\b|&)\s*{_ITEM})*)", re.I)


# NESdb's "82 LLM 84 mutated to A": every residue of the stretch to that residue (L82A/L83A/M84A)
STRETCH_TO_RE = re.compile(r"\b(\d{1,4})\s+([A-Z]{2,})\s+(\d{1,4})\s+mutated\s+to\s+([A-Z])\b")
# Deletions, read only as the residues deleted, so a deletion matches the same deletion written another way:
# Δ336-345, del377-391, Delta 571-591, deletion of (residues) 85-95, deletion of 406-IPATVTAFVF-415,
_DEL_WORD = r"(?:Δ|∆|(?i:\bdel(?:etion|eted)?\b|\bdel(?=\d)|\bdelta\b))"
_TO = r"\s*(?:-|–|—|(?i:to))\s*"
DEL_RANGE_RE = re.compile(rf"{_DEL_WORD}(?:\s*(?i:of))?(?:\s*(?i:residues|amino acids|aa))?\s*(\d{{1,4}}){_TO}"
                          rf"(?:[A-Z]{{2,}}\s*-\s*)?(\d{{1,4}})\b")
# 377-391 deletion, 136-146aaDel, NESdb's "336 LHGTMRPLSL 345 by Deletion" and "148-156/162-171 by Deletion"
DEL_RANGE_AFTER_RE = re.compile(rf"\b(\d{{1,4}}){_TO}(\d{{1,4}})\s*(?i:aa)?\s*(?i:deletion|deleted|del)\b"
                                rf"|\b(\d{{1,4}})\s+[A-Z][A-Z ]*[A-Z]\s+(\d{{1,4}})\s+(?i:by deletion)\b")
DEL_RANGE_LIST_RE = re.compile(r"\b(\d{1,4}-\d{1,4}(?:/\d{1,4}-\d{1,4})+)\s+(?i:by deletion)\b")
# One residue: L1035del, L1035Δ, NESdb's "T1035 by Deletion"; a list: L1035/K1036 deleted
DEL_RESIDUE_RE = re.compile(r"\b[A-Z](\d{1,4})(?:del\b|Δ|∆|\s+(?i:by deletion)\b)")
DEL_RESIDUE_LIST_RE = re.compile(r"\b([A-Z]\d{1,4}(?:\s*/\s*[A-Z]\d{1,4})+)\s+(?i:deleted)\b")


def deletions(text: str) -> set[tuple[str, str]]:
    """Each deletion as ('start-end', 'Δ'); deleted single residues next to each other make one range, so
    L1035del/K1036del, 'T1035 by Deletion/V1036 by Deletion' and Δ1035-1036 are the same deletion."""
    spans = {(int(a), int(b)) for a, b in DEL_RANGE_RE.findall(text)}
    for a, b, c, d in DEL_RANGE_AFTER_RE.findall(text):
        spans.add((int(a or c), int(b or d)))
    for ranges in DEL_RANGE_LIST_RE.findall(text):
        spans |= {tuple(map(int, r.split("-"))) for r in ranges.split("/")}
    single = {int(p) for p in DEL_RESIDUE_RE.findall(text)}
    for items in DEL_RESIDUE_LIST_RE.findall(text):
        single |= {int(p) for p in re.findall(r"\d+", items)}
    runs = []
    for p in sorted(single):
        if runs and runs[-1][1] == p - 1:
            runs[-1][1] = p
        else:
            runs.append([p, p])
    spans |= {(a, b) for a, b in runs}
    return {(f"{a}-{b}", "Δ") for a, b in spans if a <= b}


def expand(positions: str) -> list[str]:
    """'779/781' -> 779, 781; '104/5' -> 104, 105 (a later number written with only its last digits)."""
    nums = re.findall(r"\d+", positions)
    out = []
    for n in nums:
        if out and len(n) < len(out[0]):
            n = out[0][:len(out[0]) - len(n)] + n
        out.append(n)
    return out


def prose_mutations(text: str) -> set[tuple[str, str]]:
    found = set()
    for pos, new in PAIR_RE.findall(text):
        found.add((pos, aa_letter(new)))
    for positions, new in LIST3_RE.findall(text):
        found |= {(p, aa_letter(new)) for p in expand(positions)}
    for old, positions, new in RUN_LIST_RE.findall(text):
        ps = expand(positions)
        news = new if len(new) == len(ps) else new[0] * len(ps) if len(set(new)) == 1 else ""
        found |= set(zip(ps, news))
    for old, start, new in RUN_RE.findall(text):
        if len(old) == len(new):
            found |= {(str(int(start) + i), b) for i, (a, b) in enumerate(zip(old, new)) if a != b}
    for bare in BARE_LIST_RE.findall(text):
        found |= set(BARE_RE.findall(bare))
    for start, stretch, end, new in STRETCH_TO_RE.findall(text):
        if int(end) - int(start) + 1 == len(stretch):
            found |= {(str(int(start) + i), new) for i, a in enumerate(stretch) if a != new}
    found |= deletions(text)
    for clause in re.split(r";|\.(?:\s|$)", text):
        if re.search(r"\bdelet", clause, re.I):
            continue
        targets = {aa_letter(m) for rx in TARGET_RES for m in rx.findall(clause)} - {""}
        if len(targets) == 1:
            new = targets.pop()
            for positions in POSITIONS_RE.findall(clause):
                found |= {(p, new) for p in re.findall(r"\d{1,4}", positions)}
    return {(p, n) for p, n in found if n}


def mutation_set(text: str) -> set[tuple[str, str]]:
    return v2_mutation_set(text) | prose_mutations(text or "")


# ---------------------------------------------------------------- NES signals

MIN_IDENTITY = 1.0  # share of aligned residues that must be identical (--nes-identity)


def align(pep: str, nes: str) -> tuple[int, int, int]:
    """Best ungapped alignment of the peptide on NESdb's NES, residue by residue:
    (identical residues, aligned residues, offset of the peptide's first residue in the NES)."""
    best = (0, 0, 0)
    shortest = min(8, len(pep), len(nes))
    if shortest < 8:  # a short NES shifted by a residue ("SHLVLI" on "HLVLIG") aligns over one residue less
        shortest = max(5, shortest - 1)
    for off in range(-len(pep) + shortest, len(nes) - shortest + 1):
        pairs = [(a, nes[i + off]) for i, a in enumerate(pep) if 0 <= i + off < len(nes)]
        same = sum(a == b for a, b in pairs)
        if len(pairs) >= shortest and (not best[1] or same / len(pairs) > best[0] / best[1]
                                       or same / len(pairs) == best[0] / best[1] and same > best[0]):
            best = (same, len(pairs), off)
    return best


def peptide_matches(pep: str, s: dict, protein: str) -> bool:
    """The peptide is this NES: aligned over at least 8 residues (or all of the shorter one) with every
    aligned residue identical (MIN_IDENTITY, 1.0 by default; --nes-identity 0.9 allows one in ten to differ),
    and - when the protein sequence is known and the peptide is in it - at NESdb's position."""
    same, aligned, off = align(pep, s["seq"].upper())
    if not aligned or same / aligned < MIN_IDENTITY:
        return False
    places = [m.start() + 1 for m in re.finditer(f"(?={re.escape(pep)})", protein)] if protein else []
    return not places or any(p <= s["end"] and p + len(pep) - 1 >= s["start"] for p in places)


def cell_peptides(value: str) -> list[str]:
    whole = residues(value)
    return [whole] if whole else find_peptides(value)


def cmp_signals(value, entry, args):
    """A cell with a peptide is judged by its peptide alone (right coordinates don't rescue a wrong peptide);
    a cell with only a residue range matches when at least half of that range lies on the NES."""
    signals = entry_signals(entry)
    truth = ", ".join(signal_text(s) for s in signals) or entry.get("signals_text", "")
    if not signals:
        return truth, None
    protein = re.sub(r"\s+", "", entry.get("sequence") or "").upper()
    peptides = cell_peptides(value)
    if peptides:
        return truth, any(peptide_matches(p, s, protein) for p in peptides for s in signals)
    spans = [(min(int(a), int(b)), max(int(a), int(b))) for a, b in RANGE_RE.findall(value)]
    return truth, any(min(b, s["end"]) - max(a, s["start"]) + 1 >= (b - a + 1) / 2 for a, b in spans for s in signals)


COMPARATORS = {
    "name": cmp_names,
    "alt_names": cmp_alt_names,
    "organism": cmp_organism,
    "uniprot": cmp_uniprot,
    "evidence": cmp_evidence,
    "mutations": cmp_mutations(["mutations_export", "mutations_crm1"]),
    "mutations_export": cmp_mutations(["mutations_export"]),
    "mutations_crm1": cmp_mutations(["mutations_crm1"]),
    "signals": cmp_signals,
    "secondary_structure": cmp_structure,
    "other_residues": cmp_residues,
    "sequence": cmp_sequence,
    "pmids": cmp_pmids,
}


# ---------------------------------------------------------------- matching

def find_entries(csv_name: str, by_name: dict, entries: list[dict], threshold: float) -> tuple[list[dict], float]:
    """Return every NESdb entry the name matches (one protein can have several NES IDs) and the score."""
    exact = by_name.get(norm(csv_name))
    if exact:
        return exact, 1.0
    scored = [(match_score(csv_name, e), e) for e in entries]
    best = max((s for s, _ in scored), default=0.0)
    if best < threshold:
        return [], best
    return [e for s, e in scored if s == best], best


def same_name(a: str, b: str) -> bool:
    """True if two protein names are equal ignoring spacing, or one appears as whole words in the other."""
    a, b = norm(a), norm(b)
    if not a or not b:
        return False
    return a.replace(" ", "") == b.replace(" ", "") or f" {a} " in f" {b} " or f" {b} " in f" {a} "


ROMAN_MEMBER_RE = re.compile(r"(ii|iii|iv)([a-z])?")  # "II", "IIa", "IV"; a lone I or V stays a letter
GREEK_LETTER = {"alpha": "a", "beta": "b", "gamma": "g", "delta": "d", "epsilon": "e", "zeta": "z", "eta": "h",
                "theta": "q", "iota": "i", "kappa": "k", "lambda": "l", "mu": "m", "sigma": "s"}


def member_marks(name: str) -> Counter:
    """The numbers and single letters in a name, which pick one member of a family: Roman numerals read as
    numbers and Greek letters as their Latin letter ('DNA topoisomerase IIa' and 'topoisomerase II alpha' -> 2, a;
    'Cyclin B1' -> b, 1)."""
    marks = Counter()
    for word in norm(name).split():
        roman = ROMAN_MEMBER_RE.fullmatch(word)
        if roman:
            marks[ROMAN[roman.group(1)]] += 1
            if roman.group(2):
                marks[GREEK_LETTER.get(roman.group(2), roman.group(2))] += 1
            continue
        for part in re.findall(r"[a-z]+|\d+", word):
            part = GREEK_LETTER.get(part, part)
            if part.isdigit():
                marks[part.lstrip("0") or "0"] += 1
            elif len(part) == 1:
                marks[part] += 1
    return marks


def member_clash(a: str, b: str) -> bool:
    """The two names pick different members of one family: each has a number or letter the other lacks
    (Akt3 / Akt1, SOX8 / SOX9, Cyclin B2 / Cyclin B1, MRTF-B / MRTF-A, B56 epsilon / B56 alpha)."""
    ours, theirs = member_marks(a), member_marks(b)
    return bool(ours - theirs) and bool(theirs - ours)


def match_score(csv_name: str, entry: dict) -> float:
    """name_score for matching a row to an entry: spelling similarity only counts against the entry's names that
    do not name another member of the family, so Akt3 is not matched to Akt1 at 0.75 nor SOX8 to SOX9 at 0.96."""
    target = norm(csv_name)
    if not target:
        return 0.0
    best = 0.0
    for n in entry_names(entry):
        if n == target:
            return 1.0
        if not member_clash(target, n):
            best = max(best, SequenceMatcher(None, target, n).ratio())
    return best


def row_names(row: dict, cols: dict) -> list[str]:
    """The protein names a row gives: full name, alternative names, and its unit name up to 'NES'."""
    names = [row.get(cols["name"], "")]
    if cols.get("alt"):
        names += re.split(r"[,;]", row[cols["alt"]])
    if cols.get("unit"):
        names.append(re.sub(r"\bnes\b.*$", "", row[cols["unit"]], flags=re.I))
    return [n.strip() for n in names if has_value(n)]


def names_agree(names: list[str], entry: dict, args) -> bool:
    """A row name is one of the entry's: close spelling, as whole words, the same words in another order
    ('UL84 protein' = 'Protein UL84'), or the same once Greek letters are spelled out (IkBa = IκBα)."""
    entry_raw = [entry.get("full_name", ""), entry.get("name", "")] + re.split(r"[,;]", entry.get("alt_names", ""))
    entry_compact = set().union(*(compact_name(n) for n in entry_raw if has_value(n))) - {""}
    entry_words = [sorted(norm(n).split()) for n in entry_names(entry)]
    return any(match_score(n, entry) >= args.name_threshold - 0.1 or any(same_name(n, en) for en in entry_names(entry))
               or compact_name(n) & entry_compact or sorted(norm(n).split()) in entry_words
               for n in names)


def match_row(row: dict, cols: dict, by_pmid: dict, by_name: dict, entries: list[dict], args) -> tuple[list[dict], float, str]:
    """Match a row to NESdb entries. Returns (entries, score, how).

    'cited': NESdb cites this row's paper (from '<name>_<pmid>_full' in Source Document) for the
    protein the row names - the paper is ground truth for it. 'name only': the protein is in NESdb
    but NESdb does not cite this paper for it (e.g. a control NES mentioned in passing).
    """
    names = row_names(row, cols)

    m = re.match(r"(.*)_(\d{5,9})_full", row.get(cols.get("source") or "", ""))
    if m:
        prefix, pmid = m.groups()
        scored = []
        for entry in by_pmid.get(pmid, []):
            prefix_hit = same_name(prefix.replace("_", " "), entry.get("name", "")) or \
                any(same_name(prefix, n) for n in entry_names(entry))
            for n in names:
                score = match_score(n, entry)
                if score >= args.name_threshold - 0.1 or any(same_name(n, en) for en in entry_names(entry)) \
                        or (prefix_hit and same_name(n, prefix)):
                    scored.append((max(score, 0.9), entry))
                    break
        if scored:
            best = max(s for s, _ in scored)
            return [e for s, e in scored if s == best], best, "cited"

    cands, score = find_entries(names[0] if names else "", by_name, entries, args.name_threshold)
    for n in names[1:]:
        if not cands and by_name.get(norm(n)):
            cands, score = by_name[norm(n)], 1.0
    if not cands and names:
        cands = [e for e in entries if any(same_name(n, en) for n in names for en in entry_names(e)[:2])]
        score = 0.9 if cands else score
    return cands, score, "name only" if cands else ""


def signal_values(row: dict, mapping: dict) -> list[str]:
    """The row's cells that state its NES: signal columns (peptide, coordinates) and short 'sequence' cells."""
    return [row[col] for col, field in mapping.items() if has_value(row[col])
            and (field == "signals" or (field == "sequence" and is_peptide(row[col])))]


def row_signal(row: dict, entry: dict, mapping: dict) -> tuple[str | None, dict | None]:
    """Which of the entry's NESs the row describes: ('sequence' | 'location', signal), or (None, None)."""
    values = signal_values(row, mapping)
    for kind in ("sequence", "location"):
        for s in entry_signals(entry):
            if any(signal_hit(v, s) == kind for v in values):
                return kind, s
    return None, None


def nes_owners(row: dict, names: list[str], mapping: dict, entries: list[dict], args) -> list[dict]:
    """NESdb entries one of whose NESs is the row's peptide (8+ shared residues, or all of a shorter NES)
    and whose names agree with the row's - e.g. the p53 NES that a paper on another protein cites, when
    the row's name was matched to another entry. A peptide alone is not enough: a control NES (PKI's)
    written into a row about another protein would move it. Entries whose organism contradicts the
    row's (an ortholog with a similar NES) are left out."""
    peptides = [p for p in row_peptides(signal_values(row, mapping)) if len(p) >= 8]
    if not peptides:
        return []
    owners = []
    for entry in entries:
        if names_agree(names, entry, args) and any(longest_common(p, s["seq"].upper()) >= min(8, len(s["seq"])) for p in peptides for s in entry_signals(entry)) \
                and not any(field == "organism" and has_value(row[col]) and COMPARATORS[field](row[col], entry, args)[1] is False
                            for col, field in mapping.items()):
            owners.append(entry)
    return owners


# How a row relates to NESdb's NESs for its protein, as shown in the "NES Match" column.
EXTRA_NES = "extra NES - not in NESdb"
OTHER_PROTEIN = "other species/protein - not in NESdb"
NO_NES_GIVEN = "no NES given"
NESDB_UNDETERMINED = "NESdb: NES undetermined"


def classify_row(row: dict, entry: dict, mapping: dict, args) -> tuple[str, dict | None]:
    """('sequence' | 'location', signal) when the row gives one of the entry's NESs, else one of the
    labels above. A row giving another NES is an extra NES, or another species/protein (an ortholog,
    another virus' Rev) when its organism or UniProt ID contradicts NESdb's."""
    kind, s = row_signal(row, entry, mapping)
    if kind:
        return kind, s
    if not entry_signals(entry):
        return NESDB_UNDETERMINED, None
    if not any(gives_signal(v) for v in signal_values(row, mapping)):
        return NO_NES_GIVEN, None
    for col, field in mapping.items():
        if field in ("organism", "uniprot") and has_value(row[col]) \
                and COMPARATORS[field](row[col], entry, args)[1] is False:
            return OTHER_PROTEIN, None
    return EXTRA_NES, None


def is_external(field: str, value: str) -> bool:
    """NESdb took this value from UniProt, not from the paper (a short 'sequence' cell is an NES, though)."""
    return field in EXTERNAL_FIELDS and not (field == "sequence" and is_peptide(value))


def paper_text(docs_dir: Path | None, stem: str) -> str | None:
    """The paper's letters with spaces, digits and punctuation removed (case kept), or None if not found."""
    if not docs_dir:
        return None
    path = docs_dir / f"{stem}.txt"
    if not path.exists():
        return None
    return re.sub(r"[^A-Za-z]", "", path.read_text(encoding="utf-8", errors="ignore"))


def in_text(seq: str, letters: str) -> bool:
    """The NES peptide is written in the paper; a long region counts when any 12 residues of it are."""
    seq = seq.upper()
    if len(seq) <= 15:
        return seq in letters
    return any(seq[i:i + 12] in letters for i in range(len(seq) - 11))


def figure_count(docs_dir: Path | None, stem: str) -> int:
    folder = docs_dir / "figures" / stem if docs_dir else None
    return len(list(folder.glob("*.png"))) if folder and folder.is_dir() else 0


# ---------------------------------------------------------------- UniProt check

UNIPROT_FASTA_URL = "https://rest.uniprot.org/uniprotkb/{}.fasta"
# Results of the UniProt check, as shown in the "UniProt Check" column.
PEPTIDE_AT_RESIDUES = "peptide at the stated residues"
NUMBERING_DIFFERS = "peptide elsewhere in the protein - numbering differs"
PEPTIDE_IN_PROTEIN = "peptide in the protein"
PEPTIDE_NOT_IN_PROTEIN = "peptide not in the protein"
RANGE_IS_NES = "residues at the range are the NES"
RANGE_TOO_WIDE = "range much wider than the NES"
RANGE_SMALL_OVERLAP = "range barely overlaps the NES"
RANGE_RESIDUES = "residues at the stated range"
RANGE_OUTSIDE = "range beyond the protein's length"
NO_SEQUENCE = "no UniProt sequence"
# Results for a location-only match, best first.
LOCATION_ORDER = [PEPTIDE_AT_RESIDUES, RANGE_IS_NES, RANGE_TOO_WIDE, RANGE_SMALL_OVERLAP, NUMBERING_DIFFERS,
                  PEPTIDE_IN_PROTEIN, PEPTIDE_NOT_IN_PROTEIN, RANGE_RESIDUES, RANGE_OUTSIDE, NO_SEQUENCE, ""]


def protein_sequence(entry: dict, store: dict, fetch: bool) -> str:
    """The protein's UniProt sequence: NESdb's copy (NESdb numbers its NESs on it), else fetched from UniProt
    by the entry's accession and kept in store. '' when there is none."""
    seq = re.sub(r"\s+", "", entry.get("sequence") or "").upper()
    if seq:
        return seq
    acc = (entry.get("uniprot") or "").strip().split("-")[0]
    if not acc or not fetch:
        return ""
    if acc not in store:
        try:
            reply = requests.get(UNIPROT_FASTA_URL.format(acc), headers=HEADERS, timeout=30)
            reply.raise_for_status()
            store[acc] = "".join(reply.text.splitlines()[1:]).strip().upper()
        except requests.RequestException as e:
            print(f"  UniProt {acc}: {e}")
            return ""
    return store[acc]


def row_peptides(values: list[str]) -> list[str]:
    """Peptides the row states, upper case, in order."""
    found = []
    for v in values:
        whole = residues(v)
        found += [whole] if whole else find_peptides(v)
    return list(dict.fromkeys(p.upper() for p in found if len(p) >= 5))


def row_ranges(values: list[str]) -> list[tuple[int, int]]:
    ranges = [(int(a), int(b)) for v in values for a, b in RANGE_RE.findall(v)]
    return list(dict.fromkeys((a, b) for a, b in ranges if 1 <= a <= b))


def uniprot_check(values: list[str], sequence: str, signal: dict | None = None) -> tuple[str, str]:
    """Check the NES a row states against the protein's UniProt sequence. Returns (result, detail).

    A peptide is looked up in the protein: at the row's own residue numbers, elsewhere (the paper numbers
    residues differently, e.g. another isoform), or not at all (an ortholog, a mutant, or a wrong
    extraction). Without a peptide, the residues at the row's range are read from the protein and, for a
    row matched to NESdb's NES by location, compared with that NES."""
    if not sequence:
        return NO_SEQUENCE, ""
    ranges = row_ranges(values)
    for pep in row_peptides(values):
        i = sequence.find(pep)
        if i < 0:
            continue
        start, end = i + 1, i + len(pep)
        if not ranges:
            return PEPTIDE_IN_PROTEIN, f"{start}-{end}"
        # Papers are often a residue or two off (e.g. counting from after the initiator Met), and a peptide
        # may run a little past its range, so a range covering half of the peptide (or vice versa) is it.
        def overlap(r):
            return min(r[1], end) - max(r[0], start) + 1
        a, b = max(ranges, key=overlap)
        if overlap((a, b)) * 2 >= min(b - a + 1, end - start + 1):
            return PEPTIDE_AT_RESIDUES, f"{start}-{end}" + (f" (row says {a}-{b}, offset {a - start:+d})" if a != start else "")
        return NUMBERING_DIFFERS, f"peptide at {start}-{end}, row says {a}-{b} (offset {a - start:+d})"
    if row_peptides(values):
        return PEPTIDE_NOT_IN_PROTEIN, ", ".join(row_peptides(values))
    if not ranges:
        return "", ""
    if signal:
        overlapping = [(a, b) for a, b in ranges if a <= signal["end"] and b >= signal["start"]]
        ranges = overlapping or ranges
    a, b = ranges[0]
    if b > len(sequence):
        return RANGE_OUTSIDE, f"{a}-{b}, protein has {len(sequence)} residues"
    piece = sequence[a - 1:b]
    shown = f"{a}-{b} {piece if len(piece) <= 40 else piece[:40] + '...'}"
    if not signal:
        return RANGE_RESIDUES, shown
    nes_len = signal["end"] - signal["start"] + 1
    overlap = max(0, min(b, signal["end"]) - max(a, signal["start"]) + 1)
    if overlap < min(8, nes_len):
        return RANGE_SMALL_OVERLAP, f"{shown} ({overlap} of {nes_len} NES residues)"
    if b - a + 1 > 2 * nes_len + 10:
        return RANGE_TOO_WIDE, f"{shown} ({b - a + 1} residues for a {nes_len}-residue NES)"
    return RANGE_IS_NES, shown


def guess_field(header: str) -> str | None:
    h = norm(header)
    if h in EXACT_HEADERS:
        return EXACT_HEADERS[h]
    words = h.split()
    for keywords, field in HEADER_RULES:
        if all(any(w.startswith(k) for w in words) for k in keywords):
            return field
    return None


def best_field(column: str, rows: list[dict], matches: list[list[dict]], args) -> tuple[str | None, float]:
    """Pick the NESdb field whose values agree with this column most often."""
    best, best_rate = None, 0.0
    for field, compare in COMPARATORS.items():
        hits = total = 0
        for row, cands in zip(rows, matches):
            if not cands or not has_value(row[column]):
                continue
            results = [compare(row[column], e, args)[1] for e in cands]
            if all(r is None for r in results):
                continue
            total += 1
            hits += any(results)
        rate = hits / total if total else 0.0
        if total >= 3 and rate > best_rate:
            best, best_rate = field, rate
    return (best, best_rate) if best_rate >= args.auto_threshold else (None, best_rate)


def main(argv=None):
    global MIN_IDENTITY
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("csv", type=Path, help="CSV exported from ScheMatiQ")
    parser.add_argument("--name-col", help="Column holding the protein full name (default: auto-detect 'Full Name')")
    parser.add_argument("--map", action="append", default=[], metavar="COLUMN=FIELD", help="Force a column to an NESdb field")
    parser.add_argument("--skip", action="append", default=[], metavar="COLUMN", help="Column not to compare")
    parser.add_argument("--include-doubt", action="store_true", help="Also use NESdb's 'NESs in doubt' entries")
    parser.add_argument("--include-uncited", action="store_true", help="Also score rows whose paper NESdb does not cite for that NES")
    parser.add_argument("--cache", type=Path, default=DEFAULT_CACHE, help="NESdb cache file (default: %(default)s)")
    parser.add_argument("--refresh", action="store_true", help="Re-scrape NESdb instead of using the cache")
    parser.add_argument("--out-dir", type=Path, help="Output folder (default: a \"regex\" folder next to the CSV)")
    parser.add_argument("--name-threshold", type=float, default=0.85, help="Min name similarity to accept a protein match (default: %(default)s)")
    parser.add_argument("--nes-identity", type=float, default=MIN_IDENTITY,
                        help="Share of aligned residues of a peptide that must equal NESdb's NES (default: %(default)s)")
    parser.add_argument("--auto-map", action="store_true", help="Map unrecognised columns to the NESdb field they agree with most")
    parser.add_argument("--auto-threshold", type=float, default=0.3, help="Min agreement rate for --auto-map (default: %(default)s)")
    parser.add_argument("--docs-dir", type=Path, help="Project documents folder: check every paper in it (also those with "
                        "no rows) and whether a missed NES is written in the paper text")
    parser.add_argument("--uniprot-cache", type=Path, default=DEFAULT_CACHE.with_name("uniprot_sequences.json"),
                        help="Protein sequences fetched from UniProt when NESdb has none (default: %(default)s)")
    parser.add_argument("--no-uniprot-fetch", action="store_true",
                        help="Check only against the sequences NESdb already has; never call UniProt")
    parser.add_argument("--score-external", action="store_true",
                        help="Also count fields NESdb takes from UniProt (full sequence, UniProt ID) in the totals")
    args = parser.parse_args(argv)
    if args.docs_dir and not args.docs_dir.is_dir():
        sys.exit(f"--docs-dir {args.docs_dir} is not a folder")
    MIN_IDENTITY = args.nes_identity
    load_uniprot_names(fetch=not args.no_uniprot_fetch)

    with args.csv.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        columns = list(reader.fieldnames or [])
        rows = [{c: (r.get(c) or "").strip() for c in columns} for r in reader]
    if not rows:
        sys.exit("The CSV has no rows")

    name_col = args.name_col or next((c for c in columns if norm(c) == "full name"), None) \
        or next((c for c in columns if "full name" in norm(c)), None) \
        or next((c for c in columns if "protein" in norm(c) and "name" in norm(c)), None)
    if name_col not in columns:
        sys.exit(f"No full-name column found; pass --name-col. Columns: {columns}")

    entries = load_nesdb(args.cache, args.include_doubt, args.refresh)
    by_name, by_pmid = defaultdict(list), defaultdict(list)
    for e in entries:
        for n in entry_names(e)[:2]:  # full name and short name are unique enough for an exact hit
            by_name[n].append(e)
        for pmid in e.get("pmids") or []:
            by_pmid[pmid].append(e)

    def find_col(*names):
        return next((c for c in columns if norm(c) in names), None)
    cols = {"name": name_col, "alt": find_col("alternative names"), "unit": find_col("observation unit"),
            "source": find_col("source document")}
    found = [match_row(r, cols, by_pmid, by_name, entries, args) for r in rows]
    # Rows matched by name only are listed but not scored: NESdb's values come from other papers.
    matches = [cands if how == "cited" or args.include_uncited else [] for cands, _, how in found]

    # Decide which NESdb field each column is compared with.
    forced = {}
    for item in args.map:
        col, _, field = item.partition("=")
        if col.strip() not in columns or field.strip() not in COMPARATORS:
            sys.exit(f"Bad --map '{item}'. Columns: {columns}; fields: {list(COMPARATORS)}")
        forced[col.strip()] = field.strip()
    mapping = {}
    print("\nColumn -> NESdb field")
    for col in columns:
        if col == name_col or col in args.skip or norm(col) in ID_COLUMNS:
            continue
        if col in forced:
            mapping[col], how = forced[col], "--map"
        elif guess_field(col):
            mapping[col], how = guess_field(col), "header"
        elif not args.auto_map:
            print(f"  {col!r}: not compared (no NESdb field by that name - use --map or --auto-map)")
            continue
        else:
            field, rate = best_field(col, rows, matches, args)
            if not field:
                print(f"  {col!r}: not compared (no field agrees with it; best rate {rate:.0%} - use --map)")
                continue
            mapping[col], how = field, f"auto, {rate:.0%} agreement"
        print(f"  {col!r} -> {mapping[col]} ({how})")

    # A row whose peptide is none of its name-matched protein's NESs but is another NESdb protein's NES
    # (a paper citing another protein's NES, or a name matched to the wrong entry) belongs to that protein.
    moved = 0
    for i, row in enumerate(rows):
        cands = found[i][0]
        if any(row_signal(row, e, mapping)[0] == "sequence" for e in cands):
            continue
        owners = nes_owners(row, row_names(row, cols), mapping, entries, args)
        if owners:
            m = SOURCE_RE.match(row.get(cols.get("source") or "", ""))
            cited = [e for e in owners if m and m.group(2) in (e.get("pmids") or [])]
            found[i] = (cited or owners, 1.0, "cited" if cited else "name only")
            moved += 1
    matches = [cands if how == "cited" or args.include_uncited else [] for cands, _, how in found]
    hows = [how for _, _, how in found]
    print(f"\n{len(rows)} rows: {hows.count('cited')} matched to an NES that NESdb cites the row's paper for, "
          f"{hows.count('name only')} to an NES NESdb cites other papers for"
          f"{' (scored too)' if args.include_uncited else ' (not scored; --include-uncited to score)'}, "
          f"{hows.count('')} not in NESdb; {moved} rows moved to the NESdb protein whose NES their peptide is")

    # Score every cell. A row matching several NES IDs is scored against the one whose NES it gives,
    # then the one it recovers most of. A row about another species or protein is not scored, and
    # for a row giving an NES that NESdb doesn't list, the NES-specific columns are not compared.
    cells, row_results, row_class, row_uniprot = [], [], [], []
    signal_rank = {"sequence": 2, "location": 1}
    uniprot_store = json.loads(args.uniprot_cache.read_text(encoding="utf-8")) if args.uniprot_cache.exists() else {}
    uniprot_known = len(uniprot_store)

    def sequence_of(entry: dict) -> str:
        return protein_sequence(entry, uniprot_store, fetch=not args.no_uniprot_fetch)

    for i, (row, cands) in enumerate(zip(rows, matches)):
        best = None
        for entry in cands:
            res = {col: COMPARATORS[field](row[col], entry, args) for col, field in mapping.items()}
            kind, _ = row_signal(row, entry, mapping)
            score = (signal_rank.get(kind, 0), sum(r is True for _, r in res.values()), -sum(r is False for _, r in res.values()))
            if best is None or score > best[0]:
                best = (score, entry, res)
        cls = classify_row(row, best[1], mapping, args) if best else (None, None)
        row_uniprot.append(uniprot_check(signal_values(row, mapping), sequence_of(best[1]), cls[1]) if best else ("", ""))
        if cls[0] == OTHER_PROTEIN:
            best = None
        elif cls[0] == EXTRA_NES:
            for col, (truth, r) in best[2].items():
                if mapping[col] in SIGNAL_FIELDS or (mapping[col] == "sequence" and is_peptide(row[col])):
                    best[2][col] = (truth, "extra")
        row_results.append(best)
        row_class.append(cls)

    def counted(col: str, value: str) -> bool:
        return args.score_external or not is_external(mapping[col], value)

    judged = {}  # no Gemini calls: every cell is judged by the rules (the output keeps v2's "judged_by" columns)

    for i, (row, best) in enumerate(zip(rows, row_results)):
        if best:
            _, entry, res = best
            for col, (truth, result) in res.items():
                cells.append({
                    "row": i + 1, "protein": row[name_col], "nes_id": entry["nes_id"], "column": col,
                    "nesdb_field": mapping[col], "csv_value": row[col], "nesdb_value": truth,
                    "result": {True: "recovered", False: "missed", None: "no NESdb value",
                               "extra": "not compared - NES not in NESdb"}[result],
                    "counted": "yes" if result in (True, False) and counted(col, row[col]) else "no",
                    "judged_by": "llm" if (i, col) in judged else "rules",
                    "llm_reason": judged.get((i, col), (None, ""))[1],
                })

    out_dir = args.out_dir or args.csv.parent / "regex"
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = args.csv.stem + "_vs_nesdb"
    extra = ["NESdb ID", "NESdb Full Name", "Match", "Name Match", "NES Match", "UniProt Check", "UniProt Detail",
             "Recovered", "Recovered %"]

    def nes_match_text(cls) -> str:
        kind, s = cls
        return f"{kind}: {signal_text(s)}" if s else (kind or "")

    # Main table: original columns, per-row recovery, footer with per-column recovery.
    # External fields (from UniProt) are tallied per column but left out of the row and overall totals.
    col_hits = defaultdict(lambda: [0, 0])
    with (out_dir / f"{stem}.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(columns + extra)
        for row, best, (cands, score, how), cls, check in zip(rows, row_results, found, row_class, row_uniprot):
            if not best:
                ids = ", ".join(e["nes_id"] for e in cands)
                names = ", ".join(dict.fromkeys(e.get("full_name") or e.get("name", "") for e in cands)) or "not in NESdb"
                if cls[0] == OTHER_PROTEIN:
                    note = "other species/protein - not scored"
                else:
                    note = "name only - paper not cited for it, not scored" if how else "not in NESdb"
                w.writerow([row[c] for c in columns] + [ids, names, note, f"{score:.2f}", nes_match_text(cls), *check, "", ""])
                continue
            _, entry, res = best
            scored = [r for col, (_, r) in res.items() if r in (True, False) and counted(col, row[col])]
            for col, (_, r) in res.items():
                if r in (True, False):
                    col_hits[col][0] += r
                    col_hits[col][1] += 1
            pct = f"{sum(scored) / len(scored):.0%}" if scored else ""
            w.writerow([row[c] for c in columns] + [
                entry["nes_id"], entry.get("full_name", ""), how, f"{score:.2f}", nes_match_text(cls), *check,
                f"{sum(scored)}/{len(scored)}", pct])
        external_cols = {c for c in mapping if mapping[c] in EXTERNAL_FIELDS and not args.score_external}
        all_hits = sum(h for c, (h, _) in col_hits.items() if c not in external_cols)
        all_total = sum(t for c, (_, t) in col_hits.items() if c not in external_cols)
        field_row = [f"NESdb field: {mapping[c]}" + (" (from UniProt, not in total)" if c in external_cols else "")
                     if c in mapping else ("(name key)" if c == name_col else "") for c in columns]
        recovered_row = [f"{col_hits[c][0]}/{col_hits[c][1]} ({col_hits[c][0] / col_hits[c][1]:.0%})" if col_hits[c][1]
                         else ("0/0" if c in mapping else "") for c in columns]
        if columns[0] not in mapping and columns[0] != name_col:  # label the footer rows in the first (ID) column
            field_row[0], recovered_row[0] = "NESdb FIELD", "RECOVERED"
        total = f"{all_hits}/{all_total} ({all_hits / all_total:.0%})" if all_total else ""
        w.writerow([])
        w.writerow(field_row)
        w.writerow(recovered_row + ["", "", "", "", "", "", "", total, ""])

    # Per NES: a field counts as recovered if any row of that NES recovered it.
    per_nes = defaultdict(lambda: {"rows": 0, "fields": defaultdict(lambda: None), "entry": None})
    col_nes = defaultdict(dict)  # column -> NES ID -> did any row of that NES recover it
    for c in cells:
        nes = per_nes[c["nes_id"]]
        r = {"recovered": True, "missed": False}.get(c["result"]) if c["counted"] == "yes" else None
        if r is not None:
            nes["fields"][c["nesdb_field"]] = bool(nes["fields"][c["nesdb_field"]]) or r
            col_nes[c["column"]][c["nes_id"]] = col_nes[c["column"]].get(c["nes_id"], False) or r
    col_nes_hits = {col: (sum(d.values()), len(d)) for col, d in col_nes.items()}
    for best in row_results:
        if best:
            per_nes[best[1]["nes_id"]]["rows"] += 1
            per_nes[best[1]["nes_id"]]["entry"] = best[1]
    with (out_dir / f"{stem}_per_nes.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["NES ID", "Name", "Full Name", "CSV Rows", "Recovered", "Recovered %", "Recovered Fields", "Missed Fields"])
        nes_rates, nes_got, nes_total = [], 0, 0
        for nes_id, nes in sorted(per_nes.items(), key=lambda kv: int(kv[0]) if kv[0].isdigit() else 0):
            got = sorted(k for k, v in nes["fields"].items() if v)
            missed = sorted(k for k, v in nes["fields"].items() if v is False)
            total = len(got) + len(missed)
            if total:
                nes_rates.append(len(got) / total)
                nes_got, nes_total = nes_got + len(got), nes_total + total
            w.writerow([nes_id, nes["entry"].get("name", ""), nes["entry"].get("full_name", ""), nes["rows"],
                        f"{len(got)}/{total}", f"{len(got) / total:.0%}" if total else "", "; ".join(got), "; ".join(missed)])
        if nes_rates:
            # Average: every NES weighs the same. Pooled: every NESdb field weighs the same.
            mean, median = sum(nes_rates) / len(nes_rates), statistics.median(nes_rates)
            w.writerow([])
            w.writerow(["AVERAGE per NES", "", f"over {len(nes_rates)} NES", "", "", f"{mean:.0%}", "", ""])
            w.writerow(["MEDIAN per NES", "", "", "", "", f"{median:.0%}", "", ""])
            w.writerow(["POOLED (all fields)", "", "", "", f"{nes_got}/{nes_total}", f"{nes_got / nes_total:.0%}", "", ""])

    with (out_dir / f"{stem}_cells.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["row", "protein", "nes_id", "column", "nesdb_field", "csv_value", "nesdb_value",
                                          "result", "counted", "judged_by", "llm_reason"])
        w.writeheader()
        w.writerows(cells)

    # Per signal: for every paper (the CSV's, plus --docs-dir's) and every NES NESdb cites that paper for,
    # did any row of the paper about that protein give it - by sequence, by location only, or not at all?
    papers = {}  # pmid -> document stem
    rows_by_pmid = defaultdict(list)
    for i, row in enumerate(rows):
        m = SOURCE_RE.match(row.get(cols.get("source") or "", ""))
        if m:
            papers.setdefault(m.group(2), m.group(0))
            rows_by_pmid[m.group(2)].append(i)
    if args.docs_dir:
        for path in args.docs_dir.glob("*.txt"):
            m = SOURCE_RE.match(path.stem)
            if m:
                papers.setdefault(m.group(2), path.stem)
    signal_rows, undetermined = [], []
    for pmid, doc in sorted(papers.items(), key=lambda kv: kv[1].lower()):
        letters = paper_text(args.docs_dir, doc)
        figures = figure_count(args.docs_dir, doc)
        for entry in by_pmid.get(pmid, []):
            signals = entry_signals(entry)
            if not signals:
                undetermined.append((doc, entry))
                continue
            own = [i for i in rows_by_pmid[pmid] if any(e is entry for e in found[i][0])]
            for s in signals:
                status, by_rows, location_checks = "missed", [], []
                for i in own:
                    values = signal_values(rows[i], mapping)
                    hits = {signal_hit(v, s) for v in values}
                    hit = "sequence" if "sequence" in hits else "location" if "location" in hits else None
                    if hit:
                        by_rows.append(str(i + 1))
                        if status != "sequence":
                            status = hit
                        if hit == "location":
                            location_checks.append(uniprot_check(values, sequence_of(entry), s)[0])
                # For a location-only match: the best UniProt result among the rows that gave it.
                location_check = min(location_checks, key=LOCATION_ORDER.index, default="") \
                    if status == "location" else ""
                if not own:
                    status = "missed - no row for this protein" if rows_by_pmid[pmid] else "missed - paper has no rows"
                reason = ""
                if status != "sequence" and args.docs_dir:
                    if letters is None:
                        reason = "paper not found in --docs-dir"
                    elif in_text(s["seq"], letters):
                        reason = "peptide is in the paper text"
                    else:
                        reason = f"peptide not in the paper text ({figures} extracted figures)" if figures \
                            else "peptide not in the paper text, no extracted figures"
                signal_rows.append([doc, pmid, entry["nes_id"], entry.get("name", ""), signal_text(s), status,
                                    ", ".join(by_rows), reason, location_check])
    # Per column, counted over NESdb like the per-signal recall: every (paper, NES) pair NESdb cites the paper for -
    # the CSV's papers plus --docs-dir's, so a paper with no rows counts as missed - for which NESdb has a value
    # in the column's field. A pair is recovered when a row of that paper scored against that NES recovered it.
    # Mutation columns count mutations, as in the precision/recall table. NESdb lists an NES's mutations from all
    # its papers together, so they are counted once per distinct NES cited for an uploaded paper: NESdb's mutations
    # against those all rows scored against that NES give, pooled. paper_col_extra holds the mutations given that
    # NESdb does not list (for precision on the same footing).
    paper_col_hits, paper_col_extra = {}, {}
    cited_entries = {}
    for pmid in papers:
        for entry in by_pmid.get(pmid, []):
            cited_entries.setdefault(entry["nes_id"], entry)
    for col, field in mapping.items():
        got = total = extra = 0
        if field in ("mutations", "mutations_export", "mutations_crm1"):
            for nes_id, entry in cited_entries.items():
                truth, res = COMPARATORS[field]("", entry, args)
                if res is None:
                    continue  # NESdb has nothing to recover for this field
                expected, given = mutation_set(truth), set()
                for i, best in enumerate(row_results):
                    if best and best[1]["nes_id"] == nes_id and best[2][col][1] in (True, False):
                        given |= mutation_set(rows[i][col])
                total += len(expected)
                got += len(given & expected)
                extra += len(given - expected)
            paper_col_hits[col], paper_col_extra[col] = (got, total), extra
            continue
        for pmid in papers:
            for entry in by_pmid.get(pmid, []):
                if COMPARATORS[field]("", entry, args)[1] is None:
                    continue  # NESdb has nothing to recover for this field
                total += 1
                got += any(row_results[i] and row_results[i][1] is entry and row_results[i][2][col][1] is True
                           and counted(col, rows[i][col]) for i in rows_by_pmid[pmid])
        paper_col_hits[col], paper_col_extra[col] = (got, total), None

    with (out_dir / f"{stem}_per_signal.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Document", "PMID", "NES ID", "Name", "NESdb Signal", "Status", "CSV Rows", "Why not by sequence",
                    "UniProt Check (location matches)"])
        w.writerows(signal_rows)
        for doc, entry in undetermined:
            w.writerow([doc, SOURCE_RE.match(doc).group(2), entry["nes_id"], entry.get("name", ""),
                        "undetermined in NESdb", "not scored", "", "", ""])
    if len(uniprot_store) > uniprot_known:
        args.uniprot_cache.parent.mkdir(parents=True, exist_ok=True)
        args.uniprot_cache.write_text(json.dumps(uniprot_store, indent=1), encoding="utf-8")

    print("\nRecovered per column, per NES (an NES counts once, recovered if any of its rows got it; per row in brackets)")
    for col in mapping:
        hits, total = col_hits[col]
        col_got, col_n = col_nes_hits.get(col, (0, 0))
        note = " - from UniProt, not in totals" if mapping[col] in EXTERNAL_FIELDS and not args.score_external else ""
        print(f"  {col}: {col_got}/{col_n} NES" + (f" ({col_got / col_n:.0%})" if col_n else "")
              + f"  [rows {hits}/{total}" + (f" ({hits / total:.0%})" if total else "") + "]" + note)
    if nes_rates:
        print(f"\nPer NES ({len(nes_rates)} NES): average {mean:.0%} of fields recovered, median {median:.0%}, "
              f"pooled {nes_got}/{nes_total} ({nes_got / nes_total:.0%})")

    classes = defaultdict(int)
    for kind, _ in row_class:
        if kind:
            classes[kind] += 1
    print("\nRows by NES match: " + ", ".join(f"{k} {v}" for k, v in sorted(classes.items(), key=lambda kv: -kv[1])))
    statuses = defaultdict(int)
    reasons = defaultdict(int)
    for r in signal_rows:
        statuses[r[5]] += 1
        if r[7]:
            reasons[r[7].split(" (")[0]] += 1
    if signal_rows:
        print(f"\nPer NESdb signal ({len(signal_rows)} signals NESdb cites {len(papers)} papers for): "
              + ", ".join(f"{k} {v}" for k, v in sorted(statuses.items(), key=lambda kv: -kv[1])))
        if reasons:
            print("  Not found by sequence: " + ", ".join(f"{k} {v}" for k, v in sorted(reasons.items(), key=lambda kv: -kv[1])))
    print(f"  {len(undetermined)} NESdb proteins cited for these papers have no mapped NES (undetermined) - not scored")
    row_checks = defaultdict(int)
    for check, _ in row_uniprot:
        if check:
            row_checks[check] += 1
    location_quality = defaultdict(int)
    for r in signal_rows:
        if r[8]:
            location_quality[r[8]] += 1
    print("\nUniProt check per row: " + ", ".join(f"{k} {v}" for k, v in sorted(row_checks.items(), key=lambda kv: -kv[1])))
    if location_quality:
        print("  Signals found by location only: "
              + ", ".join(f"{k} {v}" for k, v in sorted(location_quality.items(), key=lambda kv: -kv[1])))

    # Precision and recall. Per column, over the cells NESdb has a value for: a filled cell is TRUE when it
    # states NESdb's value (the rules' hit, or Gemini's verdict on a rule miss) and FALSE when not;
    # an empty cell is no answer - left out of precision, a miss for recall.
    def ratio(a: int, b: int) -> str:
        return f"{a}/{b} ({a / b:.0%})" if b else ""

    def f1(tp: int, predicted: int, gold: int) -> str:
        p, r = (tp / predicted if predicted else 0), (tp / gold if gold else 0)
        return f"{2 * p * r / (p + r):.0%}" if p + r else ""

    pr_rows = []
    print("\nPrecision / recall per column (cells NESdb has a value for; empty CSV cells count only against recall)")
    for col in mapping:
        if mapping[col] in ("mutations", "mutations_export", "mutations_crm1"):
            # Mutations are counted per mutation, per NES: the mutations all rows of the NES give, pooled.
            # TRUE = a mutation NESdb lists for the NES, FALSE = one NESdb doesn't list, Empty = NESdb's
            # mutations no row gave.
            expected, given = {}, defaultdict(set)
            for i, best in enumerate(row_results):
                if not best or best[2][col][1] not in (True, False):
                    continue
                expected[best[1]["nes_id"]] = mutation_set(best[2][col][0])
                given[best[1]["nes_id"]] |= mutation_set(rows[i][col])
            tp = sum(len(given[n] & e) for n, e in expected.items())
            fp = sum(len(given[n] - e) for n, e in expected.items())
            missed = sum(len(e - given[n]) for n, e in expected.items())
            pr_rows.append(["Column", col, mapping[col], tp, fp, missed, ratio(tp, tp + fp), ratio(tp, tp + missed),
                            f1(tp, tp + fp, tp + missed),
                            f"per mutation, over {len(expected)} NES (rows of an NES pooled); Empty = NESdb mutations missed", ""])
            print(f"  {col}: precision {ratio(tp, tp + fp) or '-'}, recall {ratio(tp, tp + missed) or '-'}"
                  f" (per mutation over {len(expected)} NES: TRUE {tp}, FALSE {fp}, missed {missed})")
            continue
        tp = fp = empty = by_llm = 0
        for i, best in enumerate(row_results):
            if not best or best[2][col][1] not in (True, False):
                continue
            if not has_value(rows[i][col]):
                empty += 1
            elif best[2][col][1]:
                tp += 1
            else:
                fp += 1
            by_llm += (i, col) in judged
        predicted, gold = tp + fp, tp + fp + empty
        note = "from UniProt, not the paper" if mapping[col] in EXTERNAL_FIELDS and not args.score_external else ""
        pr_rows.append(["Column", col, mapping[col], tp, fp, empty, ratio(tp, predicted), ratio(tp, gold),
                        f1(tp, predicted, gold), f"{by_llm} of {predicted} filled cells by Gemini", note])
        print(f"  {col}: precision {ratio(tp, predicted) or '-'}, recall {ratio(tp, gold) or '-'}"
              f" (TRUE {tp}, FALSE {fp}, empty {empty}; Gemini judged {by_llm})" + (f" - {note}" if note else ""))

    # NESs. Precision per row that gives an NES of an NESdb protein with mapped NESs: TRUE when it is one of
    # NESdb's NESs, FALSE when it is none of them (an extra NES - NESdb may simply not list it). Rows about
    # another species/protein, rows giving no NES and proteins NESdb has no mapped NES for are left out.
    # Recall per NES NESdb cites these papers for, per paper and per distinct NES.
    seq_rows, loc_rows, extra_rows = classes["sequence"], classes["location"], classes[EXTRA_NES]
    nes_given = seq_rows + loc_rows + extra_rows
    best_signal = {}
    for r in signal_rows:
        key = (r[2], r[4])
        best_signal[key] = max(best_signal.get(key, 0), signal_rank.get(r[5], 0))
    distinct = defaultdict(int)
    for rank in best_signal.values():
        distinct[rank] += 1
    pairs_seq, pairs_loc = statuses["sequence"], statuses["location"]
    for label, true_rows, true_pairs, true_distinct in [
            ("by sequence", seq_rows, pairs_seq, distinct[2]),
            ("by sequence or location", seq_rows + loc_rows, pairs_seq + pairs_loc, distinct[2] + distinct[1])]:
        pr_rows.append(["NES rows", f"precision {label}", "", true_rows, nes_given - true_rows, "",
                        ratio(true_rows, nes_given), "", "", f"{extra_rows} rows give an NES NESdb doesn't list", ""])
        pr_rows.append(["NES per paper", f"recall {label}", "", true_pairs, len(signal_rows) - true_pairs, "", "",
                        ratio(true_pairs, len(signal_rows)), "", "an NES counts once per paper NESdb cites for it", ""])
        pr_rows.append(["NES distinct", f"recall {label}", "", true_distinct, len(best_signal) - true_distinct, "", "",
                        ratio(true_distinct, len(best_signal)), "", "found in at least one of its papers", ""])
    print(f"\nNES precision (rows giving an NES): by sequence {ratio(seq_rows, nes_given) or '-'}, "
          f"with location {ratio(seq_rows + loc_rows, nes_given) or '-'} ({extra_rows} rows give an NES NESdb doesn't list)")
    print(f"NES recall: per paper {ratio(pairs_seq, len(signal_rows)) or '-'} by sequence, "
          f"{ratio(pairs_seq + pairs_loc, len(signal_rows)) or '-'} with location; distinct NESs "
          f"{ratio(distinct[2], len(best_signal)) or '-'} by sequence, "
          f"{ratio(distinct[2] + distinct[1], len(best_signal)) or '-'} with location")
    with (out_dir / f"{stem}_precision_recall.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Section", "Metric", "NESdb Field", "TRUE", "FALSE", "Empty", "Precision", "Recall", "F1",
                    "Judged / Note", "Note"])
        w.writerows(pr_rows)

    # The same summary as a table, with how each number was reached.
    summary = [["Rows", "CSV rows", len(rows), ""],
               ["Rows", "Matched to an NES NESdb cites the row's paper for", hows.count("cited"), ""],
               ["Rows", "Protein in NESdb, paper not cited for it", hows.count("name only"),
                "not scored" + (" (scored: --include-uncited)" if args.include_uncited else "")],
               ["Rows", "Not in NESdb", hows.count(""), ""]]
    for col in mapping:
        hits, total = col_hits[col]
        external = mapping[col] in EXTERNAL_FIELDS and not args.score_external
        col_got, col_n = col_nes_hits.get(col, (0, 0))
        summary.append(["Recovered per column, per NES", col,
                        f"{col_got}/{col_n}" + (f" ({col_got / col_n:.0%})" if col_n else ""),
                        "an NES counts once: recovered if any of its rows recovered it"])
        p_got, p_n = paper_col_hits.get(col, (0, 0))
        summary.append(["Recovered per column, per NESdb NES per paper", col,
                        f"{p_got}/{p_n}" + (f" ({p_got / p_n:.0%})" if p_n else ""),
                        "every NES NESdb cites an uploaded paper for (papers with no rows included) with a value "
                        "in this field; recovered if a row of that paper about that NES recovered it"
                        + ("; counted per mutation, once per distinct NES" if paper_col_extra.get(col) is not None else "")])
        if paper_col_extra.get(col) is not None:
            summary.append(["Mutations given that NESdb does not list, per NESdb NES per paper", col,
                            str(paper_col_extra[col]), "for precision on the same pairs: TRUE / (TRUE + this)"])
        summary.append(["Recovered per column, per row", col, f"{hits}/{total}" + (f" ({hits / total:.0%})" if total else ""),
                        f"NESdb field: {mapping[col]}" + ("; from UniProt, not the paper - not in totals" if external else "")])
    if nes_rates:
        summary += [["Per NES", "NES IDs scored", len(nes_rates), ""],
                    ["Per NES", "Average share of fields recovered", f"{mean:.0%}", "every NES weighs the same"],
                    ["Per NES", "Median share of fields recovered", f"{median:.0%}", ""],
                    ["Per NES", "Pooled fields recovered", f"{nes_got}/{nes_total} ({nes_got / nes_total:.0%})",
                     "every NESdb field weighs the same"]]
    match_notes = {
        "sequence": "the row's peptide shares 8+ residues (or all of a shorter one) with this NESdb NES",
        "location": "only the row's residue range overlaps NESdb's start-end numbers (NESdb numbers residues on its "
                    "UniProt sequence) - see the UniProt check for what the protein has at that range",
        EXTRA_NES: "the row gives an NES that is none of NESdb's for this protein - NES-specific columns not compared",
        OTHER_PROTEIN: "the row's organism or UniProt ID contradicts NESdb's (e.g. an ortholog) - row not scored",
        NO_NES_GIVEN: "the row has no peptide or residue range",
        NESDB_UNDETERMINED: "NESdb has no mapped NES for this protein",
    }
    for kind, n in sorted(classes.items(), key=lambda kv: -kv[1]):
        summary.append(["Rows by NES match", kind, n, match_notes.get(kind, "")])
    summary.append(["Per NESdb signal", "Signals NESdb cites these papers for", len(signal_rows), f"{len(papers)} papers"])
    for status, n in sorted(statuses.items(), key=lambda kv: -kv[1]):
        summary.append(["Per NESdb signal", status, n, match_notes.get(status, "")])
    for reason, n in sorted(reasons.items(), key=lambda kv: -kv[1]):
        summary.append(["Not found by sequence", reason, n, "letters of the paper text, ignoring spaces and line breaks"])
    summary.append(["Per NESdb signal", "Proteins with no mapped NES in NESdb", len(undetermined), "not scored"])
    check_notes = {
        PEPTIDE_AT_RESIDUES: "the row's peptide is in the protein at the residue numbers the row gives",
        NUMBERING_DIFFERS: "the row's peptide is in the protein but at other numbers (another isoform or numbering)",
        PEPTIDE_IN_PROTEIN: "the row's peptide is in the protein; the row gives no residue numbers",
        PEPTIDE_NOT_IN_PROTEIN: "the row's peptide is not in NESdb's protein: an ortholog, a mutant or a wrong extraction",
        RANGE_IS_NES: "no peptide; the protein's residues at the row's range are NESdb's NES",
        RANGE_TOO_WIDE: "no peptide; the range holds NESdb's NES but is more than twice as long",
        RANGE_SMALL_OVERLAP: "no peptide; the range shares fewer than 8 residues with NESdb's NES",
        RANGE_RESIDUES: "no peptide; the protein's residues at the row's range (an NES NESdb doesn't list)",
        RANGE_OUTSIDE: "the row's range goes past the end of NESdb's protein: numbering of another protein",
        NO_SEQUENCE: "neither NESdb nor UniProt gave a sequence",
    }
    for check, n in sorted(row_checks.items(), key=lambda kv: -kv[1]):
        summary.append(["UniProt check per row", check, n, check_notes.get(check, "")])
    for check, n in sorted(location_quality.items(), key=lambda kv: -kv[1]):
        summary.append(["UniProt check of signals found by location only", check, n, check_notes.get(check, "")])
    with (out_dir / f"{stem}_summary.csv").open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["Section", "Metric", "Value", "Note"])
        w.writerows(summary)

    print(f"\n{len(per_nes)} NES IDs covered. Wrote {stem}.csv, {stem}_per_nes.csv, {stem}_per_signal.csv, "
          f"{stem}_cells.csv, {stem}_precision_recall.csv, {stem}_summary.csv to {out_dir}")


if __name__ == "__main__":
    main()
