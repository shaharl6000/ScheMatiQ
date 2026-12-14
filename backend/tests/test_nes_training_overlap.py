"""Parsing two reference databases and deciding what counts as "the same NES".

The number this script exists to produce - how much of our table the published tools could already have
seen - is only as good as those two things, and both are quiet failures: a parser that drops records
reports too little overlap, and a match rule that is too loose reports too much.
"""
import importlib.util
import json
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("nes_training_overlap", SCRIPTS / "nes_training_overlap.py")
ov = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ov)

# One NESbase record, in the layout the real file uses: all sequence rows first, then all annotation
# rows, each carrying a running position that has to be stripped before the two are laid against each
# other. A dot is "not an NES", `M` a residue a paper mutated, `a` the rest of the signal.
NESBASE_RECORD = """<pre>
NES-accession:\tNES-0001
Protein:\tcAMP-dependent Protein Kinase Inhibitor
Organism:\tHomo sapiens (Human).
DB_reference:\tSWISS-PROT P04541, IPKA_HUMAN.
Sequence:\t94 aa
TDVETTYADFIASGRTGRRNAIHDILVSSASGNSNELALKLAGLDINKTEGEEDAQRSSTEQSGEAQGEAAKSES        74
AAAAAAAAAAAAAAAAAAAA
....................................MaMaMaaMaM.............................        74
....................
//
</pre>"""


def test_a_nesbase_record_yields_the_marked_residues_as_the_nes(tmp_path):
    p = tmp_path / "db.html"
    p.write_text(NESBASE_RECORD, encoding="utf-8")
    got = ov.parse_nesbase(p)
    assert len(got) == 1
    assert got[0]["accession"] == "P04541"
    # positions 37-46 of the sequence, which is the NES Wen et al. mapped
    assert got[0]["peptide"] == "LALKLAGLDI"


def test_the_running_position_numbers_do_not_shift_the_frame(tmp_path):
    """An off-by-eighty: if the trailing `74` were left on the sequence row but not the annotation row,
    the two would be laid against each other misaligned and the peptide would come out wrong."""
    p = tmp_path / "db.html"
    p.write_text(NESBASE_RECORD, encoding="utf-8")
    got = ov.parse_nesbase(p)
    assert "LALKLAGLDI" in got[0]["peptide"]


def test_a_record_citing_trembl_instead_of_swissprot_is_kept(tmp_path):
    """15 of NESbase's 78 entries cite TrEMBL or GenBank. Dropping them would understate the overlap,
    which is the direction that flatters our own data."""
    p = tmp_path / "db.html"
    p.write_text(NESBASE_RECORD.replace("SWISS-PROT P04541", "TrEMBL Q9W639"), encoding="utf-8")
    got = ov.parse_nesbase(p)
    assert len(got) == 1 and got[0]["accession"] == "Q9W639"


def test_a_genbank_only_record_keeps_its_peptide_with_no_accession(tmp_path):
    """It cannot be matched to our table by protein, but its peptide still counts under
    --ignore-accession, so it must not be thrown away."""
    p = tmp_path / "db.html"
    p.write_text(NESBASE_RECORD.replace("SWISS-PROT P04541,", "GenBank AF062338.1"), encoding="utf-8")
    got = ov.parse_nesbase(p)
    assert len(got) == 1 and got[0]["accession"] == "" and got[0]["peptide"] == "LALKLAGLDI"


def test_nesdb_entries_are_cut_from_their_sequence_by_their_signal_ranges(tmp_path):
    p = tmp_path / "nesdb.json"
    p.write_text(json.dumps([
        {"uniprot": "P04637", "sequence": "AAAAALQLPPLERLTLBBBBB".replace("B", "C"),
         "signals": [{"start": 6, "end": 16}], "name": "TP53"},
        {"uniprot": "Q00001", "sequence": "MMMM", "signals": [], "name": "no signal"},
    ]), encoding="utf-8")
    got = ov.parse_nesdb(p)
    peps = {g["accession"]: g["peptide"] for g in got}
    assert peps["P04637"] == "LQLPPLERLTL"
    # an entry with no mapped signal still contributes its protein, with an empty peptide
    assert peps["Q00001"] == ""


def test_nesdb_accepts_a_range_written_as_text(tmp_path):
    p = tmp_path / "nesdb.json"
    p.write_text(json.dumps([{"uniprot": "P04637", "sequence": "AAAAALQLPPLERLTLCCCCC",
                              "signals": ["6-16"], "name": "TP53"}]), encoding="utf-8")
    assert ov.parse_nesdb(p)[0]["peptide"] == "LQLPPLERLTL"


# ---------------------------------------------------------------------------- the match rule

def test_a_tighter_boundary_around_the_same_signal_still_counts():
    """A paper that called the NES LALKLAGLDI and one that called it ELALKLAGLDINK have not found two
    different NESs, and counting them as such would overstate how much of our data is new."""
    assert ov.shares_stretch("LALKLAGLDI", "ELALKLAGLDINK", 8)
    assert ov.shares_stretch("ELALKLAGLDINK", "LALKLAGLDI", 8)


def test_a_peptide_shorter_than_the_threshold_is_compared_whole():
    """The threshold is capped at the shorter peptide, so a 6-mer inside a 15-mer counts rather than
    being unmatchable by construction."""
    assert ov.shares_stretch("LQLRL", "AALQLRLAAAAAAAA", 8)


def test_two_different_nesss_of_one_protein_do_not_match():
    assert not ov.shares_stretch("LQLPPLERLTL", "MEELSQALASSFSV", 8)


def test_a_short_shared_run_is_not_a_match():
    """Seven shared residues is under the threshold - the rule has to be strict enough that incidental
    hydrophobic runs do not read as the same signal."""
    assert not ov.shares_stretch("AAALLLLLLLCCC", "GGGLLLLLLLTTT", 8)
    assert ov.shares_stretch("AAALLLLLLLLCCC", "GGGLLLLLLLLTTT", 8)


def test_an_empty_peptide_never_matches():
    assert not ov.shares_stretch("", "LALKLAGLDI", 8)
    assert not ov.shares_stretch("LALKLAGLDI", "", 8)
