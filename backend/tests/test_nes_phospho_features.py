"""The phospho block exists to answer "can a rejected column be refilled safely", so the tests are
about the two things that would make the answer wrong: a site landing at the wrong residue, and the
study-bias indicator leaking into the features instead of staying a check.
"""
import importlib.util
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("nes_phospho_features", SCRIPTS / "nes_phospho_features.py")
ph = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ph)


def test_the_motif_reports_the_acceptor_not_the_match_start():
    """CK2 is S/T-x-x-D/E. The feature is about where the PHOSPHATE goes, so the position must be the
    serine, not wherever the regex happened to start."""
    seq = "AAASEEDAAA"            # S at 1-based 4, acidic at +3
    sites = ph.motif_sites(seq)
    assert 4 in sites["CK2"]
    assert all(seq[p - 1] in "ST" for p in sites["CK2"])


def test_overlapping_motifs_are_all_found():
    """A run of S/T can carry several sites; a plain finditer would skip the ones inside a match."""
    seq = "SPSPSP"
    assert ph.motif_sites(seq)["PRO"] == [1, 3, 5]


def test_every_kinase_motif_reports_a_legal_acceptor():
    """A regex whose group 1 is in the wrong place would silently put sites on the wrong residues for
    one kinase only, which no single-motif test would catch."""
    rng = np.random.default_rng(0)
    seq = "".join(rng.choice(list("ACDEFGHIKLMNPQRSTVWY"), 400))
    for name, sites in ph.motif_sites(seq).items():
        want = "Y" if name == "TYR" else "ST"
        assert all(seq[p - 1] in want for p in sites), name


def test_n_side_and_c_side_distances_are_kept_apart():
    """A phosphate before the hydrophobic core and one inside it do opposite things, so an unsigned
    nearest-distance would average the effect away. This pins the signs."""
    f = ph._describe([10, 40], start=20, end=30, prot_len=100, tag="u")
    assert f["ph_u_dist_n"] == 10          # 20 - 10
    assert f["ph_u_dist_c"] == 10          # 40 - 30
    assert f["ph_u_inside"] == 0
    assert f["ph_u_dist_nearest"] == 10


def test_a_site_inside_the_segment_is_counted_as_inside_and_not_as_a_distance():
    f = ph._describe([25], start=20, end=30, prot_len=100, tag="u")
    assert f["ph_u_inside"] == 1 and f["ph_u_inside_any"] == 1
    assert np.isnan(f["ph_u_dist_n"]) and np.isnan(f["ph_u_dist_c"])


def test_no_sites_on_one_side_gives_nan_not_zero():
    """Zero would read as "a phosphosite right at the boundary", which is the opposite of the truth."""
    f = ph._describe([40], start=20, end=30, prot_len=100, tag="u")
    assert np.isnan(f["ph_u_dist_n"])
    assert f["ph_u_dist_c"] == 10


def test_the_study_bias_indicators_are_named_prov_so_they_cannot_become_features():
    """prov_ph_u_annotated is how well-studied the protein is. It is reported as a CHECK and the rest of
    the pipeline drops prov_* by name; if it were ever renamed it would become a feature silently."""
    t = pd.DataFrame([{"protein_sequence": "M" + "AGSTQNDEKR" * 8, "nes_peptide": "AGSTQNDEKR",
                       "uniprot_accession": "P1"}])
    blk = ph.phospho_features(t, uniprot={"P1": [5, 60]}, motifs=True)
    assert "prov_ph_u_annotated" in blk.columns
    assert "prov_ph_u_total" in blk.columns
    kept = [c for c in blk.columns if not c.startswith("prov_")]
    assert not any("annotated" in c or "total" in c for c in kept)


def test_the_block_is_filled_wherever_the_sequence_is():
    """The whole point: the ScheMatiQ column was filled for 19% of rows, a computed one is filled for
    every row whose peptide can be located. A regression here would bring back the empty-cell leak."""
    prot = "M" + "AGSTQNDEKR" * 8
    t = pd.DataFrame([{"protein_sequence": prot, "nes_peptide": prot[20:30],
                       "uniprot_accession": "P1"} for _ in range(5)])
    blk = ph.phospho_features(t, uniprot={"P1": [5]}, motifs=True)
    counts = blk.notna().sum(axis=1)
    assert (counts == counts.iloc[0]).all() and counts.iloc[0] > 50


def test_a_row_whose_peptide_is_not_in_the_protein_gets_no_invented_numbers():
    """Better an empty row than a row of zeros: zeros would say "no phosphosites anywhere near", which
    is a claim the data does not support."""
    t = pd.DataFrame([{"protein_sequence": "MAAAAAAAAAA", "nes_peptide": "WWWWW",
                       "uniprot_accession": "P1"}])
    blk = ph.phospho_features(t, uniprot={"P1": [5]}, motifs=True)
    assert blk.notna().sum(axis=1).iloc[0] == 0


def test_an_accession_with_no_annotation_is_a_known_answer_not_a_missing_one():
    """UniProt returning no MOD_RES means "none recorded", which is information. It must not read the
    same as an accession we never asked about."""
    t = pd.DataFrame([{"protein_sequence": "M" + "AGSTQNDEKR" * 8, "nes_peptide": "AGSTQNDEKR",
                       "uniprot_accession": "P1"}])
    blk = ph.phospho_features(t, uniprot={"P1": []}, motifs=False)
    assert blk["prov_ph_u_annotated"].iloc[0] == 0.0
    assert blk["ph_u_inside"].iloc[0] == 0.0


def test_the_cache_is_used_and_the_network_is_not_touched_again(tmp_path, monkeypatch):
    """401 accessions is a lot of requests to repeat by accident."""
    cache = tmp_path / "c.json"
    cache.write_text(json.dumps({"P1": [3, 9], "P2": []}), encoding="utf-8")

    def explode(*a, **k):
        raise AssertionError("went to the network despite a warm cache")
    monkeypatch.setattr(ph.urllib.request, "urlopen", explode)
    got = ph.fetch_uniprot(["P1", "P2"], cache)
    assert got == {"P1": [3, 9], "P2": []}
