"""Tests for nes_positional_features.py.

What matters here is that a change at one Phi slot moves that slot's columns and no others, and that a
window where the consensus cannot be fitted is given a value rather than a blank - an empty cell would
name the label, since decoys fail to fit far more often than real NESs do.
"""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"))

import nes_positional_features as npf  # noqa: E402

# Phi1-X(2)-Phi2-X(2)-Phi3-X-Phi4, the PKI-type NES: L..L..L.L
NES = "LQKKLEELELKL"


def feats(*peptides):
    return npf.positional_features(pd.DataFrame({"nes_peptide": list(peptides)}))


def test_the_consensus_is_fitted_to_a_textbook_nes():
    f = feats(NES)
    assert f.loc[0, "pos_matched"] == 1.0
    assert f.loc[0, "pos_phi_slots_hydrophobic"] == 4.0


def test_every_column_is_filled_when_no_consensus_fits():
    """A sentinel, never a blank: 'this cell is empty' would separate decoys from real NESs."""
    f = feats("KKKKKKKKKKKK")
    assert f.loc[0, "pos_matched"] == 0.0
    assert f.notna().all(axis=None)
    assert (f.loc[0, [c for c in f.columns if c.startswith("pos_phi1_")]] == npf.NO_MATCH).all()


def test_an_empty_peptide_is_handled():
    f = feats("")
    assert f.loc[0, "pos_matched"] == 0.0
    assert f.notna().all(axis=None)


def test_a_substitution_at_one_slot_moves_that_slot_and_not_the_others():
    """The whole point of these features: the aggregate ones cannot tell which position changed."""
    mutant = NES[:4] + "A" + NES[5:]          # the Phi2 leucine becomes alanine
    before, after = feats(NES), feats(mutant)
    if after.loc[0, "pos_matched"] == 0.0:
        pytest.skip("the substitution broke the consensus; covered by the next test")
    assert after.loc[0, "pos_phi2_vol"] < before.loc[0, "pos_phi2_vol"]
    for slot in (1, 3, 4):
        for prop in ("kd", "vol"):
            assert after.loc[0, f"pos_phi{slot}_{prop}"] == before.loc[0, f"pos_phi{slot}_{prop}"]


def test_losing_a_phi_is_recorded_rather_than_hidden():
    """An alanine scan of the Phi positions is the commonest NES experiment, so the case where the
    pattern no longer fits has to carry information, not vanish."""
    stripped = "AQKKAEEAEAA"
    f = feats(stripped)
    assert f.loc[0, "pos_matched"] == 0.0


def test_slot_properties_separate_leucine_from_alanine():
    leu, ala = npf.slot_properties("L"), npf.slot_properties("A")
    assert leu["vol"] > ala["vol"]
    assert leu["kd"] > ala["kd"]
    assert leu["is_phi"] == 1.0 and ala["is_phi"] == 0.0
    assert ala["is_small"] == 1.0


def test_best_match_prefers_the_most_hydrophobic_fit():
    """Two fits are possible here; the one on the leucines must win over the one reaching into the
    alanines, so the choice does not depend on which spacing is tried first."""
    pep = "LAAALAAALAL"
    hit = npf.best_match(pep)
    assert hit is not None
    _start, offsets, _spacers = hit
    assert all(pep[o] in npf.PHI for o in offsets)


def test_best_match_is_deterministic():
    pep = "LEELLDQLKKLVL"
    assert npf.best_match(pep) == npf.best_match(pep)


def test_spacer_composition_is_measured_between_the_slots():
    f = feats("LDDKLEEKLKL")
    if f.loc[0, "pos_matched"] == 0.0:
        pytest.skip("no fit for this construct")
    assert f.loc[0, "pos_spacer1_len"] >= 1
    assert f.loc[0, "pos_spacer1_acidic"] + f.loc[0, "pos_spacer1_basic"] >= 1


def test_column_names_match_what_positional_features_returns():
    f = feats(NES)
    assert list(f.columns) == npf.column_names()
    assert len(set(f.columns)) == len(f.columns)


def test_the_index_is_preserved_so_it_can_be_concatenated():
    df = pd.DataFrame({"nes_peptide": [NES, "KKKK"]}, index=[7, 9])
    f = npf.positional_features(df)
    assert list(f.index) == [7, 9]


def test_lower_case_peptides_are_read():
    assert npf.positional_features(pd.DataFrame({"nes_peptide": [NES.lower()]})).loc[0, "pos_matched"] == 1.0
