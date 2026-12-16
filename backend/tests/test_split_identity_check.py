"""Tests for split_identity_check.py: near-identical protein stretches that cross a split group."""
import importlib.util
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
spec = importlib.util.spec_from_file_location("split_identity_check",
                                              SCRIPTS / "split_identity_check.py")
sic = importlib.util.module_from_spec(spec)
sys.modules["split_identity_check"] = sic
spec.loader.exec_module(sic)

A = "MKVLEDTWQRSNACFGHIYPMKVLEDTWQRSNACFGHIYP"
FILLER = "GGSGGSGGSTTTPPPAAAEEEKKKDDDNNNQQQRRRHHH"


def test_an_identical_stretch_is_found():
    shared = "ACDEFGHIKLMNPQRSTVWY"
    seqs = {"P1": FILLER + shared + FILLER, "P2": A + shared + A}
    pairs, _ = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert len(pairs) == 1
    assert pairs[0]["identity"] == 1.0
    assert pairs[0]["window_a"] == shared


def test_two_mismatches_in_twenty_still_count_as_ninety_percent():
    """The pigeonhole argument the 6-mer seeding rests on: 2 mismatches must still be seeded."""
    shared = "ACDEFGHIKLMNPQRSTVWY"
    mutated = "AWDEFGHIKLMNPQRSTVWF"        # positions 2 and 20 changed
    assert sum(a != b for a, b in zip(shared, mutated)) == 2
    seqs = {"P1": FILLER + shared + FILLER, "P2": A + mutated + A}
    pairs, _ = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert len(pairs) == 1
    assert pairs[0]["identity"] == pytest.approx(0.9)


def test_three_mismatches_fall_below_the_threshold():
    shared = "ACDEFGHIKLMNPQRSTVWY"
    mutated = "AWDEFGHIKLMNPQRSTWWF"        # three changes
    assert sum(a != b for a, b in zip(shared, mutated)) == 3
    seqs = {"P1": FILLER + shared + FILLER, "P2": A + mutated + A}
    pairs, _ = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert pairs == []


def test_unrelated_proteins_produce_nothing():
    seqs = {"P1": A + FILLER, "P2": "WYVTSRQPNMLKIHGFEDCAWYVTSRQPNMLKIHGFEDCA"}
    pairs, _ = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert pairs == []


def test_a_low_complexity_stretch_is_not_called_homology():
    """A His tag or polyQ matches everywhere and means nothing; it must be filtered, and counted."""
    tag = "QQQQQQQQQQQQQQQQQQQQ"
    seqs = {"P1": A + tag + A, "P2": FILLER + tag + FILLER}
    pairs, stats = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert pairs == []
    assert stats["pairs dropped as low-complexity windows"] == 1


def test_entropy_separates_a_repeat_from_a_real_sequence():
    assert sic.entropy("QQQQQQQQQQQQQQQQQQQQ") == 0.0
    assert sic.entropy("ACDEFGHIKLMNPQRSTVWY") > 4.0


def test_a_protein_is_never_paired_with_itself():
    """An internal repeat is not a split-group problem."""
    rep = "ACDEFGHIKLMNPQRSTVWY"
    seqs = {"P1": rep + FILLER + rep}
    pairs, _ = sic.find_pairs(seqs, window=20, identity=0.9, min_entropy=2.0)
    assert pairs == []


def test_the_window_size_is_respected():
    shared = "ACDEFGHIKLMNPQRSTVWYACDEFGHIKL"   # 30 identical residues
    seqs = {"P1": FILLER + shared + FILLER, "P2": A + shared + A}
    for w in (20, 25, 30):
        pairs, _ = sic.find_pairs(seqs, window=w, identity=0.9, min_entropy=2.0)
        assert len(pairs) == 1 and len(pairs[0]["window_a"]) == w


def test_best_window_reports_where_the_match_sits():
    shared = "ACDEFGHIKLMNPQRSTVWY"
    a, b = FILLER + shared, A + shared
    ident, s1, s2 = sic.best_window(a, b, a.index(shared), b.index(shared), 20)
    assert ident == 1.0
    assert a[s1:s1 + 20] == shared and b[s2:s2 + 20] == shared
