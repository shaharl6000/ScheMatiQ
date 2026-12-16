"""The HMM of the NES consensus: does Baum-Welch recover a motif that was planted on purpose?

A likelihood model is easy to write and hard to trust, so the central test here plants a known motif in
background noise and asks the fitted model for it back - its emissions, its spacer lengths, and the
alignment Viterbi puts on a held-out sequence. Everything else checks the properties the score is
supposed to have: that the flanks cancel, so the log-odds does not grow with window length, and that a
sequence carrying no motif at all scores below one that does.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pytest

_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


H = _load("nes_hmm")


def _planted(n: int, rng: np.random.Generator, spacers=(2, 2, 1), motif="LILL") -> list[str]:
    """n sequences of background noise with motif[0]-X(a)-motif[1]-X(b)-motif[2]-X(c)-motif[3] inside.

    The filler draws from the polar residues only, so the planted Phi residues are the only hydrophobics
    and the answer is unambiguous - this test asks whether EM finds a motif it is given, not whether it
    can separate two overlapping ones."""
    filler = "STNQGDEKRP"
    a, b, c = spacers
    out = []
    for _ in range(n):
        flank_n = int(rng.integers(2, 6))
        flank_c = int(rng.integers(2, 6))
        gaps = ["".join(rng.choice(list(filler), size=g)) for g in (a, b, c)]
        core = motif[0] + gaps[0] + motif[1] + gaps[1] + motif[2] + gaps[2] + motif[3]
        out.append("".join(rng.choice(list(filler), size=flank_n)) + core
                   + "".join(rng.choice(list(filler), size=flank_c)))
    return out


def test_em_recovers_a_planted_motif():
    rng = np.random.default_rng(0)
    seqs = _planted(300, rng)
    m = H.NesHmm(background=H.composition(seqs)).fit(H.encode_many(seqs), iters=40)

    # Each Phi state should have put most of its mass on the residue planted in it.
    planted = "LILL"
    for slot, residue in enumerate(planted, start=1):
        dist = m.emit[slot]
        top = H.AAS[int(np.argmax(dist))]
        assert top == residue, f"Phi{slot} learned {top}, not the planted {residue}"
        assert dist[H.IDX[residue]] > 0.5

    # The spacers were planted at 2, 2, 1, so region 1 and 2 should run to a second residue and region
    # 3 should not.
    assert m.params["sp1_2"] > 0.5 and m.params["sp2_2"] > 0.5
    assert m.params["sp3_2"] < 0.5
    # None of them was planted at three.
    assert m.params["sp1_3"] < 0.5 and m.params["sp2_3"] < 0.5


def test_viterbi_finds_the_planted_positions():
    rng = np.random.default_rng(1)
    train = _planted(300, rng)
    m = H.NesHmm(background=H.composition(train)).fit(H.encode_many(train), iters=40)

    held = "STN" + "L" + "GD" + "I" + "EK" + "L" + "R" + "L" + "QQST"
    pos = m.phi_positions(H.encode(held))
    assert pos == [3, 6, 9, 11], f"Viterbi aligned the Phi slots at {pos}"
    assert "".join(held[i] for i in pos) == "LILL"


def test_a_mutant_still_has_a_score_where_the_regex_has_no_fit():
    """The reason the HMM exists: the regex returns None for a window whose Phi positions were mutated,
    while the HMM returns a lower likelihood. Both rows then carry a usable number."""
    pf = _load("nes_positional_features")
    rng = np.random.default_rng(2)
    train = _planted(300, rng)
    m = H.NesHmm(background=H.composition(train)).fit(H.encode_many(train), iters=40)

    wild = "STNLGDIEKLRLQQST"
    mutant = "STNAGDAEKARAQQST"          # every Phi position alanine-scanned away
    assert pf.best_match(wild) is not None
    assert pf.best_match(mutant) is None, "the regex is supposed to fail on this one"

    s_wild, s_mut = H.score_sequences(m, [wild, mutant])
    assert np.isfinite(s_mut), "the HMM must still produce a number"
    assert s_wild > s_mut, f"wild type {s_wild:.2f} did not beat the mutant {s_mut:.2f}"


def test_the_score_does_not_move_when_the_window_is_padded():
    """The property the Kirli set needs: a motif scores the same however wide a window it is found in.

    Three things have to line up for that - the flanks emit the background itself, their length is
    geometric with a FIXED parameter, and log_odds takes the same parameter out again with the null. The
    score is then a statement about the motif's own span and nothing else."""
    rng = np.random.default_rng(3)
    train = _planted(300, rng)
    m = H.NesHmm(background=H.composition(train)).fit(H.encode_many(train), iters=40)

    core = "LGDIEKLRL"
    scores = H.score_sequences(m, [core, "ST" + core + "NQ", "STNQGD" + core + "KRPSTN"])
    assert np.ptp(scores) < 1e-9, f"the score drifted with the padding: {scores}"


def test_a_sequence_with_no_motif_scores_below_one_with_it():
    rng = np.random.default_rng(4)
    train = _planted(300, rng)
    m = H.NesHmm(background=H.composition(train)).fit(H.encode_many(train), iters=40)
    with_motif, without = H.score_sequences(m, ["STNLGDIEKLRLQQST", "STNQGDEKRPSTNQGD"])
    assert with_motif > without


def test_the_log_odds_of_a_batch_matches_one_at_a_time():
    rng = np.random.default_rng(5)
    seqs = _planted(20, rng, spacers=(1, 3, 2))
    m = H.NesHmm(background=H.composition(seqs))
    same_length = [s for s in seqs if len(s) == len(seqs[0])]
    if len(same_length) < 2:
        pytest.skip("no two planted sequences came out the same length")
    batched = m.log_odds(np.stack(H.encode_many(same_length)))
    alone = [m.log_odds(H.encode(s)[None, :])[0] for s in same_length]
    assert np.allclose(batched, alone)


def test_fit_refuses_sequences_too_short_to_carry_the_consensus():
    with pytest.raises(ValueError):
        H.NesHmm().fit(H.encode_many(["LIL", "LLIL"]))
