"""The chain's backoff and its log ratio - the parts a wrong implementation would quietly get wrong."""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np

_SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, _SCRIPTS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


M = _load("markov_nes")


def test_order_zero_is_the_composition_model():
    """The claim section 5i rests on: at order 0 the chain is composition and nothing else."""
    seqs = ["LLLLAAAA", "LLLLAAAA", "AAAALLLL"]
    m = M.fit(seqs, 0)
    counts = np.zeros(20)
    for s in seqs:
        for c in s:
            counts[M.IDX[c]] += 1
    expected = counts / counts.sum()
    got = m._dist("")
    # the uniform floor is mixed in by its own weight, so compare the ordering and the dominant mass
    assert np.argmax(got) == np.argmax(expected)
    assert abs(got[M.IDX["L"]] - got[M.IDX["A"]]) < 1e-9       # equal counts, equal probability
    assert got[M.IDX["W"]] > 0, "an unseen residue must keep a floor, not log(0)"


def test_a_context_never_seen_backs_off_instead_of_vanishing():
    m = M.fit(["LLLLLLLL"], 1)
    lp, n = m.logp("WWWWWWWW")
    assert np.isfinite(lp) and n == 8


def test_the_ratio_prefers_sequences_the_foreground_was_fitted_on():
    fg = M.fit(["LQKLDELLQ", "LSELLDKLQ"], 1)
    bg = M.fit(["A" * 200, "G" * 200], 1)
    like_fg, like_bg = M.log_ratio(fg, bg, ["LQKLDELLQ", "AAGGAAGGA"])
    assert like_fg > like_bg


def test_a_longer_context_is_trusted_more_as_its_count_grows():
    """Jelinek-Mercer by count: one observation of a context barely moves it off the backoff, many
    observations take it most of the way to the empirical distribution."""
    rare = M.fit(["LQ"], 1)
    often = M.fit(["LQ"] * 100, 1)
    assert often._dist("L")[M.IDX["Q"]] > rare._dist("L")[M.IDX["Q"]]
    assert often._dist("L")[M.IDX["Q"]] > 0.9


def test_residues_outside_the_alphabet_are_skipped_not_counted():
    a, _ = M.fit(["LQKLDELLQ"], 1).logp("LQKL")
    b, n = M.fit(["LQKLDELLQ"], 1).logp("LQ-KL*")
    assert np.isclose(a, b) and n == 4
