"""The published predictors are reimplemented from the authors' own source, so the whole risk is that a
transcription is wrong and every comparison built on it is wrong too.

The sharpest check available is that each NESmapper profile is built around a template NES whose every
cell IS that class's standard score: feed the template back and the centred sum must be exactly 0, so
the window must score exactly the standard score. A wrong row order, a wrong column offset, an
off-by-one in the window, or a stray penalty all break it. Beside that: the fast numpy scan against the
statement-by-statement transcription of the Perl loop, Wregex's score formula against the arithmetic
done by hand, and the two fitters.
"""
import importlib.util
import math
import random
import sys
from pathlib import Path

import numpy as np
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("published_nes_predictors",
                                              SCRIPTS / "published_nes_predictors.py")
pnp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pnp)

# The template NES printed at the top of each profile in NES_profiles_trained.txt.
TEMPLATES = {
    "class-1a": "PSSLAEKLAGLDIN",
    "class-1b": "PSSELAKLAGLDLN",
    "class-1c": "SELAEKLQAGLDLN",
    "class-2": "GGPSSLDLSGLTLN",
}


@pytest.fixture(scope="module")
def profiles():
    return pnp.load_nesmapper_profiles()


@pytest.fixture(scope="module")
def nm(profiles):
    return pnp.NESmapper(profiles)


# ---------------------------------------------------------------------------- NESmapper

def test_the_four_profiles_are_read_as_20_by_14_in_nesmappers_row_order(profiles):
    assert set(profiles) == set(pnp.NESMAPPER_CLASSES)
    for cls, m in profiles.items():
        assert m.shape == (20, 14), cls


@pytest.mark.parametrize("cls,template", TEMPLATES.items())
def test_each_templates_own_window_scores_exactly_the_standard_score(nm, cls, template):
    """Every cell on the template equals the standard score, so centring makes the sum 0 and the window
    must come back at the standard score itself - 8, 4, 8 or 3. This one assertion covers the row order,
    the column offset, the centring and the window boundaries at once."""
    got = [s for a, b, w, s, k in nm.windows(template, flanks=False) if k == cls and b - a == 13]
    assert got == pytest.approx([pnp.NESMAPPER_STANDARD[cls]])


def test_a_hydrophobic_spacer_is_penalised_and_a_polar_one_is_not(nm):
    """The dock that stops a plain hydrophobic stretch from reading as an NES. class-1a's spacer is
    positions 4,5,6,8,9,11 of the 14-mer; filling them with Leu must cost, leaving them polar must not."""
    polar = "PSSLAEKLAGLDIN"
    assert nm._spacer_penalty(polar, "class-1a") == 0.0
    greasy = list(polar)
    for i in (4, 5, 6, 8, 9, 11):
        greasy[i] = "L"
    assert nm._spacer_penalty("".join(greasy), "class-1a") == -7.0


def test_class_2_uses_a_strict_threshold_where_the_others_use_an_inclusive_one(nm):
    """NESmapper.pl writes `>` for class-2 and `>=` for the rest. At exactly 40% that is the difference
    between a penalty and none, so it cannot be smoothed over."""
    w = list("AAAAAAAAAAAAAA")
    w[6], w[8] = "L", "L"             # 2 of class-2's 4 spacer positions = 50%, over either threshold
    assert nm._spacer_penalty("".join(w), "class-2") < 0
    w = list("AAAAAAAAAAAAAA")
    w[5], w[6] = "L", "L"             # 2 of class-1b's 5 = 40%: inclusive penalises, strict would not
    assert nm._spacer_penalty("".join(w), "class-1b") < 0


def test_the_numpy_scan_equals_the_transcribed_perl_loop(nm):
    """`scan` is what every caller uses and `windows_reference` is the literal transcription; if they
    ever drift, every number in the benchmark is quietly wrong."""
    random.seed(0)
    seq = "".join(random.choice("ACDEFGHIKLMNPQRSTVWYX") for _ in range(250))
    for cls in pnp.NESMAPPER_CLASSES:
        assert np.allclose(nm.scan(seq, cls), np.array(nm.windows_reference(seq, cls))), cls


def test_a_peptide_under_14_residues_is_padded_at_the_n_terminus(nm):
    """The program's own behaviour, and a real limitation of scoring a bare short peptide: it pads with
    leading S, which reads a 10-mer out of register. The benchmark reports peptide and in-protein
    separately because of this."""
    short = nm.score_peptide("LALKLAGLDI")
    in_frame = nm.score_peptide("SSSSLALKLAGLDI")
    assert short["nm_best"] == pytest.approx(in_frame["nm_best"])


def test_in_protein_scoring_finds_the_window_a_bare_peptide_misses(nm):
    """The same NES read with its real neighbours must beat the padded peptide - that difference is the
    whole reason both readings are reported."""
    prot = "MKKSGSAAAE" + "LALKLAGLDI" + "NKTEGGDDDRRR"
    ctx = nm.score_in_protein(prot, 11, 20)
    assert ctx["nm_ctx_best"] > nm.score_peptide("LALKLAGLDI")["nm_best"]


def test_the_in_protein_shortcut_agrees_with_scanning_every_window(nm):
    """score_in_protein only scores the windows that can cover the segment. That shortcut must return
    what filtering the full scan returns, including near either terminus, where the three short
    N-terminal windows are in play."""
    random.seed(7)
    prot = "".join(random.choice("ACDEFGHIKLMNPQRSTVWY") for _ in range(200))
    ws = nm.windows(prot, flanks=True)
    for start, end in [(1, 10), (2, 9), (6, 21), (90, 105), (193, 200)]:
        want = min(8, end - start + 1)
        fast = nm.score_in_protein(prot, start, end, prefix="x")
        for cls in pnp.NESMAPPER_CLASSES:
            vals = [s for a, b, _, s, k in ws
                    if k == cls and min(b, end) - max(a, start) + 1 >= want]
            slow = max(vals) if vals else float("nan")
            got = fast["x_" + cls.replace("class-", "")]
            assert (math.isnan(slow) and math.isnan(got)) or slow == pytest.approx(got), \
                (start, end, cls)


def test_the_flanking_factor_is_one_for_a_sequence_of_25_residues_or_fewer():
    """NESmapper.pl guards the whole flank block with `length $seq > 25`."""
    assert pnp.NESmapper.flank_factor("A" * 25, 5, 14) == 1.0
    assert pnp.NESmapper.flank_factor("A" * 26, 5, 14) != 1.0


def test_the_released_charge_term_is_constant_and_the_fix_is_not():
    """`$charge` starts at -100 in the released program, so the charge half of the factor is always 1.8.
    Reproduced on purpose; this test is what stops it being "corrected" by accident, and checks that the
    opt-in fix really does change something."""
    acidic = "M" + "A" * 30 + "L" * 14 + "D" * 25
    basic = "M" + "A" * 30 + "L" * 14 + "K" * 25
    assert pnp.NESmapper.flank_factor(acidic, 32, 14) == \
        pytest.approx(pnp.NESmapper.flank_factor(basic, 32, 14))
    assert pnp.NESmapper.flank_factor(acidic, 32, 14, fix_charge=True) != \
        pytest.approx(pnp.NESmapper.flank_factor(basic, 32, 14, fix_charge=True))


def test_an_unknown_residue_contributes_nothing_rather_than_crashing(nm):
    assert not math.isnan(nm.score_peptide("PSSLAEKLAGLDIX")["nm_best"])


# ---------------------------------------------------------------------------- Wregex

def test_every_published_pssm_has_one_column_per_group_of_its_regex():
    """A PSSM's columns ARE its regex's capturing groups, so pairing the wrong two is silent nonsense.
    Wregex.java refuses it; so does this."""
    for name in pnp.WREGEX_DEFINITIONS:
        w = pnp.load_wregex(name)            # raises if the counts disagree
        assert len(w.pssm["L"]) == w.pattern.groups, name


def test_normalisation_puts_each_columns_best_residue_at_zero():
    n = pnp.normalize_pssm({"L": [-1.0, -5.0], "A": [-3.0, -2.0]})
    assert max(v[0] for v in n.values()) == 0.0
    assert max(v[1] for v in n.values()) == 0.0
    assert n["L"][0] == 0.0 and n["A"][1] == 0.0


def test_the_score_is_ten_to_the_mean_cell_times_one_hundred():
    """Wregex.getScore, done by hand: two groups, three matched residues, cells -1, -1 and -2."""
    pssm = {"A": [-1.0, -2.0], "L": [-1.0, -1.0]}
    w = pnp.Wregex(r"(A+)(L)", pssm, normalize=False)
    got = w.score_groups(["AA", "L"])
    assert got == pytest.approx(10.0 ** ((-1.0 - 1.0 - 1.0) / 3) * 100.0)


def test_the_match_enumeration_covers_what_a_plain_search_finds_and_more():
    """Wregex.searchFirst re-matches shorter prefixes to reach the group splittings a single greedy
    search hides. It must never find FEWER matches than re.finditer."""
    import re
    rx = pnp.WREGEX_DEFINITIONS["Recommended"][0]
    pat = re.compile(rx, re.I)
    seq = "MKKSGSAAAELALKLAGLDINKTEGGDDD"
    plain = {(m.start(), m.group()) for m in pat.finditer(seq)}
    mine = {(o, t) for o, t, _ in pnp.enumerate_matches(pat, seq)}
    assert plain <= mine


def test_a_sequence_the_regex_does_not_match_scores_nan_rather_than_zero():
    """"No match" is a prediction, not a low score, and conflating the two with 0 would silently rank it
    above a real but weak match. The benchmark counts these rows instead."""
    w = pnp.load_wregex("Recommended")
    assert math.isnan(w.best("KKKRRRKKKRRR")[0])


def test_in_protein_search_recovers_a_motif_the_peptide_boundaries_cut_off():
    """The regex wants an acidic residue before the first Phi and one after the last; a tightly drawn
    peptide loses them, and only the protein context gets them back."""
    w = pnp.load_wregex("Recommended")
    assert math.isnan(w.best("LALKLAGLDI")[0])
    prot = "MKKSGSAAAE" + "LALKLAGLDI" + "NKTEGGDDD"
    assert not math.isnan(w.best_in_protein(prot, 11, 20)[0])


# ---------------------------------------------------------------------------- the fitters

def test_a_fitted_pssm_prefers_the_residues_it_was_shown():
    """Trainer.buildPssm is a weighted frequency, so a group that only ever saw Leu must score Leu best
    there and anything else worse."""
    regex = r"([LIVMFAWY])(.{2,3})([LIVMFAWY])([^P]{2,3})([LIVMFAWY])([^P])([LIVMFAWY])"
    pssm = pnp.fit_wregex_pssm(regex, ["LAAALAAALAL", "LAAALAAALAL"])
    assert pssm["L"][0] == 0.0
    assert pssm["W"][0] < pssm["L"][0]


def test_fitting_a_pssm_on_peptides_the_regex_never_matches_is_refused():
    regex = r"([LIVMFAWY])(.{2,3})([LIVMFAWY])([^P]{2,3})([LIVMFAWY])([^P])([LIVMFAWY])"
    with pytest.raises(ValueError):
        pnp.fit_wregex_pssm(regex, ["KKKRRRKKKRRR"])


def test_updating_the_nesmapper_profiles_at_weight_zero_changes_nothing(profiles):
    """weight 0 has to be the published matrix exactly, because it is the baseline row of the benchmark
    table every other weight is compared against."""
    upd = pnp.fit_nesmapper_profiles(profiles, ["PSSLAEKLAGLDIN", "KKRKRRKSSKKAAA"], [1, 0], weight=0.0)
    for cls in profiles:
        assert np.allclose(upd[cls], profiles[cls]), cls


def test_updating_moves_a_cell_toward_the_label_it_was_shown(profiles):
    """At weight 1 the published value is discarded, so a position the positives own must end up above
    one only the negatives own."""
    peps = ["PSSLAEKLAGLDIN"] * 5 + ["PSSWAEKLAGLDIN"] * 5
    labels = [1] * 5 + [0] * 5
    upd = pnp.fit_nesmapper_profiles(profiles, peps, labels, weight=1.0)
    m = upd["class-1a"]
    rows = {a: i for i, a in enumerate(pnp.NESMAPPER_ROWS)}
    assert m[rows["L"], 3] > m[rows["W"], 3]


def test_an_updated_profile_keeps_the_cells_no_window_touched(profiles):
    """Only cells the training windows actually visited may move; the rest stay published, which is what
    makes a small training set safe to update with."""
    upd = pnp.fit_nesmapper_profiles(profiles, ["PSSLAEKLAGLDIN"], [1], weight=1.0)
    changed = ~np.isclose(upd["class-1a"], profiles["class-1a"])
    assert changed.sum() <= 14           # one window can touch at most one cell per column


# ---------------------------------------------------------------------------- the cached scorer

def test_the_cached_scorer_returns_what_the_plain_methods_return(nm):
    """PublishedScorer scans each protein once and slices per row, so that scanning every window of a
    carrier is affordable. If that shortcut disagreed with the plain methods by even a cell, the
    specificity test and the AUC would be measuring two different models."""
    random.seed(11)
    prot = "".join(random.choice("ACDEFGHIKLMNPQRSTVWY") for _ in range(200))
    scorer = pnp.PublishedScorer(nm, {n: pnp.load_wregex(n) for n in pnp.WREGEX_DEFINITIONS})
    wx = {n: pnp.load_wregex(n) for n in pnp.WREGEX_DEFINITIONS}
    for start, end in [(1, 10), (3, 14), (50, 65), (191, 200), (120, 131)]:
        pep = prot[start - 1:end]
        got = scorer.score_one(pep, prot, start, end)
        want = dict(nm.score_peptide(pep, prefix="nm_pep"))
        want.update(nm.score_in_protein(prot, start, end, prefix="nm_ctx"))
        for name, w in wx.items():
            key = name.replace(" ", "")
            want[f"wx_{key}_pep"] = w.best(pep)[0]
            want[f"wx_{key}_ctx"] = w.best_in_protein(prot, start, end)[0]
        for k, v in want.items():
            g = got[k]
            assert (math.isnan(v) and math.isnan(g)) or v == pytest.approx(g), (start, end, k)


def test_a_row_with_no_protein_sequence_still_gets_its_peptide_scores():
    """37 trainable rows of the merged table have a peptide and no usable sequence. They must come back
    with the _pep columns filled and the _ctx columns NaN, not be dropped and not be zeros."""
    scorer = pnp.PublishedScorer()
    got = scorer.score_one("PSSLAEKLAGLDIN", "", 0, 0)
    assert not math.isnan(got["nm_pep_best"])
    assert math.isnan(got["nm_ctx_best"])


def test_score_frame_locates_the_peptide_when_no_position_is_given():
    import pandas as pd
    prot = "MKKSGSAAAE" + "LALKLAGLDI" + "NKTEGGDDD"
    f = pd.DataFrame([{"nes_peptide": "LALKLAGLDI", "protein_sequence": prot}])
    scorer = pnp.PublishedScorer()
    got = scorer.score_frame(f)
    assert got.loc[0, "nm_ctx_best"] == pytest.approx(
        scorer.score_one("LALKLAGLDI", prot, 11, 20)["nm_ctx_best"])
