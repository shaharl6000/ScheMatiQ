"""The anchored block's whole premise is that the frame is right, so the tests are about the frame.

The decisive one ties the decomposition back to the thing it decomposes: the 14 cell values, plus the
spacer penalty, plus the class's standard score, must equal the window score NESmapper itself computes.
If the frame were off by one, or the cells read from the wrong class's matrix, that identity breaks.
"""
import importlib.util
import math
import sys
from pathlib import Path

import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))


def _load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


af = _load("nes_anchor_features")
pnp = _load("published_nes_predictors")

# The PKI-alpha NES, which is the class-1a template's own parent, put inside a protein long enough for
# the in-protein frame to be found.
PROT = "MTDVETTYADFIASGRTGRRNAIHDILVSSASGNSNE" + "LALKLAGLDINKTE" + "GEEDAQRSSTEQSGEAQGEAAKSES"
PEP = "LALKLAGLDINKTE"


@pytest.fixture(scope="module")
def anchorer():
    return af.Anchorer()


def test_the_templates_are_read_from_the_profile_file(anchorer):
    """They are read rather than hard-coded because the Phi pockets are derived from them."""
    assert anchorer.templates["class-1a"] == "PSSLAEKLAGLDIN"
    assert anchorer.templates["class-1b"] == "PSSELAKLAGLDLN"
    assert anchorer.templates["class-1c"] == "SELAEKLQAGLDLN"
    assert anchorer.templates["class-2"] == "GGPSSLDLSGLTLN"


def test_each_class_has_exactly_four_phi_pockets_off_its_own_template(anchorer):
    """A CRM1 NES puts four hydrophobics in four pockets. The pockets are the frame positions that are
    not spacer and that the template fills with one - so this both checks the derivation and documents
    where the pockets are."""
    assert anchorer.phi == {"class-1a": (3, 7, 10, 12), "class-1b": (4, 7, 10, 12),
                            "class-1c": (2, 6, 10, 12), "class-2": (5, 7, 10, 12)}
    for cls, idx in anchorer.phi.items():
        tmpl = anchorer.templates[cls]
        assert all(tmpl[i] in "LIVFM" for i in idx), cls


def test_the_cells_plus_the_penalty_plus_the_standard_score_are_the_window_score(anchorer):
    """The identity that pins the whole block: the decomposition must add back up to NESmapper's own
    number for the same window."""
    start = PROT.index(PEP) + 1
    f = anchorer.describe(PEP, PROT, start, start + len(PEP) - 1)
    cls = next(c for c in pnp.NESMAPPER_CLASSES
               if f[f"anc_is_{c.replace('class-', '')}"] == 1.0)
    total = sum(f[f"anc_cell_{j}"] for j in range(14)) + f["anc_spacer_penalty"] \
        + pnp.NESMAPPER_STANDARD[cls]
    # Compared against the raw scan, which carries no flanking factor - the decomposition is of the
    # score before that factor, and anc_offset is what says which window to compare with.
    i = int(start + f["anc_offset"]) - 1
    want = float(pnp.NESmapper(anchorer.profiles).scan(PROT, cls)[i])
    assert total == pytest.approx(want)


def test_a_real_nes_anchors_on_class_1a_and_fills_its_pockets(anchorer):
    """PKI-alpha is the class-1a template's own parent, so it must come back as class-1a with all four
    pockets hydrophobic. If the frame slipped, the pockets would not be filled."""
    cls, win, _, in_prot, _ = anchorer.frame(PEP, PROT, PROT.index(PEP) + 1,
                                             PROT.index(PEP) + len(PEP))
    assert cls == "class-1a"
    assert in_prot
    assert len(win) == 14
    f = anchorer.describe(PEP, PROT, PROT.index(PEP) + 1, PROT.index(PEP) + len(PEP))
    assert f["anc_phi_pockets_filled"] == 4.0


def test_the_frame_is_taken_from_the_protein_when_there_is_one_and_the_peptide_otherwise(anchorer):
    """NESmapper pads a peptide shorter than 14 residues with leading S and reads it out of register, so
    the in-protein frame is the trustworthy one. Which was used is recorded, not guessed at."""
    assert anchorer.frame(PEP, PROT, PROT.index(PEP) + 1, PROT.index(PEP) + len(PEP))[3] is True
    assert anchorer.frame("LALKLAGLDI", "", 0, 0)[3] is False


def test_the_in_protein_frame_is_not_the_padded_peptide_frame(anchorer):
    """The point of anchoring in context: a 10-mer read alone is padded and lands in a different frame
    from the same 10-mer read inside its protein."""
    a = anchorer.describe("LALKLAGLDI", PROT, PROT.index("LALKLAGLDI") + 1,
                          PROT.index("LALKLAGLDI") + 10)
    b = anchorer.describe("LALKLAGLDI", "", 0, 0)
    assert [a[f"anc_cell_{j}"] for j in range(14)] != [b[f"anc_cell_{j}"] for j in range(14)]


def test_the_provenance_column_is_named_prov_so_the_model_never_reads_it():
    """train_nes_tree.py drops prov_* by name. A column saying which rows had a protein sequence is
    exactly the kind of bookkeeping that would stand in for a label if it were left in."""
    X = af.anchor_features(pd.DataFrame([{"nes_peptide": PEP, "protein_sequence": PROT}]))
    assert "prov_anchor_in_protein" in X.columns
    assert not [c for c in X.columns
                if c.startswith("anc_") and "in_protein" in c]


def test_a_row_with_no_peptide_comes_back_all_nan_rather_than_zero():
    """57 trainable rows of the merged table carry no peptide. Zeros would be read as measurements; NaN
    is what the boosters are given everywhere else in this pipeline."""
    X = af.anchor_features(pd.DataFrame([{"nes_peptide": "", "protein_sequence": PROT}]))
    assert math.isnan(X.loc[0, "anc_cell_0"])
    assert math.isnan(X.loc[0, "anc_phi0_L"])


def test_asking_for_one_block_returns_only_that_block():
    """Each block has to be priceable on its own, which means selecting one must not quietly carry the
    others along."""
    one = af.anchor_features(pd.DataFrame([{"nes_peptide": PEP, "protein_sequence": PROT}]),
                             blocks=("cells",))
    cols = [c for c in one.columns if not c.startswith("prov_")]
    assert cols == [f"anc_cell_{j}" for j in range(14)]


def test_the_default_matrix_is_the_assay_only_one_not_the_programs_default():
    """README 5g measured what that distinction is worth. The default here has to be the clean matrix,
    and this test is what stops it drifting back."""
    a = af.Anchorer()
    b = af.Anchorer(profile_path=af.RESOURCES / "NES_profiles.txt")
    for cls in pnp.NESMAPPER_CLASSES:
        assert (a.profiles[cls] == b.profiles[cls]).all(), cls
    trained = pnp.load_nesmapper_profiles(af.RESOURCES / "NES_profiles_trained.txt")
    assert not all((a.profiles[c] == trained[c]).all() for c in pnp.NESMAPPER_CLASSES)


def test_the_anchor_reads_no_label_column():
    """It is a function of the sequence and a published matrix, so a row's features must not change when
    its label does - which is what makes it safe to compute on held-out rows."""
    base = {"nes_peptide": PEP, "protein_sequence": PROT}
    one = af.anchor_features(pd.DataFrame([dict(base, label="1")]))
    zero = af.anchor_features(pd.DataFrame([dict(base, label="0")]))
    assert one.equals(zero)
