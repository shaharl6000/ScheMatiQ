"""Tests for build_nes_variant_rows.py.

The guards are the point of this script: a variant inherits its parent's credibility, so a predicted NES
must not get in through the back door, and a row whose label contradicts its features must not get in at
all. Each of those has a test here.
"""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"))

import build_nes_variant_rows as bv  # noqa: E402

PROTEIN = "MKLAAALEELSKLLDQLKKRVFEEGGTTTYYYWWWCCCPPPGGGSSSNNNQQQHHHIIIDDD"
#          1-based: L at 3, 7, 10, 13 are inside the window below; L at 14 and 17 are outside
NES_START, NES_END = 2, 13          # 0-based [2, 13) -> residues 3..13
NES_PEPTIDE = PROTEIN[NES_START:NES_END]


def tables(variants_cell, *, boundaries="experiment", classification="NES - reporter", label="1",
           peptide=NES_PEPTIDE):
    """A one-row predictor table and the matching export row."""
    table = pd.DataFrame([{
        "Nes Peptide Sequence": peptide, "Organism": "Homo sapiens", "label": label,
        "uniprot_accession": "P00001", "protein_sequence": PROTEIN, "nes_peptide": peptide,
        "nes_start": NES_START, "nes_end": NES_END, "nes_length": len(peptide),
        "dist_to_n_terminus": NES_START, "dist_to_c_terminus": len(PROTEIN) - NES_END,
        "group_id": "g1", "cluster_id": "c1", "split_group": "s1", "fold": "0", "split": "train",
    }])
    source = pd.DataFrame([{
        "Nes Peptide Sequence": peptide, bv.VARIANTS: variants_cell,
        bv.BOUNDARIES: boundaries, bv.CLASSIFICATION: classification,
        "Source Document": "paper.pdf",
    }])
    return table, source


def build(cell, **kw):
    include_reduced = kw.pop("include_reduced", False)
    table, source = tables(cell, **kw)
    return bv.build(table, source, include_reduced)


# ------------------------------------------------------------------ outcomes

def test_abolished_export_is_a_negative_and_no_change_a_positive():
    cell = ("L7A | " + NES_PEPTIDE.replace("L", "A", 1) + " | Abolished export | x | y"
            " ;; L10A | not given | No change | x | y")
    out, _ = build(cell)
    assert len(out) == 2
    assert list(out["label"]) == ["0", "1"]
    assert list(out["prov_variant_outcome"]) == ["Abolished export", "No change"]


def test_reduced_export_is_left_out_unless_asked_for():
    cell = "L7A | not given | Reduced export | x | y"
    assert build(cell)[0].empty
    out, _ = build(cell, include_reduced=True)
    assert list(out["label"]) == ["0"]


def test_an_uninterpretable_outcome_never_gets_a_label():
    out, why = build("L7A | not given | Not interpretable | x | y")
    assert out.empty
    assert any("outcome not usable" in k for k in why)


# ------------------------------------------------------------------ the prediction guards

def test_a_parent_whose_boundaries_came_from_a_prediction_tool_is_refused():
    """The caution that matters most: a mutation experiment on a segment a predictor chose proves nothing
    about an NES, so none of its variants may enter training."""
    out, why = build("L7A | not given | Abolished export | x | y",
                     boundaries="NES prediction tool (LocNES)")
    assert out.empty
    assert why["parent's NES boundaries came from a prediction tool"] == 1


def test_a_parent_classified_predicted_only_is_refused():
    out, why = build("L7A | not given | Abolished export | x | y", classification="Predicted only")
    assert out.empty
    assert why["parent is classified 'Predicted only'"] == 1


def test_a_parent_that_is_not_a_labelled_positive_is_refused():
    for label in ("0", ""):
        out, why = build("L7A | not given | Abolished export | x | y", label=label)
        assert out.empty, f"label {label!r} should not yield variants"
        assert why["parent is not a labelled positive NES"] == 1


# ------------------------------------------------------------------ rebuilding from the protein

def test_a_substitution_is_applied_to_the_protein_and_cut_to_the_window():
    out, _ = build("L7A | not given | Abolished export | x | y")
    assert len(out) == 1
    expected = (PROTEIN[:6] + "A" + PROTEIN[7:])[NES_START:NES_END]
    assert out.loc[0, "nes_peptide"] == expected
    assert out.loc[0, "prov_sequence_source"] == "rebuilt from the protein sequence"


def test_several_substitutions_at_once_are_all_applied():
    out, _ = build("L7A/L10A/L13A | not given | Abolished export | x | y")
    mutated = list(PROTEIN)
    for pos in (7, 10, 13):
        mutated[pos - 1] = "A"
    expected = "".join(mutated)[NES_START:NES_END]
    assert out.loc[0, "nes_peptide"] == expected


def test_a_notation_that_names_the_wrong_residue_is_refused():
    """The self-check: if the protein does not carry that residue there, the paper numbered from another
    isoform and nothing can be rebuilt."""
    out, why = build("K7A | not given | Abolished export | x | y")
    assert out.empty
    assert any("another isoform" in k for k in why)


def test_a_mutation_outside_the_nes_window_is_refused():
    """Its window would be the parent's window unchanged, so the table would hold one sequence labelled
    both 1 and 0."""
    out, why = build("L14A | not given | Abolished export | x | y")
    assert out.empty
    assert any("outside the NES segment" in k for k in why)


def test_a_deletion_is_refused_because_it_changes_the_length():
    out, why = build("delta 5-9 | not given | Abolished export | x | y")
    assert out.empty
    assert why["a deletion, which changes the window's length"] == 1


def test_a_printed_sequence_is_preferred_over_rebuilding():
    printed = "AAAAAAAAAAA"
    out, _ = build(f"L7A | {printed} | Abolished export | x | y")
    assert out.loc[0, "nes_peptide"] == printed
    assert out.loc[0, "prov_sequence_source"] == "printed in the paper"


def test_a_printed_sequence_equal_to_the_parent_is_refused():
    out, why = build(f"L7A | {NES_PEPTIDE} | Abolished export | x | y")
    assert out.empty
    assert why["same sequence as the unmutated parent"] == 1


# ------------------------------------------------------------------ grouping and placement

def test_a_variant_inherits_its_parent_grouping_so_it_cannot_leak():
    out, _ = build("L7A | not given | Abolished export | x | y")
    row = out.loc[0]
    assert (row["split_group"], row["cluster_id"], row["group_id"], row["fold"]) == \
           ("s1", "c1", "g1", "0")


def test_the_placement_follows_the_variant_s_own_length():
    printed = "AAAAAA"
    out, _ = build(f"L7A | {printed} | Abolished export | x | y")
    row = out.loc[0]
    assert row["nes_start"] == NES_START
    assert row["nes_end"] == NES_START + len(printed)
    assert row["dist_to_n_terminus"] == NES_START
    assert row["dist_to_c_terminus"] == len(PROTEIN) - (NES_START + len(printed))


def test_records_are_split_on_the_double_semicolon_and_fields_on_the_pipe():
    recs = bv.parse_records("A1B | SEQ | Abolished export | d | e ;; C2D | not given | No change | d | e")
    assert len(recs) == 2
    assert recs[0][:3] == ["A1B", "SEQ", "Abolished export"]


def test_clean_peptide_rejects_anything_that_is_not_residues():
    assert bv.clean_peptide("not given") == ""
    assert bv.clean_peptide("LL") == ""                      # too short to be a segment
    assert bv.clean_peptide("residues 12-30") == ""
    assert bv.clean_peptide("lealkkl") == "LEALKKL"


def test_provenance_columns_are_all_present_so_they_can_be_dropped():
    out, _ = build("L7A | not given | Abolished export | x | y")
    assert set(bv.PROVENANCE) <= set(out.columns)
