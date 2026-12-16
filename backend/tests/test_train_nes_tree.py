"""Tests for the hydrophobic-pattern features of train_nes_tree.py."""
import importlib.util
import math
from pathlib import Path

import pandas as pd

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset" / "train_nes_tree.py"
_spec = importlib.util.spec_from_file_location("train_nes_tree", _SCRIPT)
tnt = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(tnt)


def test_hydrophobic_positions_and_count():
    # L.......L..L.L  -> Phi at 0, 8, 11, 13
    f = tnt.peptide_features("LEQPPAEQLDDLSL")
    assert f["hyd_count"] == 4
    assert f["hyd_first_pos"] == 0
    assert f["hyd_last_pos_rel"] == 1.0
    assert f["hyd_gap_min"] == 2
    assert f["hyd_gap_max"] == 8


def test_first_hydrophobic_position_is_counted_from_the_n_end():
    assert tnt.peptide_features("DDDLAAA")["hyd_first_pos"] == 3
    assert tnt.peptide_features("LDDDAAA")["hyd_first_pos"] == 0


def test_class_1a_spacing_is_detected():
    # Phi-x(3)-Phi-x(2)-Phi-x-Phi: gaps of 4, 3, 2
    f = tnt.peptide_features("LQQQLQQLQL")
    assert f["hyd_spacing_4"] == 1
    assert f["hyd_spacing_3"] == 1


def test_longest_run_of_hydrophobic_residues():
    assert tnt.peptide_features("DDLLLVDD")["hyd_longest_run"] == 4
    assert tnt.peptide_features("DLDLDLDD")["hyd_longest_run"] == 1


def test_charge_and_composition():
    f = tnt.peptide_features("KKRDELLLL")
    assert f["n_pos"] == 3 and f["n_neg"] == 2
    assert f["net_charge"] == 1
    assert f["aa_L"] == 4 / 9


def test_no_peptide_gives_no_features_but_does_not_raise():
    f = tnt.peptide_features("")
    assert math.isnan(f["nes_length"])
    assert "hyd_count" not in f


def test_protein_features_use_the_whole_protein():
    seq = "M" + "D" * 98 + "L"  # 100 aa, 2 of them Phi
    f = tnt.protein_features(seq, 10, 80, "LLLL")
    assert f["protein_length"] == 100
    assert f["prot_hyd_frac"] == 0.02
    assert f["dist_to_n_terminus"] == 10 and f["dist_to_c_terminus"] == 80
    assert f["dist_n_rel"] == 0.1
    # the peptide is far more hydrophobic than its protein
    assert f["nes_kd_mean_minus_prot"] > 0


def test_protein_features_without_a_sequence_leave_length_missing():
    f = tnt.protein_features("", 10, 20, "LLLL")
    assert math.isnan(f["protein_length"])
    assert "prot_hyd_frac" not in f
    assert f["dist_to_n_terminus"] == 10


def test_build_features_is_numeric_and_one_row_per_input_row():
    df = pd.DataFrame({"nes_peptide": ["LQLPPLERLTL", ""],
                       "protein_sequence": ["M" + "A" * 50 + "LQLPPLERLTL", ""],
                       "dist_to_n_terminus": ["51", ""], "dist_to_c_terminus": ["0", ""]})
    X = tnt.build_features(df)
    assert len(X) == 2
    assert X.index.equals(df.index)
    assert all(str(d).startswith("float") for d in X.dtypes)
    assert X.loc[0, "hyd_count"] == 5
