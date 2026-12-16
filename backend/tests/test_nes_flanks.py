"""The flank columns are cut with the table's own coordinates, so the arithmetic is the whole risk: an
off-by-one puts the first residue of the NES into its own flank, which would feed the model a piece of
the thing it is predicting."""
import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("build_nes_flanks", SCRIPTS / "build_nes_flanks.py")
fl = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fl)

PROT = "AAAAACCCCC" + "LQLPPLERLTL" + "GGGGGTTTTT" + "WWWWW"   # 10 + 11 + 10 + 5


def row(seq=PROT, pep="LQLPPLERLTL", s=10, **kw):
    r = {"protein_sequence": seq, "nes_peptide": pep,
         "dist_to_n_terminus": str(s), "dist_to_c_terminus": str(len(seq) - s - len(pep)),
         "uniprot_accession": "P00001"}
    r.update(kw)
    return r


def test_flanks_are_the_residues_either_side_and_exclude_the_nes():
    f = fl.flanks(pd.DataFrame([row()]))
    assert f.loc[0, "nes_flank_left"] == "AAAAACCCCC"
    assert f.loc[0, "nes_flank_right"] == "GGGGGTTTTT"
    # the boundary: neither flank may contain any residue of the NES
    assert "LQLPPLERLTL" not in f.loc[0, "nes_flank_left"] + f.loc[0, "nes_flank_right"]
    assert not f.loc[0, "nes_flank_left"].endswith("L")
    assert not f.loc[0, "nes_flank_right"].startswith("L")


def test_flank_width_is_honoured():
    f = fl.flanks(pd.DataFrame([row()]), width=4)
    assert f.loc[0, "nes_flank_left"] == "CCCC"
    assert f.loc[0, "nes_flank_right"] == "GGGG"


def test_a_nes_at_the_n_terminus_gets_a_short_left_flank():
    seq = "LQLPPLERLTL" + "GGGGGTTTTT"
    f = fl.flanks(pd.DataFrame([row(seq=seq, s=0)]))
    assert f.loc[0, "nes_flank_left"] == "" and f.loc[0, "flank_left_len"] == 0
    assert f.loc[0, "nes_flank_right"] == "GGGGGTTTTT"
    assert "N terminus" in f.loc[0, "flank_note"]


def test_a_nes_at_the_c_terminus_gets_a_short_right_flank():
    seq = "AAAAACCCCC" + "LQLPPLERLTL" + "GG"
    f = fl.flanks(pd.DataFrame([row(seq=seq, s=10)]))
    assert f.loc[0, "nes_flank_right"] == "GG" and f.loc[0, "flank_right_len"] == 2
    assert "C terminus" in f.loc[0, "flank_note"]


def test_a_row_with_no_protein_match_gets_empty_flanks_and_says_so():
    r = row()
    r["protein_sequence"] = ""
    f = fl.flanks(pd.DataFrame([r]))
    assert f.loc[0, "nes_flank_left"] == "" and f.loc[0, "nes_flank_right"] == ""
    assert f.loc[0, "flank_note"] == "no protein coordinates"


@pytest.mark.parametrize("bad", [{"dist_to_n_terminus": ""}, {"dist_to_c_terminus": "oops"},
                                 {"dist_to_n_terminus": "9999"}])
def test_broken_coordinates_are_refused_rather_than_guessed(bad):
    r = row()
    r.update(bad)
    assert fl.coordinates(pd.Series(r)) is None


def test_a_flank_holding_another_rows_nes_is_counted():
    """Two NESs 6 residues apart in one protein: each sits in the other's 10-residue flank. The model
    would then be given a real NES as a feature of another row, so this has to be visible."""
    seq = "AAAAA" + "LQLPPLERLTL" + "KKKKKK" + "LLERLTLSQ" + "GGGGG"
    a = row(seq=seq, pep="LQLPPLERLTL", s=5)
    b = row(seq=seq, pep="LLERLTLSQ", s=5 + 11 + 6)
    df = pd.DataFrame([a, b])
    f = fl.flanks(df)
    n = fl.overlaps_other_nes(df, f)
    assert n.tolist() == [1, 1]


def test_distant_nes_in_the_same_protein_is_not_counted():
    seq = "A" * 5 + "LQLPPLERLTL" + "K" * 60 + "LLERLTLSQ" + "G" * 5
    df = pd.DataFrame([row(seq=seq, pep="LQLPPLERLTL", s=5),
                       row(seq=seq, pep="LLERLTLSQ", s=5 + 11 + 60)])
    assert fl.overlaps_other_nes(df, fl.flanks(df)).tolist() == [0, 0]


def test_a_nes_in_a_different_protein_is_not_counted():
    df = pd.DataFrame([row(uniprot_accession="P00001"),
                       row(uniprot_accession="P00002", pep="GGGGGTTTTT", s=21)])
    assert fl.overlaps_other_nes(df, fl.flanks(df)).tolist() == [0, 0]


def test_main_writes_the_two_columns_for_every_row(tmp_path, monkeypatch, capsys):
    df = pd.DataFrame([row(), row(uniprot_accession="P00002")])
    df["label"] = ["1", "0"]
    df["use_for_training"] = ["True", "True"]
    src = tmp_path / "t.csv"
    df.to_csv(src, index=False)
    monkeypatch.setattr(sys, "argv", ["build_nes_flanks.py", str(src)])
    fl.main()
    out = pd.read_csv(tmp_path / "t_flanks.csv")
    assert len(out) == len(df)
    assert list(out.columns) == ["nes_flank_left", "nes_flank_right", "flank_left_len",
                                 "flank_right_len", "flank_note", "flank_overlaps_other_nes"]
    assert "covers ANOTHER row's annotated NES" in capsys.readouterr().out
