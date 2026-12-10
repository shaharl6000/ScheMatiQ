"""Tests for nes_accessibility.py: the geometry, and the segment lookup that decides which residues
every number in the output table describes."""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"))

import nes_accessibility as A  # noqa: E402


def atom(serial: int, name: str, resname: str, resnum: int, x: float, y: float, z: float,
         plddt: float = 90.0, element: str = "C") -> str:
    """One PDB ATOM line in the fixed columns AlphaFold writes, pLDDT in the B-factor field."""
    return (f"ATOM  {serial:5d} {name:<4s}{resname:>4s} A{resnum:4d}    "
            f"{x:8.3f}{y:8.3f}{z:8.3f}  1.00{plddt:6.2f}          {element:>2s}")


def one_residue(resname: str = "LEU", plddt: float = 90.0) -> str:
    """A residue far from everything, so its atoms are fully solvent exposed."""
    return "\n".join([
        atom(1, "N", resname, 1, 0.0, 0.0, 0.0, plddt, "N"),
        atom(2, "CA", resname, 1, 10.0, 0.0, 0.0, plddt, "C"),
        atom(3, "C", resname, 1, 20.0, 0.0, 0.0, plddt, "C"),
        atom(4, "O", resname, 1, 30.0, 0.0, 0.0, plddt, "O"),
        atom(5, "CB", resname, 1, 40.0, 0.0, 0.0, plddt, "C"),
    ])


class TestParsing:
    def test_reads_sequence_plddt_and_backbone(self):
        m = A.parse_pdb(one_residue("LEU", 77.5))
        assert m["sequence"] == "L"
        assert m["plddt"].tolist() == [77.5]
        # Four backbone atoms (N, CA, C, O) and one side-chain atom (CB).
        assert m["is_side"].tolist() == [False, False, False, False, True]
        assert m["radius"].tolist() == [1.55, 1.70, 1.70, 1.52, 1.70]

    def test_hydrogens_are_dropped(self):
        pdb = one_residue() + "\n" + atom(6, "HB1", "LEU", 1, 41.0, 0.0, 0.0, 90.0, "H")
        assert len(A.parse_pdb(pdb)["xyz"]) == 5

    def test_unknown_residue_becomes_x(self):
        assert A.parse_pdb(one_residue("UNK"))["sequence"] == "X"


class TestGeometry:
    def test_sphere_points_are_on_the_unit_sphere(self):
        p = A.sphere_points(200)
        assert np.allclose(np.linalg.norm(p, axis=1), 1.0)

    def test_lone_atom_has_the_full_sphere_of_area(self):
        """A single carbon with nothing near it must expose 4*pi*(r + probe)^2."""
        m = A.parse_pdb(atom(1, "CA", "GLY", 1, 0.0, 0.0, 0.0))
        expected = 4 * np.pi * (1.70 + 1.4) ** 2
        assert A.atom_sasa(m, 400).sum() == pytest.approx(expected, rel=0.01)

    def test_two_touching_atoms_expose_less_than_two_lone_ones(self):
        apart = A.parse_pdb("\n".join([atom(1, "CA", "GLY", 1, 0.0, 0.0, 0.0),
                                       atom(2, "CA", "GLY", 2, 50.0, 0.0, 0.0)]))
        close = A.parse_pdb("\n".join([atom(1, "CA", "GLY", 1, 0.0, 0.0, 0.0),
                                       atom(2, "CA", "GLY", 2, 2.0, 0.0, 0.0)]))
        assert A.atom_sasa(close, 400).sum() < 0.8 * A.atom_sasa(apart, 400).sum()

    def test_buried_atom_is_fully_occluded(self):
        """An atom at the centre of a shell of neighbours has no accessible surface left."""
        lines = [atom(1, "CA", "GLY", 1, 0.0, 0.0, 0.0)]
        for i, v in enumerate(A.sphere_points(60) * 3.0, start=2):
            lines.append(atom(i, "CA", "GLY", i, *v))
        m = A.parse_pdb("\n".join(lines))
        assert A.atom_sasa(m, 400)[0] == pytest.approx(0.0, abs=1.0)

    def test_rsa_of_an_exposed_residue_is_near_or_above_one(self):
        """The Tien maximum is for a residue in an extended tripeptide, so an isolated residue with
        its atoms pulled apart must not come out buried."""
        m = A.parse_pdb(one_residue("LEU"))
        r = A.residue_tables(m, A.atom_sasa(m, 200))
        assert r["rsa"][0] > 0.9

    def test_contacts_count_only_distant_residues(self):
        """Neighbours close in sequence must not register: that is what separates burial in the core
        from the ordinary crowding of a helix."""
        near = "\n".join(atom(i, "CA", "GLY", i, float(i) * 2.0, 0.0, 0.0) for i in range(1, 6))
        assert A.contact_numbers(A.parse_pdb(near), sep=10, cutoff=10.0).tolist() == [0] * 5
        # Twelve residues strung out of reach of each other, except that the last one is laid against
        # the first: 11 apart in the chain, 1 A apart in space, so each sees exactly one contact.
        far = "\n".join(
            [atom(i, "CA", "GLY", i, 21.0 if i == 12 else float(i) * 20.0, 0.0, 0.0)
             for i in range(1, 13)])
        counts = A.contact_numbers(A.parse_pdb(far), sep=10, cutoff=10.0).tolist()
        assert counts == [1] + [0] * 10 + [1]


class TestLocate:
    SEQ = "MKKLLEELAAGGGGLLEELAAQ"

    def test_finds_a_unique_peptide(self):
        assert A.locate("MKK", self.SEQ, None) == 0

    def test_missing_peptide_is_none(self):
        assert A.locate("WWWW", self.SEQ, None) is None
        assert A.locate("", self.SEQ, None) is None

    def test_repeated_peptide_resolved_by_the_hint(self):
        """'LLEELAA' occurs at 3 and 14; the table's placement decides which one is measured."""
        assert self.SEQ.find("LLEELAA") == 3
        assert A.locate("LLEELAA", self.SEQ, 14) == 14
        assert A.locate("LLEELAA", self.SEQ, 3) == 3

    def test_repeated_peptide_without_a_hint_takes_the_first(self):
        assert A.locate("LLEELAA", self.SEQ, None) == 3


class TestSegmentFeatures:
    def _model(self, n: int = 12, resname: str = "LEU"):
        lines = []
        serial = 1
        for res in range(1, n + 1):
            for name, el, off in (("N", "N", 0.0), ("CA", "C", 1.5), ("C", "C", 3.0),
                                  ("O", "O", 4.5), ("CB", "C", 6.0)):
                lines.append(atom(serial, name, resname, res, res * 20.0 + off, 0.0, 0.0,
                                  90.0, el))
                serial += 1
        return A.parse_pdb("\n".join(lines))

    def test_phi_columns_are_filled_when_the_segment_has_phi(self):
        m = self._model(resname="LEU")
        sasa = A.atom_sasa(m, 100)
        out = A.segment_features(m, A.residue_tables(m, sasa), A.helix_flags(m),
                                 A.contact_numbers(m), 0, 10)
        assert out["n_phi_in_segment"] == 10
        assert out["phi_rsa_mean"] is not None
        assert out["af_segment_seq"] == "L" * 10
        assert out["af_segment_start"] == 1

    def test_phi_columns_are_empty_when_there_is_no_phi(self):
        """A segment with no hydrophobic residue has nothing for CRM1 to reach, and the Phi columns
        must stay empty rather than fall back to the whole-segment number, which would mean something
        different from the rest of the column."""
        m = self._model(resname="GLY")
        sasa = A.atom_sasa(m, 100)
        out = A.segment_features(m, A.residue_tables(m, sasa), A.helix_flags(m),
                                 A.contact_numbers(m), 0, 10)
        assert out["n_phi_in_segment"] == 0
        for c in ("phi_rsa_mean", "phi_rsa_max", "phi_sidechain_sasa_mean",
                  "phi_frac_rsa_lt25", "phi_contacts_mean"):
            assert out[c] is None

    def test_plddt_fractions_follow_the_model(self):
        lines, serial = [], 1
        for res in range(1, 5):
            plddt = 30.0 if res <= 2 else 95.0
            for name, el, off in (("N", "N", 0.0), ("CA", "C", 1.5), ("C", "C", 3.0),
                                  ("O", "O", 4.5), ("CB", "C", 6.0)):
                lines.append(atom(serial, name, "LEU", res, res * 20.0 + off, 0.0, 0.0, plddt, el))
                serial += 1
        m = A.parse_pdb("\n".join(lines))
        sasa = A.atom_sasa(m, 100)
        out = A.segment_features(m, A.residue_tables(m, sasa), A.helix_flags(m),
                                 A.contact_numbers(m), 0, 4)
        assert out["frac_plddt_lt50"] == 0.5
        assert out["plddt_min"] == 30.0


class TestPlacementFallback:
    """A real row's peptide comes from a paper and often is not in the AlphaFold sequence, while a
    decoy window is cut out of protein_sequence and always is. Without the fallback these columns
    would be empty for a third of the labelled rows and for no decoy, which separates the two kinds
    of row and so leaks the label."""

    def _fragment(self, n: int = 12):
        lines, serial = [], 1
        for res in range(1, n + 1):
            for name, el, off in (("N", "N", 0.0), ("CA", "C", 1.5), ("C", "C", 3.0),
                                  ("O", "O", 4.5), ("CB", "C", 6.0)):
                lines.append(atom(serial, name, "LEU", res, res * 20.0 + off, 0.0, 0.0, 90.0, el))
                serial += 1
        return {"start": 1, "end": n, "sequence": "L" * n, "pdb": "\n".join(lines)}

    def _rows(self, **over):
        import pandas as pd
        row = {"nes_peptide": "LLLL", "protein_sequence": "L" * 12, "dist_to_n_terminus": "4"}
        row.update(over)
        return pd.DataFrame([row])

    def test_peptide_match_is_preferred(self):
        out = A.analyse_protein([self._fragment()], self._rows())
        assert out[0]["af_covers_segment"] == 1
        assert out[0]["af_located_by"] == "peptide"

    def test_falls_back_to_the_placement(self):
        """The peptide is not in the model, but the table placed it and the model's sequence is the
        very sequence that placement was measured against."""
        rows = self._rows(nes_peptide="WWWW")
        out = A.analyse_protein([self._fragment()], rows)
        assert out[0]["af_covers_segment"] == 1
        assert out[0]["af_located_by"] == "placement"
        assert out[0]["af_segment_start"] == 5

    def test_no_fallback_when_the_sequence_differs(self):
        """A different sequence means the offset counts from somewhere else, so using it would
        measure the wrong residues and report them as if they were the right ones."""
        rows = self._rows(nes_peptide="WWWW", protein_sequence="MM" + "L" * 12)
        out = A.analyse_protein([self._fragment()], rows)
        assert out[0]["af_covers_segment"] == 0
        assert out[0]["af_note"] == "peptide not in the AlphaFold sequence"

    def test_no_fallback_without_a_placement(self):
        rows = self._rows(nes_peptide="WWWW", dist_to_n_terminus="")
        out = A.analyse_protein([self._fragment()], rows)
        assert out[0]["af_covers_segment"] == 0

    def test_placement_running_off_the_end_is_refused(self):
        rows = self._rows(nes_peptide="WWWW", dist_to_n_terminus="11")
        out = A.analyse_protein([self._fragment()], rows)
        assert out[0]["af_covers_segment"] == 0
