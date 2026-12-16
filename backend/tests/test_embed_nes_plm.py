"""The two things that silently ruin a language-model comparison: residue vectors read off by one, and a
row's vector landing on the wrong row.

Every model in embed_nes_plm.PLMS wraps the sequence differently - ESM puts a token either side, a T5
appends one, ProstT5 prepends `<AA2fold>` as well, and the sentencepiece tokenizers mark a word start with
U+2581. If the wrong tokens are kept, the vectors are shifted and the comparison still prints a plausible
AUC, so the selection is checked here against stubs that reproduce each layout, and the length check is
checked to fire. The alignment tests cover the other half: which table row each vector belongs to, when a
file holds only some rows or holds a row as NaN."""
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))


def _load(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


ep = _load("embed_nes_plm")
cp = _load("compare_plm_embeddings")

PEP = "LQLPPLERLTL"


class StubTok:
    """Tokenizes a spaced or unspaced residue string the way one family does, with `lead` tokens before
    the residues and `tail` after, and an optional sentencepiece word mark."""

    def __init__(self, lead=(), tail=("</s>",), mark=""):
        self.lead, self.tail, self.mark = list(lead), list(tail), mark

    def __call__(self, text, return_tensors=None, add_special_tokens=True):
        import torch
        body = text.replace("<AA2fold> ", "").replace(" ", "")
        self._toks = self.lead + [self.mark + c for c in body] + self.tail
        return {"input_ids": torch.arange(len(self._toks)).unsqueeze(0)}

    def convert_ids_to_tokens(self, ids):
        return self._toks


class StubModel:
    """last_hidden_state[0][i] = (i, i, i): the position is the value, so a shift is visible."""

    def __call__(self, input_ids=None, **kw):
        import torch
        n = input_ids.shape[1]
        v = torch.arange(n, dtype=torch.float32).unsqueeze(1).repeat(1, 3)

        class Out:
            last_hidden_state = v.unsqueeze(0)
        return Out()


@pytest.mark.parametrize("lead,tail,mark,spaced,prefix", [
    (["<cls>"], ["<eos>"], "", False, ""),            # ESM-2
    ([], ["</s>"], "\u2581", True, ""),               # ProtT5 / Ankh, sentencepiece
    (["<AA2fold>"], ["</s>"], "", True, "<AA2fold> "),  # ProstT5
    (["[CLS]"], ["[SEP]"], "", True, ""),             # ProtBert
])
def test_the_residue_vectors_are_the_residues_for_every_layout(lead, tail, mark, spaced, prefix):
    spec = dict(hf="stub", kind="t5", spaced=spaced, prefix=prefix, rare_to_x=False)
    v = ep.residue_vectors(PEP, StubTok(lead, tail, mark), StubModel(), spec)
    assert v.shape == (len(PEP), 3)
    # the first residue sits after the leading tokens, and the last one before the trailing ones
    assert v[0, 0] == len(lead)
    assert v[-1, 0] == len(lead) + len(PEP) - 1


def test_a_tokenizer_that_does_not_give_one_token_per_residue_fails_loudly():
    class Merging(StubTok):
        def __call__(self, text, **kw):
            out = super().__call__(text, **kw)
            self._toks = self._toks[:-3]        # three residues swallowed
            import torch
            return {"input_ids": torch.arange(len(self._toks)).unsqueeze(0)}

    spec = dict(hf="stub", kind="t5", spaced=True, prefix="", rare_to_x=False)
    with pytest.raises(AssertionError, match="residue tokens"):
        ep.residue_vectors(PEP, Merging(), StubModel(), spec)


def test_rare_residues_are_mapped_to_x_so_one_token_stays_one_residue():
    # U, Z, O and B are outside ProtT5's vocabulary; the mapping has to happen before tokenizing or the
    # token count no longer matches the sequence.
    seq = "LQUPPLBRLTL"
    spec = dict(hf="stub", kind="t5", spaced=True, prefix="", rare_to_x=True)
    v = ep.residue_vectors(seq, StubTok(mark="\u2581"), StubModel(), spec)
    assert v.shape == (len(seq), 3)


def test_every_registered_model_has_the_keys_the_reader_uses():
    for name, spec in ep.PLMS.items():
        assert set(spec) >= {"hf", "kind", "spaced", "prefix", "rare_to_x"}, name
        assert spec["kind"] in ("t5", "bert", "esm"), name


# --------------------------------------------------------------- alignment, in compare_plm_embeddings

def _npz(tmp_path, rows, ctx, pep=None):
    p = tmp_path / "m.npz"
    ctx = np.asarray(ctx, dtype=np.float32)
    pep = ctx if pep is None else np.asarray(pep, dtype=np.float32)
    np.savez(p, row=np.asarray(rows), ctx=ctx, pep=pep,
             has_ctx=~np.isnan(ctx).any(1), has_pep=~np.isnan(pep).any(1))
    return p


def test_vectors_are_matched_to_table_rows_by_index_not_by_order(tmp_path):
    # the file holds rows 7 and 3, in that order; row 5 it does not hold at all
    p = _npz(tmp_path, [7, 3], [[1.0, 1.0], [2.0, 2.0]])
    got = cp.read_mean(p, np.array([3, 5, 7]))
    assert got["ctx"].tolist() == [[2.0, 2.0], [0.0, 0.0], [1.0, 1.0]]


def test_a_nan_vector_is_carried_as_zeros_rather_than_dropping_the_row(tmp_path):
    p = _npz(tmp_path, [1, 2], [[np.nan, np.nan], [3.0, 3.0]])
    got = cp.read_mean(p, np.array([1, 2]))
    assert got["ctx"].tolist() == [[0.0, 0.0], [3.0, 3.0]]
    assert len(got["ctx"]) == 2


def test_the_phi_block_puts_each_slot_in_its_own_columns(tmp_path):
    import nes_positional_features as npf
    dim = 2
    mat = np.arange(len(PEP) * dim, dtype=np.float32).reshape(len(PEP), dim)
    block = cp.phi_block([mat], [PEP], dim)
    offsets = npf.best_match(PEP)[1]
    assert block[0, -1] == 1.0                       # the consensus fitted
    for k, o in enumerate(offsets):
        assert block[0, k * dim:(k + 1) * dim].tolist() == mat[o].tolist()


def test_a_window_with_no_consensus_is_zeros_and_flagged_not_dropped():
    dim = 2
    pep = "GGSGGSGGSGG"                               # no four hydrophobic positions to fit
    assert __import__("nes_positional_features").best_match(pep) is None
    block = cp.phi_block([np.ones((len(pep), dim), dtype=np.float32)], [pep], dim)
    assert block.shape == (1, 4 * dim + 1)
    assert block[0].tolist() == [0.0] * (4 * dim + 1)
