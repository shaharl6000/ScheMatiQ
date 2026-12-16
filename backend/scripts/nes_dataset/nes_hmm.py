"""A hidden Markov model of the NES consensus: the regex of nes_positional_features.py, made soft.

Why an HMM and not the chain. markov_nes.py fitted a homogeneous k-th order chain over the peptide and it
only re-derived composition (order 0 = composition 0.617, order 1 against the same background 0.549,
order 2 back at chance, and at most +0.006 as an added column). That was the expected result: a homogeneous chain is position-blind by
construction, and everything measured on this corpus says the position is where the signal is. The Markov
model that KEEPS the position is this one - the consensus itself as the state graph:

    N* - Phi1 - X(1-3) - Phi2 - X(1-3) - Phi3 - X(1-3) - Phi4 - C*

the same Phi1-X(a)-Phi2-X(b)-Phi3-X(c)-Phi4 grid with a, b, c in 1..3 that PATTERNS enumerates, with the
spacers as insert states and free background extension at both ends (N*, C*).

What that buys over the regex, which is the point of building it:

  1. A graded fit instead of a yes/no. The regex fits 76% of table rows but only 16% of the tested mutants,
     because the standard experiment alanine-scans exactly the Phi positions - so for the most informative
     rows in the corpus the consensus features are all NO_MATCH. The HMM always has a likelihood: a mutant
     does not lose its fit, it scores lower.
  2. An alignment for every window, by Viterbi rather than by regex match. The Phi slots can then be read
     off that path, so pos_* style features exist for every row, mutants included.
  3. A likelihood ratio whose flanking states emit the background distribution ITSELF, so the flank
     contributes exactly zero and the score does not grow with window length - the confound that the
     Kirli protein-level set is full of (binders' median 539 aa against non-binders' 320 aa).

It is also NetNES's own model class (la Cour et al. 2004), the one published predictor missing from
benchmark_published_predictors.py because its weights were never released and the DTU server is gone -
with the difference that this one is fitted on our rows, so its score carries no training-set overlap with
them.

Fitted by Baum-Welch on the positive peptides of the training folds only. The background distribution is
FIXED, not trained: it is the amino-acid composition of the training proteins, which is what keeps the
score a log-odds against a real null instead of letting the model explain the motif away in its flanks.
The Phi states are initialised towards LIVFMWC and the spacers at background, so EM starts at the
consensus and refines it rather than hunting for an arbitrary permutation of the states - which also makes
the fit deterministic, as best_match's tie-breaking is.

Usage:
    python backend/scripts/nes_dataset/nes_hmm.py <predictor table CSV> [--out <CSV>] [--per-fold]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_nes_decoys import PHI  # noqa: E402

AAS = "ACDEFGHIKLMNPQRSTVWY"
IDX = {a: i for i, a in enumerate(AAS)}
NEG_INF = -1.0e30

# UniProt's average residue composition, the fallback background when no protein sequences are given.
UNIPROT_BG = np.array([8.25, 1.38, 5.46, 6.72, 3.86, 7.07, 2.27, 5.91, 5.80, 9.65,
                       2.41, 4.06, 4.74, 3.93, 5.53, 6.65, 5.36, 6.85, 1.10, 2.92]) / 100.0

# ---------------------------------------------------------------------------------------------------
# The state graph. Four Phi match states, three spacer regions of up to three insert states each, and a
# background state at either end. Spacer length 1..3 mirrors the (a, b, c) grid of PATTERNS exactly.
# ---------------------------------------------------------------------------------------------------
STATES = ["N", "Phi1", "S1a", "S1b", "S1c", "Phi2", "S2a", "S2b", "S2c",
          "Phi3", "S3a", "S3b", "S3c", "Phi4", "C"]
S = {name: i for i, name in enumerate(STATES)}
N_STATES = len(STATES)

# Which emission distribution each state draws from. 0 is the background, shared by both flanks and
# never re-estimated; 1-4 are the four Phi pockets; 5-7 are the three spacer regions, tied across the
# one to three positions inside a region (60 parameters instead of 180, on 438 sequences).
EMIT_OF = np.array([0, 1, 5, 5, 5, 2, 6, 6, 6, 3, 7, 7, 7, 4, 0])
N_EMIT = 8
PHI_STATES = [S["Phi1"], S["Phi2"], S["Phi3"], S["Phi4"]]
END_STATES = [S["Phi4"], S["C"]]          # a window may end on Phi4 or anywhere in the C flank

# How much flank to expect either side of the motif, as one FIXED geometric parameter. It is deliberately
# not re-estimated: it describes where the paper's authors cut the peptide they printed, not the NES, and
# leaving it free let EM read the annotators' habits (whose windows happen to carry 2-5 spare residues)
# into what is supposed to be a model of the motif.
#
# Fixing it also makes the length bookkeeping come out exactly. Written this way the flank length is
# geometric: a flank of exactly i residues has probability FLANK_STAY**i * (1 - FLANK_STAY), i = 0
# included, at either end. So for a window of length L holding a motif that spans M, every path carries
# (L - M) * log FLANK_STAY from its flanks, and log_odds subtracts L * log FLANK_STAY with the background
# - leaving a score that depends on the motif's own span and not on how wide a window it was found in.
# See test_the_score_does_not_move_when_the_window_is_padded.
FLANK_STAY = 0.9

# The free transition parameters: how far each spacer region runs. Everything else is fixed.
#   sp{i}_2    the spacer of region i runs to a second residue
#   sp{i}_3    ... and to a third
FREE = ("sp1_2", "sp1_3", "sp2_2", "sp2_3", "sp3_2", "sp3_3")


def _default_params() -> dict[str, float]:
    return {"sp1_2": 0.5, "sp1_3": 0.25, "sp2_2": 0.5, "sp2_3": 0.25, "sp3_2": 0.5, "sp3_3": 0.25}


def transitions(p: dict[str, float]) -> list[tuple[int, int, float]]:
    """(from, to, probability) for every edge. Sparse on purpose: each state has at most two successors."""
    e: list[tuple[int, int, float]] = [
        (S["N"], S["N"], FLANK_STAY),
        (S["N"], S["Phi1"], 1.0 - FLANK_STAY),
        (S["Phi4"], S["C"], FLANK_STAY),
        (S["C"], S["C"], FLANK_STAY),
    ]
    for i, (phi, nxt) in enumerate(((S["Phi1"], S["Phi2"]), (S["Phi2"], S["Phi3"]),
                                    (S["Phi3"], S["Phi4"])), start=1):
        a, b, c = S[f"S{i}a"], S[f"S{i}b"], S[f"S{i}c"]
        q2, q3 = p[f"sp{i}_2"], p[f"sp{i}_3"]
        e += [(phi, a, 1.0),
              (a, b, q2), (a, nxt, 1.0 - q2),
              (b, c, q3), (b, nxt, 1.0 - q3),
              (c, nxt, 1.0)]
    return e


def initial(p: dict[str, float]) -> np.ndarray:
    """Where a window starts: in the N flank, or straight on Phi1 when the motif is flush with the end.

    FLANK_STAY here and on the N self-loop is what makes the N flank's length geometric from zero up."""
    pi = np.zeros(N_STATES)
    pi[S["N"]] = FLANK_STAY
    pi[S["Phi1"]] = 1.0 - FLANK_STAY
    return pi


def log_end() -> np.ndarray:
    """log P(the window ends here), per state: only Phi4 and the C flank may be last, and both leave the
    geometric flank with the same 1 - FLANK_STAY, so this adds a constant rather than a length effect."""
    out = np.full(N_STATES, NEG_INF)
    for s in END_STATES:
        out[s] = float(np.log(1.0 - FLANK_STAY))
    return out


class NesHmm:
    """The model: eight emission distributions, the free transition probabilities, and a fixed background."""

    def __init__(self, background: np.ndarray | None = None):
        bg = UNIPROT_BG if background is None else np.asarray(background, dtype=float)
        bg = bg / bg.sum()
        # A residue the training proteins never show would otherwise make the null log(0). Mixing a
        # little of the UniProt average in costs nothing and keeps every score finite.
        self.bg = 0.99 * bg + 0.01 * UNIPROT_BG
        self.params = _default_params()
        self.emit = np.tile(self.bg, (N_EMIT, 1))
        # Phi states start at the consensus: most of the mass on LIVFMWC, in background proportion.
        phi_mask = np.array([a in PHI for a in AAS], dtype=float)
        phi_init = phi_mask * self.bg
        phi_init = 0.85 * phi_init / phi_init.sum() + 0.15 * self.bg
        for k in range(1, 5):
            self.emit[k] = phi_init

    # -- the algorithms ------------------------------------------------------------------------------
    def _log_tables(self):
        log_e = np.log(np.maximum(self.emit, 1e-12))
        into: list[list[tuple[int, float]]] = [[] for _ in range(N_STATES)]
        for a, b, pr in transitions(self.params):
            if pr > 0:
                into[b].append((a, float(np.log(pr))))
        log_pi = np.log(np.maximum(initial(self.params), 1e-300))
        return log_e, into, log_pi

    def log_likelihood(self, batch: np.ndarray) -> np.ndarray:
        """Forward algorithm over a batch of equal-length encoded sequences, shape (B, L) -> (B,).

        Sparse by target state rather than a (B, S, S) logsumexp, so a million windows stay cheap."""
        log_e, into, log_pi = self._log_tables()
        B, L = batch.shape
        state_logp = log_e[EMIT_OF]                      # (N_STATES, 20)
        alpha = log_pi[None, :] + state_logp[:, batch[:, 0]].T
        for t in range(1, L):
            nxt = np.full((B, N_STATES), NEG_INF)
            for b in range(N_STATES):
                acc = None
                for a, lp in into[b]:
                    v = alpha[:, a] + lp
                    acc = v if acc is None else np.logaddexp(acc, v)
                if acc is not None:
                    nxt[:, b] = acc
            alpha = nxt + state_logp[:, batch[:, t]].T
        le = log_end()
        out = alpha[:, END_STATES[0]] + le[END_STATES[0]]
        for s in END_STATES[1:]:
            out = np.logaddexp(out, alpha[:, s] + le[s])
        return out

    def best_path_logp(self, batch: np.ndarray) -> np.ndarray:
        """Viterbi score - the single best placement of the motif - over a batch, shape (B, L) -> (B,).

        No traceback: this is the scoring path, the alignment comes from viterbi() one sequence at a
        time. Max rather than sum is the default because it is the quantity a scan asks for - where is
        the best placement - and not because the forward drifts with length: with the flank bookkeeping
        of _null in place both are length-clean, and on a sharp motif the sum comes out within 1e-6 of
        the best path, the alternative placements contributing nothing. Which of the two reads our own
        rows better is an empirical question; log_odds takes best_path=False for the comparison."""
        log_e, into, _ = self._log_tables()
        log_pi = np.log(np.maximum(initial(self.params), 1e-300))
        B, L = batch.shape
        state_logp = log_e[EMIT_OF]
        delta = log_pi[None, :] + state_logp[:, batch[:, 0]].T
        for t in range(1, L):
            nxt = np.full((B, N_STATES), NEG_INF)
            for b in range(N_STATES):
                for a, lp in into[b]:
                    np.maximum(nxt[:, b], delta[:, a] + lp, out=nxt[:, b])
            delta = nxt + state_logp[:, batch[:, t]].T
        le = log_end()
        return np.max(delta[:, END_STATES] + le[END_STATES][None, :], axis=1)

    def _null(self, batch: np.ndarray) -> np.ndarray:
        """The background a window is scored against: its residues drawn from the fixed composition, with
        the same geometric length term the flanks carry, so only the motif's own span is left in the
        score. Without the second term a wider window would score lower for no reason but its width."""
        return np.log(self.bg)[batch].sum(axis=1) + batch.shape[1] * float(np.log(FLANK_STAY))

    def log_odds(self, batch: np.ndarray, best_path: bool = True) -> np.ndarray:
        """log P(x | HMM) - log P(x | background), by the best placement (default) or summed over all."""
        top = self.best_path_logp(batch) if best_path else self.log_likelihood(batch)
        return top - self._null(batch)

    def viterbi(self, seq: np.ndarray) -> list[int]:
        """The most likely state path for one encoded sequence - the alignment the regex cannot give."""
        log_e, into, log_pi = self._log_tables()
        L = len(seq)
        state_logp = log_e[EMIT_OF]
        delta = log_pi + state_logp[:, seq[0]]
        back = np.zeros((L, N_STATES), dtype=int)
        for t in range(1, L):
            nxt = np.full(N_STATES, NEG_INF)
            for b in range(N_STATES):
                for a, lp in into[b]:
                    v = delta[a] + lp
                    if v > nxt[b]:
                        nxt[b], back[t, b] = v, a
            delta = nxt + state_logp[:, seq[t]]
        le = log_end()
        last = max(END_STATES, key=lambda s: delta[s] + le[s])
        path = [last]
        for t in range(L - 1, 0, -1):
            path.append(back[t, path[-1]])
        return path[::-1]

    def phi_positions(self, seq: np.ndarray) -> list[int] | None:
        """Where the Viterbi path puts the four Phi pockets, or None if it never entered the motif."""
        path = self.viterbi(seq)
        pos = [i for i, s in enumerate(path) if s in PHI_STATES]
        return pos if len(pos) == 4 else None

    # -- Baum-Welch ----------------------------------------------------------------------------------
    def fit(self, seqs: list[np.ndarray], iters: int = 30, tol: float = 1e-4,
            pseudo: float = 1.0) -> "NesHmm":
        """EM on the positive peptides. The background emission (group 0) is never re-estimated."""
        groups: dict[int, list[np.ndarray]] = {}
        for s in seqs:
            if len(s) >= 8:                               # the motif itself spans at least 8 residues
                groups.setdefault(len(s), []).append(s)
        if not groups:
            raise ValueError("no sequence long enough to carry the consensus")
        batches = {L: np.stack(v) for L, v in groups.items()}

        prev = -np.inf
        for _ in range(iters):
            e_counts = np.zeros((N_EMIT, 20))
            t_counts: dict[tuple[int, int], float] = {}
            pi_counts = np.zeros(N_STATES)
            total = 0.0
            for L, batch in batches.items():
                ll, ec, tc, pc = self._e_step(batch)
                total += ll
                e_counts += ec
                for k, v in tc.items():
                    t_counts[k] = t_counts.get(k, 0.0) + v
                pi_counts += pc
            self._m_step(e_counts, t_counts, pi_counts, pseudo)
            if abs(total - prev) < tol * max(1.0, abs(prev)):
                break
            prev = total
        self.log_likelihood_fitted = prev
        return self

    def _e_step(self, batch: np.ndarray):
        log_e, into, log_pi = self._log_tables()
        out_of: list[list[tuple[int, float]]] = [[] for _ in range(N_STATES)]
        for b, srcs in enumerate(into):
            for a, lp in srcs:
                out_of[a].append((b, lp))
        B, L = batch.shape
        state_logp = log_e[EMIT_OF]
        obs = np.stack([state_logp[:, batch[:, t]].T for t in range(L)])      # (L, B, N_STATES)

        alpha = np.full((L, B, N_STATES), NEG_INF)
        alpha[0] = log_pi[None, :] + obs[0]
        for t in range(1, L):
            for b in range(N_STATES):
                acc = None
                for a, lp in into[b]:
                    v = alpha[t - 1, :, a] + lp
                    acc = v if acc is None else np.logaddexp(acc, v)
                if acc is not None:
                    alpha[t, :, b] = acc
            alpha[t] += obs[t]

        le = log_end()
        beta = np.full((L, B, N_STATES), NEG_INF)
        for s in END_STATES:
            beta[L - 1, :, s] = le[s]
        for t in range(L - 2, -1, -1):
            for a in range(N_STATES):
                acc = None
                for b, lp in out_of[a]:
                    v = beta[t + 1, :, b] + lp + obs[t + 1][:, b]
                    acc = v if acc is None else np.logaddexp(acc, v)
                if acc is not None:
                    beta[t, :, a] = acc

        ll_each = alpha[L - 1, :, END_STATES[0]] + le[END_STATES[0]]
        for s in END_STATES[1:]:
            ll_each = np.logaddexp(ll_each, alpha[L - 1, :, s] + le[s])
        gamma = np.exp(alpha + beta - ll_each[None, :, None])                  # (L, B, N_STATES)

        e_counts = np.zeros((N_EMIT, 20))
        for t in range(L):
            np.add.at(e_counts, (EMIT_OF[None, :].repeat(B, 0), batch[:, t:t + 1].repeat(N_STATES, 1)),
                      gamma[t])
        t_counts: dict[tuple[int, int], float] = {}
        for a in range(N_STATES):
            for b, lp in out_of[a]:
                xi = np.exp(alpha[:L - 1, :, a] + lp + obs[1:][:, :, b] + beta[1:, :, b]
                            - ll_each[None, :, None][:, :, 0])
                t_counts[(a, b)] = float(xi.sum())
        return float(ll_each.sum()), e_counts, t_counts, gamma[0].sum(axis=0)

    def _m_step(self, e_counts, t_counts, pi_counts, pseudo):
        for k in range(1, N_EMIT):                        # group 0 - the background - stays fixed
            row = e_counts[k] + pseudo * self.bg * 20.0
            if row.sum() > 0:
                self.emit[k] = row / row.sum()

        def ratio(num_edge, den_edges, floor=1e-3, ceil=1 - 1e-3):
            num = t_counts.get(num_edge, 0.0)
            den = sum(t_counts.get(e, 0.0) for e in den_edges)
            return float(np.clip(num / den, floor, ceil)) if den > 0 else 0.5

        for i, nxt in enumerate((S["Phi2"], S["Phi3"], S["Phi4"]), start=1):
            a, b, c = S[f"S{i}a"], S[f"S{i}b"], S[f"S{i}c"]
            self.params[f"sp{i}_2"] = ratio((a, b), [(a, b), (a, nxt)])
            self.params[f"sp{i}_3"] = ratio((b, c), [(b, c), (b, nxt)])


# ---------------------------------------------------------------------------------------------------
def encode(seq: str) -> np.ndarray:
    return np.array([IDX[c] for c in str(seq).upper() if c in IDX], dtype=np.int64)


def encode_many(seqs) -> list[np.ndarray]:
    return [encode(s) for s in seqs]


def composition(seqs) -> np.ndarray:
    """The amino-acid composition of a set of sequences - the background the log-odds is taken against."""
    counts = np.full(20, 0.5)          # half a pseudocount, so no residue comes out at zero
    for s in seqs:
        e = encode(s)
        if len(e):
            np.add.at(counts, e, 1.0)
    return counts / counts.sum()


def score_sequences(model: NesHmm, seqs, chunk: int = 20000, best_path: bool = True) -> np.ndarray:
    """log-odds for sequences of any lengths, batched by length."""
    enc = encode_many(seqs)
    out = np.full(len(enc), np.nan)
    by_len: dict[int, list[int]] = {}
    for i, e in enumerate(enc):
        if len(e):
            by_len.setdefault(len(e), []).append(i)
    for L, idx in by_len.items():
        for k in range(0, len(idx), chunk):
            part = idx[k:k + chunk]
            out[part] = model.log_odds(np.stack([enc[i] for i in part]), best_path=best_path)
    return out


# ---------------------------------------------------------------------------------------------------
# Features: the Viterbi alignment, read slot by slot. This is positional_features' regex fit, except
# that an alignment always exists - which is the whole reason for the model. There is no NO_MATCH here.
# ---------------------------------------------------------------------------------------------------
def feature_columns() -> list[str]:
    import nes_positional_features as pf
    cols = ["hmm_score", "hmm_offset", "hmm_offset_from_c", "hmm_span", "hmm_phi_slots_hydrophobic",
            "hmm_phi_kd_sum", "hmm_phi_vol_sum", "hmm_phi_kd_min", "hmm_reverse", "hmm_spacer_skew",
            "hmm_phi_emit_logodds", "hmm_phi_emit_min"]
    for i in range(1, 5):
        cols += [f"hmm_phi{i}_{p}" for p in pf.SLOT_PROPS]
    for i in range(1, 4):
        cols += [f"hmm_spacer{i}_len", f"hmm_spacer{i}_acidic", f"hmm_spacer{i}_basic",
                 f"hmm_spacer{i}_pro_gly", f"hmm_spacer{i}_kd_mean"]
    return cols


def viterbi_features(model: NesHmm, peptides, index=None) -> pd.DataFrame:
    """One row per peptide: where the Viterbi path put the four Phi pockets, and what stands in them.

    Mirrors nes_positional_features.positional_features column for column, under the hmm_ prefix, so the
    two can be compared directly - the same description of the same slots, placed by a fitted model
    instead of by a regex."""
    import nes_positional_features as pf
    cols = feature_columns()
    log_ratio = np.log(np.maximum(model.emit, 1e-12)) - np.log(model.bg)[None, :]
    rows = []
    for pep in peptides:
        pep = str(pep).upper()
        out = {c: float("nan") for c in cols}
        enc = encode(pep)
        if len(enc) >= 8:
            offsets = model.phi_positions(enc)
            if offsets is not None:
                clean = "".join(c for c in pep if c in IDX)
                residues = [clean[o] for o in offsets]
                props = [pf.slot_properties(r) for r in residues]
                spacers = [offsets[i + 1] - offsets[i] - 1 for i in range(3)]
                out["hmm_score"] = float(model.log_odds(enc[None, :])[0])
                out["hmm_offset"] = float(offsets[0])
                out["hmm_offset_from_c"] = float(len(clean) - 1 - offsets[-1])
                out["hmm_span"] = float(offsets[-1] - offsets[0] + 1)
                out["hmm_phi_slots_hydrophobic"] = float(sum(p["is_phi"] for p in props))
                out["hmm_phi_kd_sum"] = float(sum(p["kd"] for p in props))
                out["hmm_phi_vol_sum"] = float(sum(p["vol"] for p in props))
                out["hmm_phi_kd_min"] = float(min(p["kd"] for p in props))
                out["hmm_reverse"] = (1.0 if spacers[0] < spacers[2]
                                      else (0.0 if spacers[0] > spacers[2] else 0.5))
                out["hmm_spacer_skew"] = float(spacers[2] - spacers[0])
                # How well each slot's residue fits the pocket the model learned for it - the number the
                # regex has no way of expressing, since it only ever says whether a residue is in PHI.
                per_slot = [float(log_ratio[k, IDX[r]]) for k, r in enumerate(residues, start=1)]
                out["hmm_phi_emit_logodds"] = float(sum(per_slot))
                out["hmm_phi_emit_min"] = float(min(per_slot))
                for i, (p, value) in enumerate(zip(props, per_slot), start=1):
                    for name, v in p.items():
                        out[f"hmm_phi{i}_{name}"] = float(v)
                for i, (gap, lo) in enumerate(zip(spacers, offsets), start=1):
                    inner = clean[lo + 1:lo + 1 + gap]
                    out[f"hmm_spacer{i}_len"] = float(gap)
                    out[f"hmm_spacer{i}_acidic"] = float(sum(a in "DE" for a in inner))
                    out[f"hmm_spacer{i}_basic"] = float(sum(a in "KR" for a in inner))
                    out[f"hmm_spacer{i}_pro_gly"] = float(sum(a in "PG" for a in inner))
                    out[f"hmm_spacer{i}_kd_mean"] = float(
                        np.mean([pf.KYTE_DOOLITTLE.get(a, 0.0) for a in inner])) if inner else 0.0
        rows.append(out)
    return pd.DataFrame(rows, index=index, columns=cols)


def fit_on(peptides, proteins, iters: int = 30) -> NesHmm:
    """The model of one training fold: fitted to its positive peptides, against its proteins' composition."""
    return NesHmm(background=composition(proteins)).fit(encode_many(peptides), iters=iters)


# ---------------------------------------------------------------------------------------------------
# The evaluation: the table's own protocol. Whole split groups to folds, the model fitted inside each
# training fold, every labelled row scored once as a held-out row, repeated over independent fold
# assignments because a single one moves by more than the effects being measured.
# ---------------------------------------------------------------------------------------------------
def assign_folds(groups: np.ndarray, y: np.ndarray, seed: int, n_folds: int = 5) -> np.ndarray:
    """Whole split groups into n folds, keeping each fold's share of positives roughly even."""
    g = pd.DataFrame({"g": groups, "y": y}).groupby("g")["y"].agg(["size", "sum"])
    g = g.sample(frac=1.0, random_state=seed)
    load, pos, out = np.zeros(n_folds), np.zeros(n_folds), {}
    for name, (size, s) in g.iterrows():
        k = int(np.argmin(load + 2.0 * pos * (1 if s else 0)))
        out[name], load[k], pos[k] = k, load[k] + size, pos[k] + s
    return np.array([out[x] for x in groups])


def _oof(df: pd.DataFrame, folds: np.ndarray, is_test: np.ndarray, y: np.ndarray, iters: int):
    """Fit per fold, score the held-out one: the log-odds both ways, and the Viterbi features."""
    pep = df["nes_peptide"].astype(str).to_numpy()
    prot = df["protein_sequence"].astype(str).to_numpy()
    best = np.full(len(df), np.nan)
    summed = np.full(len(df), np.nan)
    feats = pd.DataFrame(np.nan, index=df.index, columns=feature_columns())
    for k in sorted(set(folds)):
        te = folds == k
        tr = (~te) & (~is_test)
        m = fit_on(pep[tr & (y == 1)], pd.unique(prot[tr]), iters=iters)
        best[te] = score_sequences(m, pep[te], best_path=True)
        summed[te] = score_sequences(m, pep[te], best_path=False)
        feats.loc[df.index[te], :] = viterbi_features(m, pep[te], index=df.index[te]).to_numpy()
    return best, summed, feats


def main():
    from sklearn.metrics import roc_auc_score
    import importlib.util
    spec = importlib.util.spec_from_file_location("train_nes_tree", Path(__file__).parent / "train_nes_tree.py")
    tnt = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tnt)
    import nes_positional_features as pf

    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV (needs label, split, split_group)")
    ap.add_argument("--repeats", type=int, default=5, help="independent fold assignments (default 5)")
    ap.add_argument("--iters", type=int, default=30, help="Baum-Welch iterations (default 30)")
    ap.add_argument("--model", default="xgb", help="the classifier the feature blocks are compared in")
    ap.add_argument("--out", type=Path, help="write every row with its held-out HMM score to this CSV")
    ap.add_argument("--windows", type=Path, metavar="CSV",
                    help="score the windows CSV of evaluate_protein_level.py --emit-windows instead of "
                         "cross-validating, with the model fitted on every labelled training row. Sound "
                         "for the Kirli set because build_kirli_eval_set.py already dropped every protein "
                         "sharing an accession or an MMseqs cluster with a training protein")
    ap.add_argument("--window-out", type=Path, help="where to write those window scores")
    args = ap.parse_args()
    tnt.MODEL = args.model

    df = pd.read_csv(args.table, dtype=str).fillna("")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).to_numpy()
    is_test = (t["split"] == "test").to_numpy()
    groups = t["split_group"].astype(str).to_numpy()
    seen = ~is_test
    base = tnt.build_features(t).to_numpy(dtype=float)
    regex = pf.positional_features(t).to_numpy(dtype=float)
    print(f"{len(t)} training rows, {y.sum()} positive, {is_test.sum()} held out as test; "
          f"regex consensus fitted in {pf.positional_features(t)['pos_matched'].mean():.1%} of them")

    if args.windows:
        if not args.window_out:
            raise SystemExit("--windows needs --window-out")
        m = fit_on(t.loc[seen & (y == 1), "nes_peptide"], pd.unique(t.loc[seen, "protein_sequence"]),
                   iters=args.iters)
        w = pd.read_csv(args.windows, dtype=str, keep_default_na=False, encoding="utf-8-sig")
        print(f"scoring {len(w)} windows from {w['accession'].nunique()} proteins")
        w["score"] = score_sequences(m, w["peptide"].astype(str).to_numpy(), chunk=100000)
        w[["accession", "start", "length", "score"]].to_csv(args.window_out, index=False,
                                                            encoding="utf-8-sig")
        print(f"wrote {args.window_out}")
        return

    runs: dict[str, list[float]] = {}

    def record(name, auc):
        runs.setdefault(name, []).append(auc)

    for rep in range(args.repeats):
        folds = assign_folds(groups, y, seed=rep)
        best, summed, feats = _oof(t, folds, is_test, y, args.iters)
        aligned = feats["hmm_score"].notna().mean()
        F = feats.to_numpy(dtype=float)

        record("HMM log-odds alone (best path)", roc_auc_score(y[seen], np.nan_to_num(best[seen])))
        record("HMM log-odds alone (summed)", roc_auc_score(y[seen], np.nan_to_num(summed[seen])))
        record("HMM Viterbi features alone", _cv_auc(tnt, F, y, folds, seen))
        record("base features", _cv_auc(tnt, base, y, folds, seen))
        record("base + regex consensus", _cv_auc(tnt, np.hstack([base, regex]), y, folds, seen))
        record("base + HMM log-odds", _cv_auc(tnt, np.column_stack([base, best]), y, folds, seen))
        record("base + HMM Viterbi features", _cv_auc(tnt, np.hstack([base, F]), y, folds, seen))
        record("base + both consensuses", _cv_auc(tnt, np.hstack([base, regex, F]), y, folds, seen))
        print(f"  fold assignment {rep}: Viterbi aligned {aligned:.1%} of rows")

    print(f"\nout-of-fold AUC over {args.repeats} independent fold assignments\n")
    width = max(len(k) for k in runs)
    for name, vals in runs.items():
        print(f"  {name:<{width}}  {np.mean(vals):.3f} +/-{np.std(vals):.3f}")

    if args.out:
        last = pd.DataFrame({"nes_peptide": t["nes_peptide"], "label": t["label"], "split": t["split"],
                             "split_group": t["split_group"], "hmm_score": best})
        last.to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


def _cv_auc(tnt, X: np.ndarray, y: np.ndarray, folds: np.ndarray, seen: np.ndarray) -> float:
    """The classifier's own out-of-fold AUC on one feature block, on the rows that are not held out."""
    from sklearn.metrics import roc_auc_score
    X = np.where(np.isfinite(X), X, np.nan)
    pred, _ = tnt.eval_folds(X[seen], y[seen], folds[seen])
    return float(roc_auc_score(y[seen], pred))


if __name__ == "__main__":
    main()
