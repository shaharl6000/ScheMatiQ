"""The two published CRM1-NES predictors whose scoring can be reproduced exactly, reimplemented here.

Why reimplemented rather than called: NESmapper ships a Perl program and Wregex a Java web application,
neither of which can be driven row by row over a pandas table, and both of which have to be *refitted*
for the question this module exists for - does our table's data make them better. Only the published
matrices are read from disk (resources/nes_predictors/, see its PROVENANCE.md); every scoring rule below
is a line-by-line transcription of the authors' own code, named where it is not obvious.

NESmapper (Kosugi et al. 2014, PLoS Comput Biol, doi:10.1371/journal.pcbi.1003841)
    A 14-residue window scored against four activity profiles - class 1a/3, 1b, 1c, 2 - each a 20 x 14
    matrix of measured export activities. The window's score is the sum of its residues' cells, plus
    that class's standard score, minus a penalty when the class's *spacer* positions hold too many
    hydrophobics, times a factor read off the 25 residues on either side. Transcribed from NESmapper.pl.

Wregex (Prieto et al. 2014, Bioinformatics, doi:10.1093/bioinformatics/btu016)
    A regular expression whose capturing groups are the motif's slots, and a PSSM with one column per
    group holding log10 of each residue's weighted frequency there. A match scores
    10 ** (sum of its residues' cells / matched length) * 100. Transcribed from Wregex.java (getScore,
    searchFirst), PssmBuilder.java (normalize) and Trainer.java (buildPssm).

Both are also *trainable* here, by the authors' own procedure where they have one:
    fit_wregex_pssm   exactly Trainer.buildPssm: log10 of the weighted residue frequency per group,
                      then each column shifted so its best residue is 0.
    fit_nesmapper_profiles  NESmapper's cells are assay readings, so there is no frequency rule to
                      refit. What this does instead is move each cell toward the log-odds our rows
                      give it, by a blend weight the caller picks - "the published matrix, updated".

Nothing in this module reads a label unless it is a fit_* function, and nothing reads a ScheMatiQ cell.
"""
from __future__ import annotations

import re
from pathlib import Path

import numpy as np

RESOURCES = Path(__file__).resolve().parent / "resources" / "nes_predictors"

AAS = "ACDEFGHIKLMNPQRSTVWY"

# ---------------------------------------------------------------------------------------------
# NESmapper
# ---------------------------------------------------------------------------------------------

# NESmapper.pl's @aa_line, without its leading dummy: the row order of every profile in the file.
NESMAPPER_ROWS = ("L", "I", "V", "M", "C", "F", "Y", "W", "T", "P",
                  "A", "G", "S", "H", "R", "K", "Q", "N", "D", "E")

# The standard score the script subtracts from each class's cells and adds back to the window sum.
NESMAPPER_STANDARD = {"class-1a": 8.0, "class-1b": 4.0, "class-1c": 8.0, "class-2": 3.0}

# The positions (0-based, in the 14-mer) NESmapper calls the spacer of each class: the residues between
# the Phi pockets. A spacer crowded with hydrophobics means the window is a hydrophobic stretch rather
# than an NES, and the script docks it.
NESMAPPER_SPACERS = {
    "class-1a": (4, 5, 6, 8, 9, 11),
    "class-1b": (5, 6, 8, 9, 11),
    "class-1c": (3, 4, 5, 7, 8, 9, 11),
    "class-2": (6, 8, 9, 11),
}
NESMAPPER_SPACER_PHI = set("LIMVF")      # grep {/[LIMVF]/} - not the PHI set train_nes_tree.py uses
MAX_SPACER_HYDROPHOBICITY = 0.4

NESMAPPER_CLASSES = ("class-1a", "class-1b", "class-1c", "class-2")


def load_nesmapper_profiles(path: Path | str | None = None) -> dict[str, np.ndarray]:
    """The four profiles as 20 x 14 arrays indexed by NESMAPPER_ROWS, centred as NESmapper.pl centres
    them (cell minus that class's standard score)."""
    path = Path(path) if path else RESOURCES / "NES_profiles_trained.txt"
    out: dict[str, np.ndarray] = {}
    state: dict[str, object] = {"cls": None, "rows": []}

    def flush():
        cls, rows = state["cls"], state["rows"]
        if cls in NESMAPPER_STANDARD and rows:
            if [a for a, _ in rows] != list(NESMAPPER_ROWS):
                raise SystemExit(f"{path}: {cls} does not have NESmapper's row order")
            m = np.array([v for _, v in rows], dtype=float)
            if m.shape != (20, 14):
                raise SystemExit(f"{path}: {cls} is {m.shape}, expected (20, 14)")
            out[cls] = m - NESMAPPER_STANDARD[cls]

    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if not line.strip():
            continue
        head = re.match(r"^(class\S*)", line)
        if head:
            flush()
            state["cls"], state["rows"] = head.group(1), []
            continue
        if re.match(r"^[A-Z]", line):
            parts = line.split("\t")
            state["rows"].append((parts[0].strip(), [float(x) for x in parts[1:15]]))
    flush()
    missing = [c for c in NESMAPPER_CLASSES if c not in out]
    if missing:
        raise SystemExit(f"{path} has no profile for {', '.join(missing)}")
    return out


class NESmapper:
    """NESmapper.pl's scoring, window by window.

    `profiles` are centred 20 x 14 arrays as load_nesmapper_profiles returns them."""

    def __init__(self, profiles: dict[str, np.ndarray] | None = None):
        self.profiles = profiles if profiles is not None else load_nesmapper_profiles()
        self._row = {a: i for i, a in enumerate(NESMAPPER_ROWS)}

    # -- the parts of one window's score ------------------------------------------------------

    def _spacer_penalty(self, residues: str, cls: str, shift: int = 0) -> float:
        """The hydrophobicity dock. `shift` maps a 14-mer's spacer positions onto a shorter window:
        residue index = spacer position + shift, which is NESmapper.pl's $i - 3 in its first loop."""
        idx = NESMAPPER_SPACERS[cls]
        n = len(idx)
        hh = 0
        for i in idx:
            j = i + shift
            if 0 <= j < len(residues) and residues[j] in NESMAPPER_SPACER_PHI:
                hh += 1
        # class-2 alone uses a strict > in NESmapper.pl; the other three use >=.
        over = (hh / n > MAX_SPACER_HYDROPHOBICITY) if cls == "class-2" \
            else (hh / n >= MAX_SPACER_HYDROPHOBICITY)
        return -float(int(hh / n * 7)) if over else 0.0

    def _profile_sum(self, residues: str, cls: str, first_col: int = 0) -> float:
        """Sum of the window's cells. An unknown residue (X, B, U, Z, O) contributes nothing - the Perl
        reads an undefined cell as 0 and warns."""
        m = self.profiles[cls]
        total = 0.0
        for j, aa in enumerate(residues):
            col = first_col + j
            if 0 <= col < 14:
                r = self._row.get(aa)
                if r is not None:
                    total += m[r, col]
        return total

    @staticmethod
    def flank_factor(seq: str, pos1: int, nes_len: int, fix_charge: bool = False) -> float:
        """NESmapper.pl's `$flank_score`: the 25 residues before the NES by hydrophobic-to-polar ratio,
        and the 25 after it by net charge.

        `fix_charge=False` reproduces the released program, in which `$charge` starts at -100 and is
        therefore always <= -4, so the charge half of the factor is the constant 1.8 for every window.
        That looks like a bug (0 was surely meant), and being constant it cannot change any ranking,
        but a comparison with the published tool has to be with the published tool. `fix_charge=True`
        starts it at 0."""
        if len(seq) <= 25:
            return 1.0
        up = ""
        if pos1 - 26 >= 0:
            up = seq[pos1 - 26:pos1 - 1]
        elif pos1 >= 5:
            up = seq[0:pos1 - 1]
        dw = ""
        tail = pos1 + nes_len - 1
        if tail <= len(seq) - 25:
            dw = seq[tail - 1:tail - 1 + 25]
        elif tail <= len(seq) - 4:
            dw = seq[tail - 1:]

        factor = 1.0
        hh_pol = 0.0
        if up:
            hh = sum(1 for c in up if c in "LMVIFCW")
            pol = sum(1 for c in up if c in "SKRHDENQP") or 1
            hh_pol = int(hh / pol * 1000) / 10
        if 0 < hh_pol <= 30:
            factor *= 2.5
        elif hh_pol <= 40:
            factor *= 2.0
        elif hh_pol <= 50:
            factor *= 1.4
        elif hh_pol <= 60:
            factor *= 1.0
        elif hh_pol <= 80:
            factor *= 0.6
        else:
            factor *= 0.5

        charge = 0.0 if fix_charge else -100.0
        if dw:
            charge -= sum(1 for c in dw if c in "DE")
            charge += sum(1 for c in dw if c in "KRH")
        if charge <= -4:
            factor *= 1.8
        elif charge <= 0:
            factor *= 1.0
        else:
            factor *= 0.6
        return factor

    # -- scanning ------------------------------------------------------------------------------

    def _codes(self, seq: str) -> np.ndarray:
        """Row index of each residue in the profiles, -1 for anything not in NESMAPPER_ROWS."""
        return np.array([self._row.get(c, -1) for c in seq], dtype=np.int64)

    def scan(self, seq: str, cls: str) -> np.ndarray:
        """Every full 14-mer's score in `seq`, before the flanking factor - the same numbers the loop in
        `windows_reference` produces, computed with numpy so a whole proteome can be scanned.

        score[i] is the window starting at seq[i]. test_published_nes_predictors.py asserts it equals
        the transcribed loop."""
        n = len(seq)
        if n < 14:
            return np.zeros(0)
        codes = self._codes(seq)
        m = np.vstack([self.profiles[cls], np.zeros((1, 14))])      # last row: unknown residue -> 0
        col = m[np.where(codes < 0, 20, codes)]                     # (n, 14): every residue's row
        total = np.zeros(n - 13)
        for j in range(14):
            total += col[j:j + n - 13, j]

        idx = NESMAPPER_SPACERS[cls]
        phi = np.array([c in NESMAPPER_SPACER_PHI for c in seq], dtype=np.int64)
        hh = np.zeros(n - 13, dtype=np.int64)
        for j in idx:
            hh += phi[j:j + n - 13]
        frac = hh / len(idx)
        over = frac > MAX_SPACER_HYDROPHOBICITY if cls == "class-2" \
            else frac >= MAX_SPACER_HYDROPHOBICITY
        total -= np.where(over, (frac * 7).astype(np.int64), 0)
        return total + NESMAPPER_STANDARD[cls]

    def _nterm_windows(self, seq: str) -> list[tuple[int, int, str, float, str]]:
        """NESmapper.pl's first loop: the three short windows at the N terminus, for an NES whose first
        Phi sits at residue 4 and so has no room for a full 14-mer in front of it. Before flanks."""
        out = []
        for i in range(3):
            sub = seq[0:i + 11]
            for cls in NESMAPPER_CLASSES:
                if cls == "class-1c" and i == 0:
                    continue                                # the script skips 1c at i == 0
                s = self._spacer_penalty(sub, cls, shift=i - 3)
                s += self._profile_sum(sub, cls, first_col=3 - i)
                out.append((1, i + 11, "S" * (3 - i) + sub, s + NESMAPPER_STANDARD[cls], cls))
        return out

    def windows(self, seq: str, flanks: bool = True, fix_charge: bool = False
                ) -> list[tuple[int, int, str, float, str]]:
        """Every window NESmapper would compute over `seq`, as (start, end, text, score, class).

        start and end are 1-based and inclusive and say which residues of `seq` the window really
        covers. The first three are the short windows at the N terminus the script scans before any
        full 14-mer (an NES whose first Phi sits at residue 4 of the protein has no room for one), and
        their text is padded with the same leading S the script prints. Scores are not thresholded:
        that is the caller's business."""
        seq = (seq or "").upper()
        pad = max(0, 14 - len(seq))
        if pad:
            seq = "S" * pad + seq              # the script's own padding for a sequence under 14 aa
        out: list[tuple[int, int, str, float, str]] = []

        out.extend(self._nterm_windows(seq))

        for cls in NESMAPPER_CLASSES:                       # NESmapper.pl's second loop
            for i, s in enumerate(self.scan(seq, cls)):
                out.append((i + 1, i + 14, seq[i:i + 14], float(s), cls))

        if flanks:
            # The factor is read off `pos`, which for the padded windows is 4 - i, not their real start.
            out = [(a, b, w, (sc * self.flank_factor(seq, 4 - (14 - b) if b < 14 else a, len(w),
                                                     fix_charge)) if sc > 0 else sc, c)
                   for a, b, w, sc, c in out]
        if pad:
            out = [(max(1, a - pad), b - pad, w, sc, c) for a, b, w, sc, c in out]
        return out

    def windows_reference(self, seq: str, cls: str) -> list[float]:
        """NESmapper.pl's full-14-mer loop, transcribed statement by statement and left slow.

        `scan` is what everything calls; this is what `scan` is checked against, so that the fast path
        can never drift from the published arithmetic unnoticed."""
        seq = (seq or "").upper()
        out = []
        for i in range(0, len(seq) - 13):
            w = seq[i:i + 14]
            s = self._spacer_penalty(w, cls) + self._profile_sum(w, cls)
            out.append(s + NESMAPPER_STANDARD[cls])
        return out

    def score_peptide(self, pep: str, prefix: str = "nm") -> dict[str, float]:
        """The peptide on its own, as if pasted into NESmapper: no protein, so no flanking factor.

        Returns the best window per class and `<prefix>_best` = the best of the four, which is the
        number the program thresholds at 2."""
        ws = self.windows(pep, flanks=False)
        per = {}
        for c in NESMAPPER_CLASSES:
            vals = [s for _, _, _, s, k in ws if k == c]
            per[f"{prefix}_{c.replace('class-', '')}"] = max(vals) if vals else np.nan
        vals = [v for v in per.values() if not np.isnan(v)]
        per[f"{prefix}_best"] = max(vals) if vals else np.nan
        return per

    def score_in_protein(self, protein: str, start, end, fix_charge: bool = False,
                         min_overlap: int = 8, prefix: str = "nm_ctx") -> dict[str, float]:
        """The same, but scanning the whole protein and keeping the windows that cover the segment at
        `start..end` (1-based, inclusive) by at least `min_overlap` residues - so the flanking factor is
        computed from the real neighbours, which is how NESmapper is meant to be run."""
        empty = {f"{prefix}_{c.replace('class-', '')}": np.nan for c in NESMAPPER_CLASSES}
        empty[f"{prefix}_best"] = np.nan
        protein = (protein or "").upper()
        try:
            start, end = int(float(start)), int(float(end))   # the table writes them as "438.0"
        except (TypeError, ValueError):
            return empty
        if not protein or start < 1 or end < start:
            return empty
        want = min(min_overlap, end - start + 1)
        # Which full 14-mers cover the segment by `want` residues: window i (1-based start i+1) spans
        # i+1 .. i+14, so the overlap condition is a plain interval on i. Only those get a flank factor.
        lo = max(0, start - 14 + want - 1)
        hi = min(len(protein) - 14, end - want)
        best: dict[str, float] = {c: np.nan for c in NESMAPPER_CLASSES}
        if hi >= lo:
            factors = np.array([self.flank_factor(protein, i + 1, 14, fix_charge)
                                for i in range(lo, hi + 1)])
            for c in NESMAPPER_CLASSES:
                s = self.scan(protein, c)[lo:hi + 1]
                s = np.where(s > 0, s * factors, s)
                if s.size:
                    best[c] = float(s.max())
        # The three short N-terminal windows, when the segment reaches far enough forward for them.
        if start <= 13:
            for a, b, w, s, c in self._nterm_windows(protein):
                if min(b, end) - max(a, start) + 1 < want:
                    continue
                if s > 0:
                    s *= self.flank_factor(protein, 4 - (14 - b), len(w), fix_charge)
                if np.isnan(best[c]) or s > best[c]:
                    best[c] = s
        per = {f"{prefix}_{c.replace('class-', '')}": best[c] for c in NESMAPPER_CLASSES}
        vals = [v for v in per.values() if not np.isnan(v)]
        per[f"{prefix}_best"] = max(vals) if vals else np.nan
        return per


def fit_nesmapper_profiles(base: dict[str, np.ndarray], peptides, labels, weight: float = 0.5,
                           pseudo: float = 1.0) -> dict[str, np.ndarray]:
    """The published profiles, moved toward what our rows say - "NESmapper trained on more data".

    NESmapper's cells are measured export activities, so there is no frequency rule to refit them by;
    what there is, is a question each cell can be asked of a labelled set: among the windows that put
    residue a at position j, what share exported? For each class the best-scoring window of each
    peptide is aligned to that class's profile, and the cell is updated toward the log-odds of the
    label over the windows that touched it:

        new = (1 - weight) * published + weight * scale * log-odds

    `scale` is set per class so the update has the same spread as the published matrix, which keeps the
    four classes comparable to each other and to their standard scores. Cells no window touched keep
    their published value. `weight=0` is the published matrix and `weight=1` ignores it.

    Labels: 1 exports, 0 does not. Call this on training-fold rows only."""
    peptides = [str(p or "").upper() for p in peptides]
    labels = np.asarray(labels, dtype=float)
    nm = NESmapper(base)
    rowof = {a: i for i, a in enumerate(NESMAPPER_ROWS)}
    # Each peptide's best window per class, found once and reused for all four matrices.
    best_per_class: dict[str, list[tuple[str, float]]] = {c: [] for c in base}
    for pep, y in zip(peptides, labels):
        ws = nm.windows(pep, flanks=False)
        for cls in base:
            cand = [(w, s) for _, _, w, s, k in ws if k == cls]
            if cand:
                best_per_class[cls].append((max(cand, key=lambda t: t[1])[0], y))

    out = {}
    for cls, m in base.items():
        pos = np.zeros_like(m)
        neg = np.zeros_like(m)
        for best, y in best_per_class[cls]:
            for j, aa in enumerate(best[:14]):
                r = rowof.get(aa)
                if r is None:
                    continue
                if y >= 0.5:
                    pos[r, j] += 1.0
                else:
                    neg[r, j] += 1.0
        seen = (pos + neg) > 0
        odds = np.log((pos + pseudo) / (neg + pseudo))
        if seen.any():
            odds = odds - odds[seen].mean()
            spread = odds[seen].std() or 1.0
        else:
            spread = 1.0
        scale = (m.std() or 1.0) / spread
        upd = m.copy()
        upd[seen] = (1 - weight) * m[seen] + weight * scale * odds[seen]
        out[cls] = upd
    return out


# ---------------------------------------------------------------------------------------------
# Wregex
# ---------------------------------------------------------------------------------------------

# motifs.xml, the NES/CRM1 motif: every definition the web tool offers, each with the PSSM that was
# fitted for that exact regex. The columns of a PSSM are the regex's capturing groups, so the two may
# never be mixed and matched.
WREGEX_DEFINITIONS = {
    "Recommended": (r"([DEQS].{0,1})([LIMA])(.{2,3})([LIVMF])([^P]{2,3})([LMVF])([^P])([LMIV])(.{0,3}[DEQ])",
                    "NES-total.pssm"),
    "Relaxed": (r"([LIVMFAWY])(.{2,3})([LIVMFAWY])([^P]{2,3})([LIVMFAWY])([^P])([LIVMFAWY])",
                "NES-total-phi.pssm"),
    "Wregex A": (r"([DEQ].{0,1})([LIM])(.{2,3})([LIVMF])([^P]{2,3})([LMVF])([^P])([LMIV])(.{0,3}[DEQ])",
                 "NESsential.pssm"),
    "Wregex B": (r"([DEQ].{0,1})([LIM])(.{2,3})([LIVMF])([^P]{2,3})([LMVF])([^P])([LMIV])(.{0,3}[DEQ])",
                 "ValidNES-DUBs.pssm"),
    "Wregex C": (r"([DEQS].{0,1})([LIMA])(.{2,3})([LIVMF])([^P]{2,3})([LMVF])([^P])([LMIV])(.{0,3}[DEQ])",
                 "NES-no-score.pssm"),
    "Wregex D": (r"([DEQS].{0,1})([LIMA])(.{2,3})([LIVMF])([^P]{2,3})([LMVF])([^P])([LMIV])(.{0,3}[DEQ])",
                 "NES-score.pssm"),
}


def load_pssm(path: Path | str) -> dict[str, list[float]]:
    """A .pssm file as {residue: one value per regex group}. Comment lines start with #."""
    pssm: dict[str, list[float]] = {}
    for line in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        f = re.split(r"[ \t]+", line)
        pssm[f[0].upper()] = [float(x) for x in f[1:]]
    return pssm


def normalize_pssm(pssm: dict[str, list[float]]) -> dict[str, list[float]]:
    """PssmBuilder.normalize: shift each column so its best residue sits at 0."""
    n = len(next(iter(pssm.values())))
    mx = [max(v[i] for v in pssm.values()) for i in range(n)]
    return {a: [v[i] - mx[i] for i in range(n)] for a, v in pssm.items()}


def enumerate_matches(pattern: re.Pattern, seq: str):
    """Wregex.searchFirst: at every start the regex can match, yield the match and each shorter one, by
    re-matching against ever shorter prefixes of it.

    A variable-length group means one start has several group splittings and the tool scores them all;
    Python's regex, like Java's, returns only the greedy one per call, so this is how the rest are
    reached. Yields (offset in seq, matched text, list of group texts)."""
    start = 0
    ngroups = pattern.groups
    while True:
        m = pattern.search(seq, start)
        if not m:
            return
        start = m.start() + 1
        text = seq[m.start():m.end()]
        end = len(text)
        while end > 0:
            sub = pattern.search(text[:end])
            if not sub:
                break
            end = sub.end() - 1
            groups = [sub.group(g) for g in range(1, ngroups + 1)] if ngroups else [sub.group()]
            yield m.start() + sub.start(), sub.group(), groups


class Wregex:
    """Wregex.java: find the motif, score each match off the PSSM.

    `normalize` reproduces the web tool, which loads every PSSM normalized (each column shifted so its
    best residue is 0). Scores are then <= 100 and comparable between definitions."""

    def __init__(self, regex: str, pssm: dict[str, list[float]], normalize: bool = True):
        self.pattern = re.compile(regex, re.IGNORECASE)
        self.pssm = normalize_pssm(pssm) if normalize else dict(pssm)
        n = len(next(iter(self.pssm.values())))
        if n != self.pattern.groups:
            raise SystemExit(f"regex has {self.pattern.groups} groups but the PSSM has {n} columns")

    def score_groups(self, groups) -> float:
        """Wregex.getScore: 10 ** (sum of the matched residues' cells / matched length) * 100."""
        total, n = 0.0, 0
        for g, text in enumerate(groups):
            if text is None:
                continue
            for ch in text.upper():
                row = self.pssm.get(ch) or self.pssm.get("X")
                if row is not None:
                    total += row[g]
            n += len(text)
        if not n:
            return float("nan")
        return 10.0 ** (total / n) * 100.0

    def best(self, seq: str) -> tuple[float, str]:
        """The best-scoring match in `seq`, or (nan, "") when the regex does not match at all - which
        is itself a prediction, and the reason a hit rate is reported beside every AUC."""
        best, text = float("nan"), ""
        for _, matched, groups in enumerate_matches(self.pattern, (seq or "").upper()):
            s = self.score_groups(groups)
            if np.isnan(best) or s > best:
                best, text = s, matched
        return best, text

    def best_in_protein(self, protein: str, start, end, min_overlap: int = 8) -> tuple[float, str]:
        """The best match that covers the segment at `start..end` (1-based) by `min_overlap` residues.

        Not the same as scoring the peptide alone: the regex wants an acidic residue before the first
        Phi and one after the last, and a peptide whose boundaries the paper drew tightly often cuts
        them off - which is why the two are reported separately."""
        protein = (protein or "").upper()
        try:
            start, end = int(float(start)), int(float(end))   # the table writes them as "438.0"
        except (TypeError, ValueError):
            return float("nan"), ""
        if not protein or start < 1 or end < start:
            return float("nan"), ""
        best, text = float("nan"), ""
        want = min(min_overlap, end - start + 1)
        for off, matched, groups in enumerate_matches(self.pattern, protein):
            a, b = off + 1, off + len(matched)
            if min(b, end) - max(a, start) + 1 < want:
                continue
            s = self.score_groups(groups)
            if np.isnan(best) or s > best:
                best, text = s, matched
        return best, text


def fit_wregex_pssm(regex: str, peptides, weights=None) -> dict[str, list[float]]:
    """Trainer.buildPssm, transcribed: the PSSM our own peptides imply for this regex.

    For each capturing group and residue: log10(weighted share of that residue among the group's
    matched residues + 1e-5), then each column shifted so its best residue is 0. A peptide contributes
    through every splitting of every match the regex finds in it, each at weight / (number of matches
    in that peptide) - Trainer.java's `getDividedWeight`, which stops a peptide the regex matches many
    ways from outvoting one it matches once. `weights` default to 1 and are where an assay score goes.

    The caller passes POSITIVES only: the PSSM describes what a working NES looks like, and that is how
    the authors built theirs."""
    pat = re.compile(regex, re.IGNORECASE)
    ngroups = pat.groups
    peptides = [str(p or "").upper() for p in peptides]
    if weights is None:
        weights = [1.0] * len(peptides)

    hits: list[tuple[list[str], float]] = []
    for pep, w in zip(peptides, weights):
        found = [groups for _, _, groups in enumerate_matches(pat, pep)]
        for groups in found:
            hits.append((groups, float(w) / len(found)))

    if not hits:
        raise ValueError("the regex matched none of the peptides, so no PSSM can be fitted")

    letters = sorted(set(AAS) | {"B", "U", "O", "X", "Z"})
    pssm = {a: [0.0] * ngroups for a in letters}
    for g in range(ngroups):
        tot = 0.0
        count = {a: 0.0 for a in letters}
        for groups, w in hits:
            text = groups[g]
            if text is None:
                continue
            tot += len(text) * w
            for ch in text:
                if ch in count:
                    count[ch] += w
        for a in letters:
            pssm[a][g] = float(np.log10((0.0 if tot == 0 else count[a] / tot) + 1e-5))
    return normalize_pssm(pssm)


def load_wregex(name: str, pssm_dir: Path | str | None = None) -> Wregex:
    regex, fname = WREGEX_DEFINITIONS[name]
    d = Path(pssm_dir) if pssm_dir else RESOURCES
    return Wregex(regex, load_pssm(d / fname))


# ---------------------------------------------------------------------------------------------
# both tools over a frame of segments
# ---------------------------------------------------------------------------------------------

class PublishedScorer:
    """Every published score for every segment of a frame, with the work cached per protein.

    Scoring a few hundred annotated NESs can afford to rescan a protein per row; scanning every window
    of every carrier cannot - the same 600-residue sequence would be run through four profiles and six
    regular expressions thousands of times. So each protein is scanned once and each row then reads the
    windows that cover it. The columns are the same either way, which is the point: the specificity test
    and the AUC must be measuring one model.

    A frame needs `nes_peptide`, and for the `_ctx` columns `protein_sequence` plus either a located
    position (via `starts`/`ends`) or a peptide that occurs in the sequence."""

    def __init__(self, nm: NESmapper | None = None, wregex: dict[str, Wregex] | None = None,
                 min_overlap: int = 8, fix_charge: bool = False):
        self.nm = nm if nm is not None else NESmapper()
        self.wregex = wregex if wregex is not None else {n: load_wregex(n) for n in WREGEX_DEFINITIONS}
        self.min_overlap = min_overlap
        self.fix_charge = fix_charge
        self._prot: dict[str, dict] = {}
        self._pep: dict[str, dict[str, float]] = {}

    def columns(self) -> list[str]:
        cols = [f"nm_pep_{c.replace('class-', '')}" for c in NESMAPPER_CLASSES] + ["nm_pep_best"]
        cols += [f"nm_ctx_{c.replace('class-', '')}" for c in NESMAPPER_CLASSES] + ["nm_ctx_best"]
        for name in self.wregex:
            key = name.replace(" ", "")
            cols += [f"wx_{key}_pep", f"wx_{key}_ctx"]
        return cols

    def _protein(self, protein: str) -> dict:
        got = self._prot.get(protein)
        if got is not None:
            return got
        got = {"len": len(protein)}
        if len(protein) >= 14:
            n = len(protein) - 13
            got["factors"] = np.array([self.nm.flank_factor(protein, i + 1, 14, self.fix_charge)
                                       for i in range(n)])
            got["nm"] = {c: self.nm.scan(protein, c) for c in NESMAPPER_CLASSES}
        got["nterm"] = [(a, b, w, (s * self.nm.flank_factor(protein, 4 - (14 - b), len(w),
                                                            self.fix_charge)) if s > 0 else s, c)
                        for a, b, w, s, c in self.nm._nterm_windows(protein)] if protein else []
        got["wx"] = {}
        for name, w in self.wregex.items():
            hits = []
            for off, matched, groups in enumerate_matches(w.pattern, protein):
                hits.append((off + 1, off + len(matched), w.score_groups(groups)))
            got["wx"][name] = hits
        self._prot[protein] = got
        return got

    def _peptide(self, pep: str) -> dict[str, float]:
        got = self._pep.get(pep)
        if got is not None:
            return got
        got = self.nm.score_peptide(pep, prefix="nm_pep")
        for name, w in self.wregex.items():
            got[f"wx_{name.replace(' ', '')}_pep"] = w.best(pep)[0]
        self._pep[pep] = got
        return got

    def score_one(self, pep: str, protein: str, start: int, end: int) -> dict[str, float]:
        f = dict(self._peptide((pep or "").upper()))
        empty = {f"nm_ctx_{c.replace('class-', '')}": np.nan for c in NESMAPPER_CLASSES}
        empty["nm_ctx_best"] = np.nan
        for name in self.wregex:
            empty[f"wx_{name.replace(' ', '')}_ctx"] = np.nan
        protein = (protein or "").upper()
        if not protein or not start or not end or start > end:
            return f | empty
        c = self._protein(protein)
        want = min(self.min_overlap, end - start + 1)
        best = {k: np.nan for k in NESMAPPER_CLASSES}
        if "nm" in c:
            lo = max(0, start - 14 + want - 1)
            hi = min(c["len"] - 14, end - want)
            if hi >= lo:
                fac = c["factors"][lo:hi + 1]
                for cls in NESMAPPER_CLASSES:
                    s = c["nm"][cls][lo:hi + 1]
                    s = np.where(s > 0, s * fac, s)
                    if s.size:
                        best[cls] = float(s.max())
        if start <= 13:
            for a, b, _, s, cls in c["nterm"]:
                if min(b, end) - max(a, start) + 1 >= want and (np.isnan(best[cls]) or s > best[cls]):
                    best[cls] = s
        for cls in NESMAPPER_CLASSES:
            f[f"nm_ctx_{cls.replace('class-', '')}"] = best[cls]
        vals = [v for v in best.values() if not np.isnan(v)]
        f["nm_ctx_best"] = max(vals) if vals else np.nan
        for name in self.wregex:
            hits = [s for a, b, s in c["wx"][name] if min(b, end) - max(a, start) + 1 >= want]
            f[f"wx_{name.replace(' ', '')}_ctx"] = max(hits) if hits else np.nan
        return f

    def score_frame(self, frame, starts=None, ends=None):
        """One row of scores per row of `frame`, in its order. `starts`/`ends` are 1-based and
        inclusive; left out, the peptide is located by searching the protein sequence."""
        import pandas as pd
        peps = [str(p or "").upper() for p in frame["nes_peptide"]]
        prots = [str(p or "").upper() for p in frame.get("protein_sequence", [""] * len(frame))]
        if starts is None or ends is None:
            starts, ends = [], []
            for pep, prot in zip(peps, prots):
                i = prot.find(pep) if pep and prot else -1
                starts.append(i + 1 if i >= 0 else 0)
                ends.append(i + len(pep) if i >= 0 else 0)
        rows = [self.score_one(p, q, int(a), int(b))
                for p, q, a, b in zip(peps, prots, starts, ends)]
        return pd.DataFrame(rows, index=getattr(frame, "index", None))
