"""Do the published NES predictors get better when our table's data is given to them?

Runs NESmapper and Wregex (published_nes_predictors.py) over the predictor table and asks four questions,
each with the table's own split and folds, so every number is comparable with the ones in README.md:

  1. AS PUBLISHED. Their own matrices, nothing fitted: ROC AUC over the train rows and over the held-out
     test rows, plus how many rows the motif matches at all. No fitting means the train rows need no
     cross-validation here - but read the caveat below about what their matrices were fitted on.

  2. RECALIBRATED on our data. A logistic regression on the predictor's own scores (NESmapper's four
     class scores, or Wregex's six definitions), fitted on the training folds and scoring the held-out
     fold. Same information, our data choosing how to weigh it.

  3. REFITTED on our data, by the authors' own procedure where there is one.
     Wregex: the PSSM rebuilt from the training folds' positives exactly as Trainer.buildPssm does, with
     the published regex untouched - published PSSM vs ours vs the two averaged.
     NESmapper: its cells are assay readings, so there is no frequency rule to refit; instead each cell
     is moved toward the log-odds our training folds give it, at blend weights 0 .. 1.

  4. ADDED TO OUR MODEL. The published scores as extra columns beside train_nes_tree.py's sequence +
     position features - does motif knowledge from the literature add anything our features lack.

Everything that fits reports the mean and spread over `--repeats` independent fold assignments
(StratifiedGroupKFold by split_group, the protocol of README sections 5e and 5f), so a gain can be read
against the noise it has to clear. A shuffled-label control runs beside question 4.

THE CAVEAT TO READ EVERY "AS PUBLISHED" NUMBER WITH. Both tools were fitted on ValidNESs, the DUB survey
and ligase sets, which are drawn from the same literature our table is extracted from, so some of our
rows - test rows included - were very probably in their training data. That inflates their baseline. It
cannot inflate questions 2-4, which refit inside our folds, so any improvement they show over question 1
is if anything an underestimate.

Usage:
    python backend/scripts/nes_dataset/benchmark_published_predictors.py <predictor table CSV> \
        [--out <scores CSV>] [--repeats 5] [--model xgb]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import StratifiedGroupKFold
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.stdout.reconfigure(encoding="utf-8")

from published_nes_predictors import (NESMAPPER_CLASSES, WREGEX_DEFINITIONS, NESmapper,
                                      PublishedScorer, Wregex,
                                      fit_nesmapper_profiles, fit_wregex_pssm,
                                      load_nesmapper_profiles, load_pssm, load_wregex, RESOURCES)
from train_nes_tree import build_features

NAN = float("nan")


# ---------------------------------------------------------------------------------------------
# scoring every row
# ---------------------------------------------------------------------------------------------

def locate(pep: str, prot: str, start, end) -> tuple[int, int]:
    """Where the segment sits on its protein, 1-based and inclusive, or (0, 0).

    The peptide is matched in the sequence first and the paper's coordinates are only a fallback, for
    the reason nes_accessibility.py gives: coordinates are numbered from whichever isoform the paper
    used, while the peptide is the thing the experiment actually tested. 69 of the merged table's
    trainable rows carry a peptide and no coordinates at all."""
    if pep and prot:
        i = prot.find(pep)
        if i >= 0:
            return i + 1, i + len(pep)
    try:
        s, e = int(float(start)), int(float(end))
        if prot and 1 <= s <= e <= len(prot):
            return s, e
    except (TypeError, ValueError):
        pass
    return 0, 0


def full_block(df: pd.DataFrame, t: pd.DataFrame, feat: pd.DataFrame, args) -> pd.DataFrame | None:
    """train_nes_tree.py's own best block - sequence + position, AAindex, ESM-2 `ctx`, accessibility -
    rebuilt here so question 4 can ask whether the published scores add to it rather than only to the
    hand-made features. Columns and alignment checks follow train_nes_tree.main exactly."""
    if not (args.aaindex or args.esm or args.accessibility):
        return None
    parts = [feat]
    if args.aaindex:
        aai = pd.read_csv(args.aaindex, dtype=str).fillna("")
        if len(aai) != len(df):
            raise SystemExit("the aaindex table has a different number of rows than the table")
        cols = [c for c in aai.columns if c.startswith("aai_")]
        parts.append(aai.loc[t.index, cols].apply(pd.to_numeric, errors="coerce"))
    if args.esm:
        z = np.load(args.esm)
        pos = {int(r): k for k, r in enumerate(z["row"])}
        ctx = np.full((len(t), z["ctx"].shape[1]), NAN)
        for k, i in enumerate(t.index):
            j = pos.get(int(i))
            if j is not None:
                ctx[k] = z["ctx"][j]
        parts.append(pd.DataFrame(ctx, index=t.index,
                                  columns=[f"esm_ctx_{i}" for i in range(ctx.shape[1])]))
    if args.accessibility:
        from train_nes_tree import ACCESSIBILITY_COLS
        acc = pd.read_csv(args.accessibility, dtype=str).fillna("")
        acc.columns = [c.lstrip("﻿") for c in acc.columns]
        if len(acc) != len(df):
            raise SystemExit("the accessibility table has a different number of rows than the table")
        for key in ("uniprot_accession", "nes_peptide", "nes_start"):
            if key in acc.columns and key in df.columns and not (acc[key] == df[key]).all():
                raise SystemExit(f"the accessibility table is not row-for-row aligned on {key}")
        cols = [c for c in ACCESSIBILITY_COLS if c in acc.columns]
        parts.append(acc.loc[t.index, cols].apply(pd.to_numeric, errors="coerce"))
    return pd.concat(parts, axis=1)


def score_rows(t: pd.DataFrame, nm: NESmapper, wregex: dict[str, Wregex]) -> pd.DataFrame:
    """One column per published score, for every row of `t`.

    Two readings of each predictor, because they answer different questions and the papers use both:
      _pep  the peptide on its own, which is what you get by pasting a sequence into the tool. NESmapper
            pads anything under 14 residues with leading S, so a short peptide is read out of register -
            that is the tool's own behaviour, not a choice made here.
      _ctx  the whole protein scanned, keeping the best window that covers the annotated segment. This
            is how both tools are meant to be run: NESmapper's flanking factor needs real neighbours and
            Wregex's regex needs the acidic residues just outside a tightly drawn peptide."""
    scorer = PublishedScorer(nm, wregex)
    out = scorer.score_frame(t, t["_loc_start"].to_numpy(), t["_loc_end"].to_numpy())
    print(f"   {int((t['_loc_start'].to_numpy() > 0).sum())} of {len(t)} rows placed on their protein "
          f"sequence; the rest can only be read as a bare peptide")
    return out


def auc_as_published(score: np.ndarray, y: np.ndarray) -> tuple[float, float, float]:
    """(AUC over the rows the predictor scored, AUC over all rows, hit rate).

    The second treats a row the motif does not match as the lowest possible score, because that IS the
    prediction the tool makes - no match, no NES. The first says whether the score ranks well among the
    rows it does reach. A predictor can look good on one and poor on the other, so both are printed."""
    ok = ~np.isnan(score)
    hit = float(ok.mean())
    matched = NAN
    if ok.sum() > 1 and len(set(y[ok])) > 1:
        matched = roc_auc_score(y[ok], score[ok])
    filled = np.where(ok, score, np.nanmin(score) - 1.0 if ok.any() else 0.0)
    overall = roc_auc_score(y, filled) if len(set(y)) > 1 else NAN
    return matched, overall, hit


def boot_ci(y: np.ndarray, p: np.ndarray, n: int = 2000, seed: int = 0) -> tuple[float, float]:
    rng = np.random.default_rng(seed)
    vals = []
    for _ in range(n):
        i = rng.integers(0, len(y), len(y))
        if len(set(y[i])) > 1:
            vals.append(roc_auc_score(y[i], p[i]))
    if not vals:
        return NAN, NAN
    return float(np.percentile(vals, 2.5)), float(np.percentile(vals, 97.5))


# ---------------------------------------------------------------------------------------------
# cross-validated refits
# ---------------------------------------------------------------------------------------------

def fold_assignments(y: np.ndarray, groups: np.ndarray, repeats: int, n_splits: int = 5):
    """`repeats` independent 5-fold assignments, whole split groups kept together."""
    X = np.zeros((len(y), 1))
    for seed in range(repeats):
        fold = np.full(len(y), -1)
        for k, (_, te) in enumerate(
                StratifiedGroupKFold(n_splits=n_splits, shuffle=True, random_state=seed).split(X, y, groups)):
            fold[te] = k
        yield seed, fold


def oof_logistic(X: np.ndarray, y: np.ndarray, fold: np.ndarray) -> np.ndarray:
    """Out-of-fold probabilities from a logistic regression - the recalibration of question 2.

    One model per fold, each blind to the fold it scores. NaN is median-imputed inside the fold and a
    'was it missing' column added, so a row the motif never matched is handled rather than dropped."""
    from sklearn.impute import SimpleImputer
    pred = np.full(len(y), NAN)
    miss = np.isnan(X).astype(float)
    Xa = np.hstack([X, miss]) if miss.any() else X
    for k in sorted(set(fold)):
        te, tr = fold == k, fold != k
        m = make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                          LogisticRegression(C=1.0, max_iter=5000, class_weight="balanced"))
        m.fit(Xa[tr], y[tr])
        pred[te] = m.predict_proba(Xa[te])[:, 1]
    return pred


def refit_wregex_oof(name: str, t: pd.DataFrame, y: np.ndarray, fold: np.ndarray, mode: str,
                     blend_with_published: bool = False) -> np.ndarray:
    """Wregex with the PSSM rebuilt inside each training fold, scoring the held-out fold.

    `mode` is 'pep' or 'ctx'. With `blend_with_published`, the fitted matrix is averaged cell by cell
    with the published one - "their data and ours", the literal reading of adding data to their model."""
    regex, fname = WREGEX_DEFINITIONS[name]
    published = load_pssm(RESOURCES / fname)
    pred = np.full(len(y), NAN)
    peps = t["nes_peptide"].astype(str).str.upper().to_numpy()
    prots = t["protein_sequence"].astype(str).str.upper().to_numpy()
    starts, ends = t["_loc_start"].to_numpy(), t["_loc_end"].to_numpy()
    for k in sorted(set(fold)):
        te, tr = fold == k, fold != k
        pos = [p for p, yy in zip(peps[tr], y[tr]) if yy == 1]
        try:
            fitted = fit_wregex_pssm(regex, pos)
        except ValueError:
            continue
        if blend_with_published:
            from published_nes_predictors import normalize_pssm
            pub = normalize_pssm(published)
            keys = set(fitted) & set(pub)
            fitted = {a: [(fitted[a][i] + pub[a][i]) / 2 for i in range(len(fitted[a]))] for a in keys}
        w = Wregex(regex, fitted, normalize=True)
        for i in np.where(te)[0]:
            if mode == "pep":
                pred[i] = w.best(peps[i])[0]
            else:
                pred[i] = w.best_in_protein(prots[i], starts[i], ends[i])[0]
    return pred


def update_nesmapper_oof(base, t: pd.DataFrame, y: np.ndarray, fold: np.ndarray, weight: float,
                         mode: str = "pep", code_cache: dict | None = None) -> np.ndarray:
    """NESmapper whose profiles were moved toward the training folds' log-odds, scoring the held-out
    fold. weight=0 is the published matrix, so that row of the table is the baseline for the rest."""
    pred = np.full(len(y), NAN)
    peps = t["nes_peptide"].astype(str).str.upper().to_numpy()
    prots = t["protein_sequence"].astype(str).str.upper().to_numpy()
    starts, ends = t["_loc_start"].to_numpy(), t["_loc_end"].to_numpy()
    for k in sorted(set(fold)):
        te, tr = fold == k, fold != k
        prof = base if weight == 0 else fit_nesmapper_profiles(base, peps[tr], y[tr], weight=weight)
        nm = NESmapper(prof)
        for i in np.where(te)[0]:
            if mode == "pep":
                pred[i] = nm.score_peptide(peps[i], prefix="x")["x_best"]
            else:
                pred[i] = nm.score_in_protein(prots[i], starts[i], ends[i], prefix="x")["x_best"]
    return pred


def pooled(y: np.ndarray, pred: np.ndarray) -> float:
    ok = ~np.isnan(pred)
    if ok.sum() < 2 or len(set(y[ok])) < 2:
        return NAN
    filled = np.where(ok, pred, np.nanmin(pred) - 1.0)
    return roc_auc_score(y, filled)


def spread(vals) -> str:
    vals = [v for v in vals if not np.isnan(v)]
    if not vals:
        return "     -    "
    return f"{np.mean(vals):.3f} ± {np.std(vals):.3f}"


# ---------------------------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV (needs split, split_group, label)")
    ap.add_argument("--out", type=Path, help="write the per-row published scores here")
    ap.add_argument("--repeats", type=int, default=5, help="independent fold assignments (default 5)")
    ap.add_argument("--model", default="xgb", help="the model question 4 uses (default xgb)")
    ap.add_argument("--profiles", type=Path, help="NESmapper profile file (default the trained one)")
    ap.add_argument("--skip-model", action="store_true", help="skip question 4")
    ap.add_argument("--skip-refit", action="store_true",
                    help="skip question 3, which refits a PSSM inside every fold and is the slowest")
    ap.add_argument("--aaindex", type=Path, help="<table>_aaindex.csv, for question 4's full block")
    ap.add_argument("--esm", type=Path, help="<table>_esm_<model>.npz, for question 4's full block")
    ap.add_argument("--accessibility", type=Path,
                    help="<table>_accessibility.csv, for question 4's full block")
    ap.add_argument("--anchor", action="store_true",
                    help="question 4 also prices the anchored positional blocks of "
                         "nes_anchor_features.py, each on its own and on top of the full block")
    args = ap.parse_args()

    df = pd.read_csv(args.table, dtype=str).fillna("")
    for col in ("label", "use_for_training", "split", "split_group"):
        if col not in df.columns:
            raise SystemExit(f"the table has no {col} column; rebuild it with "
                             f"build_nes_predictor_table.py")
    t = df[df["use_for_training"] == "True"].copy()
    loc = [locate(str(a).upper(), str(b).upper(), c, d) for a, b, c, d in
           zip(t["nes_peptide"], t["protein_sequence"], t["nes_start"], t["nes_end"])]
    t["_loc_start"] = [a for a, _ in loc]
    t["_loc_end"] = [b for _, b in loc]
    y = (t["label"] == "1").astype(int).to_numpy()
    held = (t["split"] == "test").to_numpy()
    seen = ~held
    groups = t["split_group"].to_numpy()

    nm = NESmapper(load_nesmapper_profiles(args.profiles))
    wregex = {name: load_wregex(name) for name in WREGEX_DEFINITIONS}

    print(f"table: {args.table.name}")
    print(f"labelled rows {len(t)}: train {seen.sum()} (1: {y[seen].sum()}, 0: {(1 - y[seen]).sum()}), "
          f"test {held.sum()} (1: {y[held].sum()}, 0: {(1 - y[held]).sum()})")
    print("scoring every row with the published matrices ...", flush=True)
    S = score_rows(t, nm, wregex)
    if args.out:
        pd.concat([t[["uniprot_accession", "nes_peptide", "label", "split", "split_group"]], S],
                  axis=1).to_csv(args.out, index=False)
        print(f"per-row scores -> {args.out}")

    # ---- 1. as published -------------------------------------------------------------------
    print("\n" + "=" * 100)
    print("1. AS PUBLISHED - their matrices, nothing fitted")
    print("=" * 100)
    print("   'matched' is the AUC over the rows the motif matches, 'all rows' counts a non-match as the")
    print("   lowest score (the tool's actual prediction), 'hit' is the share of rows it matches.")
    print(f"\n{'score':<26}{'train: matched':>15}{'all rows':>10}{'hit':>7}"
          f"{'   test: matched':>18}{'all rows':>10}{'hit':>7}")
    headline = ["nm_pep_best", "nm_ctx_best"] + \
               [f"wx_{n.replace(' ', '')}_{m}" for n in WREGEX_DEFINITIONS for m in ("pep", "ctx")]
    for col in [c for c in S.columns if c in headline] + \
               [c for c in S.columns if c.startswith("nm_") and c not in headline]:
        v = S[col].to_numpy(dtype=float)
        a1, a2, h1 = auc_as_published(v[seen], y[seen])
        b1, b2, h2 = auc_as_published(v[held], y[held])
        print(f"{col:<26}{a1:>15.3f}{a2:>10.3f}{h1:>7.0%}{b1:>18.3f}{b2:>10.3f}{h2:>7.0%}")

    # the best published score, scored once on the test rows with a CI, for the README table
    best_col = max([c for c in headline if c in S.columns],
                   key=lambda c: auc_as_published(S[c].to_numpy(dtype=float)[seen], y[seen])[1])
    v = S[best_col].to_numpy(dtype=float)[held]
    v = np.where(np.isnan(v), np.nanmin(v) - 1.0, v)
    lo, hi = boot_ci(y[held], v)
    print(f"\nbest published score on train rows: {best_col}; on the held-out test rows it reaches "
          f"{roc_auc_score(y[held], v):.3f} [{lo:.3f}, {hi:.3f}]")

    # ---- 2. recalibrated -------------------------------------------------------------------
    print("\n" + "=" * 100)
    print("2. RECALIBRATED ON OUR DATA - logistic regression on the predictor's own scores")
    print("=" * 100)
    print(f"   pooled out-of-fold AUC over the {seen.sum()} train rows, "
          f"mean ± sd over {args.repeats} fold assignments\n")
    ts, ys, gs = t[seen], y[seen], groups[seen]
    Ss = S[seen]
    blocks = {
        "NESmapper, 4 class scores (peptide)": [f"nm_pep_{c.replace('class-', '')}" for c in NESMAPPER_CLASSES],
        "NESmapper, 4 class scores (in protein)": [f"nm_ctx_{c.replace('class-', '')}" for c in NESMAPPER_CLASSES],
        "NESmapper, both readings (8)": [f"nm_{m}_{c.replace('class-', '')}"
                                         for m in ("pep", "ctx") for c in NESMAPPER_CLASSES],
        "Wregex, 6 definitions (peptide)": [f"wx_{n.replace(' ', '')}_pep" for n in WREGEX_DEFINITIONS],
        "Wregex, 6 definitions (in protein)": [f"wx_{n.replace(' ', '')}_ctx" for n in WREGEX_DEFINITIONS],
        "both tools, every score (20)": [c for c in S.columns if not c.endswith("_best")],
    }
    folds = list(fold_assignments(ys, gs, args.repeats))
    for label, cols in blocks.items():
        cols = [c for c in cols if c in Ss.columns]
        X = Ss[cols].to_numpy(dtype=float)
        vals = [pooled(ys, oof_logistic(X, ys, f)) for _, f in folds]
        print(f"   {label:<42}{spread(vals)}")

    # ---- 3. refitted -----------------------------------------------------------------------
    if args.skip_refit:
        print("\n(question 3 skipped)")
    else:
        question_three(args, ts, ys, Ss, folds)

    # ---- 4. added to our model -------------------------------------------------------------
    question_four(args, df, t, ts, ys, y, S, Ss, seen, held, folds)


def question_three(args, ts, ys, Ss, folds):
    print("\n" + "=" * 100)
    print("3. REFITTED ON OUR DATA, by the authors' own procedure")
    print("=" * 100)
    print("   Wregex: the published regex kept, the PSSM rebuilt inside each training fold from its")
    print("   positives (Trainer.buildPssm). 'published' is the same regex with the shipped matrix, so")
    print("   the three columns differ only in where the matrix came from.\n")
    print(f"   {'definition':<14}{'reading':<10}{'published':>12}{'ours':>18}{'theirs+ours':>18}"
          f"{'   rows matched':>16}")
    for name in WREGEX_DEFINITIONS:
        key = name.replace(" ", "")
        for mode in ("pep", "ctx"):
            col = f"wx_{key}_{mode}"
            base_auc = auc_as_published(Ss[col].to_numpy(dtype=float), ys)[1]
            ours = [pooled(ys, refit_wregex_oof(name, ts, ys, f, mode)) for _, f in folds]
            both = [pooled(ys, refit_wregex_oof(name, ts, ys, f, mode, blend_with_published=True))
                    for _, f in folds]
            hit = (~Ss[col].isna()).mean()
            print(f"   {name:<14}{mode:<10}{base_auc:>12.3f}{spread(ours):>18}{spread(both):>18}"
                  f"{hit:>15.0%}")

    print("\n   NESmapper: every cell moved toward the log-odds of the training folds, at these weights.")
    print("   weight 0 IS the published matrix, so the first row is the baseline for the rest.\n")
    base_profiles = load_nesmapper_profiles(args.profiles)
    print(f"   {'blend weight':<16}{'peptide':>18}{'in protein':>20}")
    for w in (0.0, 0.25, 0.5, 0.75, 1.0):
        pep_vals = [pooled(ys, update_nesmapper_oof(base_profiles, ts, ys, f, w, "pep"))
                    for _, f in folds]
        ctx_vals = [pooled(ys, update_nesmapper_oof(base_profiles, ts, ys, f, w, "ctx"))
                    for _, f in folds]
        print(f"   {w:<16.2f}{spread(pep_vals):>18}{spread(ctx_vals):>20}")

def question_four(args, df, t, ts, ys, y, S, Ss, seen, held, folds):
    if not args.skip_model:
        print("\n" + "=" * 100)
        print("4. ADDED TO OUR MODEL - the published scores beside train_nes_tree.py's own features")
        print("=" * 100)
        import train_nes_tree
        train_nes_tree.MODEL = args.model
        feat = build_features(ts)
        pub = Ss.reindex(columns=[c for c in S.columns], fill_value=NAN).astype(float)
        sets = {
            "base (sequence + position)": feat,
            "published scores alone": pub,
            "base + NESmapper": pd.concat([feat, pub[[c for c in pub.columns if c.startswith("nm_")]]],
                                          axis=1),
            "base + Wregex": pd.concat([feat, pub[[c for c in pub.columns if c.startswith("wx_")]]],
                                       axis=1),
            "base + both": pd.concat([feat, pub], axis=1),
        }
        anc_all = None
        if args.anchor:
            from nes_anchor_features import BLOCKS, anchor_features
            anc_all = anchor_features(t, profile_path=args.profiles)
            anc = anc_all[seen]
            drop = [c for c in anc.columns if c.startswith("prov_")]
            for name in BLOCKS:
                cols = [c for c in anchor_features(ts.head(1), profile_path=args.profiles,
                                                   blocks=(name,)).columns if c not in drop]
                sets[f"base + anchor: {name} only"] = pd.concat([feat, anc[cols]], axis=1)
            sets["base + anchor (all blocks)"] = pd.concat([feat, anc.drop(columns=drop)], axis=1)

        full_all = full_block(df, t, build_features(t), args)
        if full_all is not None:
            full = full_all[seen]
            sets["full (base+AAindex+ESM+access.)"] = full
            sets["full + NESmapper"] = pd.concat(
                [full, pub[[c for c in pub.columns if c.startswith("nm_")]]], axis=1)
            sets["full + both"] = pd.concat([full, pub], axis=1)
            if anc_all is not None:
                a = anc_all[seen].drop(columns=[c for c in anc_all.columns
                                                if c.startswith("prov_")])
                sets["full + anchor"] = pd.concat([full, a], axis=1)
                sets["full + anchor + NESmapper"] = pd.concat(
                    [full, a, pub[[c for c in pub.columns if c.startswith("nm_")]]], axis=1)
        print(f"   pooled out-of-fold AUC, mean ± sd over {args.repeats} fold assignments, model "
              f"{args.model}\n")
        print(f"   {'block':<34}{'dim':>5}{'out-of-fold':>18}{'paired gain over base':>24}")
        per_set = {}
        for label, X in sets.items():
            Xv = X.to_numpy(dtype=float)
            vals = []
            for _, f in folds:
                pred = np.full(len(ys), NAN)
                for k in sorted(set(f)):
                    te, tr = f == k, f != k
                    m = train_nes_tree._model().fit(Xv[tr], ys[tr])
                    pred[te] = m.predict_proba(Xv[te])[:, 1]
                vals.append(roc_auc_score(ys, pred))
            per_set[label] = vals
            # A block built on the full feature set is compared with the full set, not with base: the
            # question it answers is what the published scores add to what we already have.
            ref = "full (base+AAindex+ESM+access.)" if label.startswith("full ") \
                else "base (sequence + position)"
            gain = ""
            if label != ref and ref in per_set:
                d = np.array(vals) - np.array(per_set[ref])
                gain = f"{d.mean():+.3f} ± {d.std():.3f}"
            print(f"   {label:<34}{X.shape[1]:>5}{spread(vals):>18}{gain:>24}")

        rng = np.random.default_rng(0)
        yshuf = ys.copy()
        rng.shuffle(yshuf)
        Xv = sets["base + both"].to_numpy(dtype=float)
        _, f = folds[0]
        pred = np.full(len(ys), NAN)
        for k in sorted(set(f)):
            te, tr = f == k, f != k
            pred[te] = train_nes_tree._model().fit(Xv[tr], yshuf[tr]).predict_proba(Xv[te])[:, 1]
        print(f"\n   shuffled-label control on 'base + both': {roc_auc_score(yshuf, pred):.3f}")

        # the held-out test rows, scored once
        print(f"\n   held-out test rows ({held.sum()}), each block fitted once on all {seen.sum()} "
              f"train rows:\n")
        feat_all = build_features(t)
        pub_all = S.astype(float)
        test_sets = {
            "base (sequence + position)": feat_all,
            "base + both": pd.concat([feat_all, pub_all], axis=1),
        }
        if full_all is not None:
            test_sets["full (base+AAindex+ESM+access.)"] = full_all
            test_sets["full + NESmapper"] = pd.concat(
                [full_all, pub_all[[c for c in pub_all.columns if c.startswith("nm_")]]], axis=1)
            test_sets["full + both"] = pd.concat([full_all, pub_all], axis=1)
            if anc_all is not None:
                a = anc_all.drop(columns=[c for c in anc_all.columns if c.startswith("prov_")])
                test_sets["full + anchor"] = pd.concat([full_all, a], axis=1)
        for label, X in test_sets.items():
            Xv = X.to_numpy(dtype=float)
            m = train_nes_tree._model().fit(Xv[seen], y[seen])
            p = m.predict_proba(Xv[held])[:, 1]
            lo, hi = boot_ci(y[held], p)
            print(f"   {label:<34}{roc_auc_score(y[held], p):.3f} [{lo:.3f}, {hi:.3f}]")

    print("\nRead every 'as published' number with this script's docstring caveat: their matrices were "
          "fitted on\nValidNESs / DUB / ligase sets drawn from the same literature as our table, so some "
          "of our rows were\nprobably in their training data. Only questions 2-4 are honest held-out "
          "estimates.")


if __name__ == "__main__":
    main()
