"""Train a gradient-boosted tree model to tell a working NES from a tested segment that failed.

Features, all computed from the NES peptide and its protein sequence - no ScheMatiQ cell is used as a
feature, because leakage_check.py showed that *which* cells a paper filled in predicts the label (a paper
that proved an NES describes it in more detail), so those indicators would be read off the label:

  hydrophobic pattern of the peptide (the list this script was asked for)
    hyd_first_pos, hyd_first_pos_rel  where the first hydrophobic residue sits (from the N end of the peptide)
    hyd_last_pos_rel                  where the last one sits
    hyd_count, hyd_frac               how many hydrophobic residues, and their share
    hyd_gap_min/mean/max/std          distances between consecutive hydrophobic residues
    hyd_longest_run                   longest stretch of hydrophobic residues
    hyd_spacing_3, hyd_spacing_4      pairs 3 / 4 apart (the Phi spacing a class-1a NES has)
  position in the protein
    dist_to_n_terminus, dist_to_c_terminus, dist_n_rel, protein_length
  the protein as a whole
    prot_hyd_frac, prot_kd_mean       its hydrophobic share and mean Kyte-Doolittle
    nes_kd_mean_minus_prot            how much more hydrophobic the peptide is than its protein
  the peptide itself
    nes_length, kd_mean, kd_max_window, net_charge, n_pos, n_neg, n_pro, n_gly, and the share of each
    amino acid (aa_A ... aa_Y)

With --aaindex / --esm the AAindex columns and an ESM-2 .npz are added to the same model. The model is
XGBoost (--model xgb, the default) or sklearn's HistGradientBoosting (--model hgb).

Evaluation is the table's own folds (the fold column of build_nes_predictor_table.py): train on four folds,
score the fifth, five times, so every labelled row is scored exactly once as a held-out row. A whole
split_group sits in one fold, so no protein, homolog or similar NES of a scored row was trained on. Reported
per fold, then pooled over all held-out predictions (--per-fold also prints the per-fold spread).

Usage:
    python backend/scripts/nes_dataset/train_nes_tree.py <predictor table CSV> \
        [--aaindex <table>_aaindex.csv] [--esm <table>_esm_<model>.npz] [--out <scores CSV>]
"""
from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, ClassifierMixin
from sklearn.ensemble import (ExtraTreesClassifier, HistGradientBoostingClassifier,
                              RandomForestClassifier)
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.inspection import permutation_importance
from sklearn.metrics import average_precision_score, roc_auc_score

AAS = "ACDEFGHIKLMNPQRSTVWY"
# The residues a CRM1 NES puts in the four Phi pockets: Leu, Ile, Val, Phe, Met (and Trp, Cys at some
# positions). "Hydrophobic" below means one of these, not the full Kyte-Doolittle-positive set.
PHI = set("LIVFMWC")
# Kyte & Doolittle 1982 hydropathy
KD = {"A": 1.8, "R": -4.5, "N": -3.5, "D": -3.5, "C": 2.5, "Q": -3.5, "E": -3.5, "G": -0.4,
      "H": -3.2, "I": 4.5, "L": 3.8, "K": -3.9, "M": 1.9, "F": 2.8, "P": -1.6, "S": -0.8,
      "T": -0.7, "W": -0.9, "Y": -1.3, "V": 4.2}

NAN = float("nan")


def _kd_mean(seq: str) -> float:
    vals = [KD[c] for c in seq if c in KD]
    return float(np.mean(vals)) if vals else NAN


def peptide_features(pep: str) -> dict[str, float]:
    """The hydrophobic pattern of one peptide, and its composition."""
    f: dict[str, float] = {}
    pep = (pep or "").upper()
    n = len(pep)
    f["nes_length"] = n or NAN
    if not n:
        return f
    idx = [i for i, c in enumerate(pep) if c in PHI]
    f["hyd_count"] = len(idx)
    f["hyd_frac"] = len(idx) / n
    f["hyd_first_pos"] = idx[0] if idx else NAN
    f["hyd_first_pos_rel"] = idx[0] / (n - 1) if idx and n > 1 else NAN
    f["hyd_last_pos_rel"] = idx[-1] / (n - 1) if idx and n > 1 else NAN
    gaps = np.diff(idx) if len(idx) > 1 else np.array([])
    f["hyd_gap_min"] = float(gaps.min()) if gaps.size else NAN
    f["hyd_gap_mean"] = float(gaps.mean()) if gaps.size else NAN
    f["hyd_gap_max"] = float(gaps.max()) if gaps.size else NAN
    f["hyd_gap_std"] = float(gaps.std()) if gaps.size > 1 else NAN
    runs = [len(m.group(0)) for m in re.finditer(r"[LIVFMWC]+", pep)]
    f["hyd_longest_run"] = max(runs) if runs else 0
    # A class-1a NES is Phi-x(3)-Phi-x(2)-Phi-x-Phi: spacings of 3 and 4 between consecutive Phi residues
    f["hyd_spacing_3"] = int(sum(1 for g in gaps if g == 3))
    f["hyd_spacing_4"] = int(sum(1 for g in gaps if g == 4))
    f["kd_mean"] = _kd_mean(pep)
    w = min(5, n)
    f["kd_max_window"] = max(_kd_mean(pep[i:i + w]) for i in range(n - w + 1))
    f["n_pos"] = sum(pep.count(c) for c in "KR")
    f["n_neg"] = sum(pep.count(c) for c in "DE")
    f["net_charge"] = f["n_pos"] - f["n_neg"]
    f["n_pro"] = pep.count("P")
    f["n_gly"] = pep.count("G")
    for a in AAS:
        f[f"aa_{a}"] = pep.count(a) / n
    return f


def protein_features(seq: str, dist_n, dist_c, pep: str) -> dict[str, float]:
    """Where the NES sits in its protein, and how hydrophobic that protein is overall."""
    f: dict[str, float] = {}
    seq = (seq or "").upper()
    dn = pd.to_numeric(dist_n, errors="coerce")
    dc = pd.to_numeric(dist_c, errors="coerce")
    f["dist_to_n_terminus"] = float(dn) if pd.notna(dn) else NAN
    f["dist_to_c_terminus"] = float(dc) if pd.notna(dc) else NAN
    f["protein_length"] = len(seq) if seq else NAN
    if seq:
        f["prot_hyd_frac"] = sum(1 for c in seq if c in PHI) / len(seq)
        f["prot_kd_mean"] = _kd_mean(seq)
        if pd.notna(dn):
            f["dist_n_rel"] = float(dn) / len(seq)
        pk = _kd_mean((pep or "").upper())
        if not np.isnan(pk) and not np.isnan(f["prot_kd_mean"]):
            f["nes_kd_mean_minus_prot"] = pk - f["prot_kd_mean"]
    return f


def build_features(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for _, r in df.iterrows():
        f = peptide_features(r.get("nes_peptide", ""))
        f.update(protein_features(r.get("protein_sequence", ""), r.get("dist_to_n_terminus"),
                                  r.get("dist_to_c_terminus"), r.get("nes_peptide", "")))
        rows.append(f)
    return pd.DataFrame(rows, index=df.index).astype(float)


# The AlphaFold columns nes_accessibility.py writes that are features: per-residue confidence, solvent
# accessibility, burial and helicity over the segment, and the same over the Phi residues alone. The
# af_* bookkeeping columns are NOT here - they say how the segment was located, which is provenance.
ACCESSIBILITY_COLS = (
    "plddt_mean", "plddt_min", "frac_plddt_lt50", "frac_plddt_lt70",
    "rsa_mean", "rsa_min", "frac_rsa_lt25", "sidechain_sasa_mean",
    "n_phi_in_segment", "helix_frac", "contacts_mean",
    "phi_rsa_mean", "phi_rsa_max", "phi_sidechain_sasa_mean", "phi_frac_rsa_lt25",
    "phi_contacts_mean",
)

MODEL = "xgb"  # set from --model

MODELS = ("xgb", "hgb", "rf", "et", "lr", "lrs", "svm", "mlp", "mlp2", "vote", "ens")


def _one_model(name: str, random_state: int = 0):
    """Small data (~400 rows a fold): shallow or heavily regularized models, no early stopping (so every
    fold trains the same way), and the positive class down-weighted - positives are 71% of the rows.

    rf / et / lr / mlp cannot read NaN, so they get a median imputer; the boosters handle NaN themselves
    and are left alone, because "this feature is missing" is informative here (a row with no UniProt match
    has no position features at all).

    The two nets are kept small and strongly penalized on purpose: one hidden layer of 32 units over 423
    features already has more weights than the table has rows, so anything wider is fitting noise. Neither
    can weight the classes - MLPClassifier takes no class_weight and no sample_weight - which costs little
    here because ROC AUC only reads the ranking."""
    if name == "xgb":
        from xgboost import XGBClassifier
        return XGBClassifier(
            max_depth=3, n_estimators=300, learning_rate=0.05, subsample=0.8, colsample_bytree=0.8,
            min_child_weight=5, reg_lambda=2.0, reg_alpha=0.1, scale_pos_weight=147 / 357,
            eval_metric="logloss", tree_method="hist", n_jobs=4, random_state=random_state)
    if name == "hgb":
        return HistGradientBoostingClassifier(
            max_depth=3, max_leaf_nodes=8, learning_rate=0.05, max_iter=300, min_samples_leaf=15,
            l2_regularization=1.0, early_stopping=False, class_weight="balanced",
            random_state=random_state)
    if name == "rf":
        return make_pipeline(
            SimpleImputer(strategy="median"),
            RandomForestClassifier(n_estimators=1000, min_samples_leaf=3, max_features="sqrt",
                                   class_weight="balanced_subsample", n_jobs=4,
                                   random_state=random_state))
    if name == "et":
        return make_pipeline(
            SimpleImputer(strategy="median"),
            ExtraTreesClassifier(n_estimators=1000, min_samples_leaf=3, max_features="sqrt",
                                 class_weight="balanced", n_jobs=4, random_state=random_state))
    if name == "lr":
        return make_pipeline(
            SimpleImputer(strategy="median"), StandardScaler(),
            LogisticRegression(C=0.05, max_iter=5000, class_weight="balanced"))
    if name == "lrs":
        # The same linear model under a much heavier penalty. On the 439-feature block the penalty sweep
        # is monotonic - C=1 gives 0.619, C=0.1 gives 0.661, C=0.01 gives 0.696 - so the strong end is
        # not a tuning preference, it is what 517 rows and 439 columns ask for.
        return make_pipeline(
            SimpleImputer(strategy="median"), StandardScaler(),
            LogisticRegression(C=0.01, max_iter=6000, class_weight="balanced"))
    if name == "svm":
        from sklearn.svm import SVC
        return make_pipeline(
            SimpleImputer(strategy="median"), StandardScaler(),
            SVC(C=1.0, kernel="rbf", gamma="scale", probability=True, class_weight="balanced",
                random_state=random_state))
    if name in ("mlp", "mlp2"):
        from sklearn.neural_network import MLPClassifier
        layers = (32,) if name == "mlp" else (64, 32)
        return make_pipeline(
            SimpleImputer(strategy="median"), StandardScaler(),
            MLPClassifier(hidden_layer_sizes=layers, alpha=1.0, learning_rate_init=0.003,
                          max_iter=2000, early_stopping=False, random_state=random_state))
    raise ValueError(name)


class _Vote(ClassifierMixin, BaseEstimator):
    """Several models combined - the cheapest way to buy back variance when every single model is close to
    the noise floor.

    rank=True averages, instead of the probability, each model's QUANTILE against its own training
    scores. That matters because the three families are calibrated differently: a penalized logistic
    model's probabilities crowd into the middle while a booster's spread to the ends, so a plain mean lets
    the booster decide. The quantile strips the scale and keeps only the ordering, which is all ROC AUC
    reads anyway.

    Against the training distribution and not within the batch, which is the whole reason this is written
    out rather than called from scipy. Ranking a batch makes a row's score depend on what else was scored
    beside it: score_windows.py works in chunks of 200,000 and score_reporter_specificity.py scores the
    positives and the carrier windows in separate calls, so batch ranks would put the threshold and the
    windows on two different scales and the false-positive rate would be meaningless. Fitting the
    reference once, on train, makes a row's score a property of the row.

    Measured against xgb alone on the 439-feature block, over 5 independent fold assignments: the rank
    mean of lrs / svm / xgb gains +0.018 +/- 0.014, positive on all five, while no single model beats xgb
    on more than three of the five."""

    def __init__(self, names, random_state=0, rank=False):
        # Stored under the names __init__ takes, so sklearn's get_params/clone work: permutation_importance
        # reads the estimator's tags through them, and without BaseEstimator it raises on sklearn >= 1.7.
        self.names = names
        self.random_state = random_state
        self.rank = rank
        self.models = [_one_model(n, random_state) for n in names]
        self.reference_ = None      # each model's sorted training scores, for rank=True

    def fit(self, X, y):
        self.classes_ = np.unique(y)
        for m in self.models:
            m.fit(X, y)
        if self.rank:
            self.reference_ = [np.sort(m.predict_proba(X)[:, 1]) for m in self.models]
        return self

    def predict_proba(self, X):
        cols = [m.predict_proba(X)[:, 1] for m in self.models]
        if self.rank:
            if self.reference_ is None:
                raise RuntimeError("fit before predict: the quantile reference is not built yet")
            q = [np.searchsorted(ref, c, side="left") / max(len(ref), 1)
                 for ref, c in zip(self.reference_, cols)]
            p = np.mean(q, axis=0)
        else:
            p = np.mean(cols, axis=0)
        return np.column_stack([1 - p, p])


def _model(random_state: int = 0):
    if MODEL == "vote":
        return _Vote(("xgb", "rf", "lr"), random_state)
    if MODEL == "ens":
        # One model per family - linear, kernel, trees - rather than the three that scored highest, so
        # the choice is not read off the comparison it is meant to beat.
        return _Vote(("lrs", "svm", "xgb"), random_state, rank=True)
    return _one_model(MODEL, random_state)


def _reduce(Xtr: np.ndarray, Xte: np.ndarray, wide_from: int, n: int):
    """PCA the columns from wide_from on down to n components, FIT ON THE TRAINING FOLDS ONLY.

    Fitting it on the whole table would let the held-out rows shape the axes the model is given - a leak
    that flatters the score without ever showing a label."""
    from sklearn.decomposition import PCA
    imp = SimpleImputer(strategy="median")
    pca = PCA(n_components=min(n, Xtr.shape[0] - 1, Xtr.shape[1] - wide_from), random_state=0)
    A = pca.fit_transform(imp.fit_transform(Xtr[:, wide_from:]))
    B = pca.transform(imp.transform(Xte[:, wide_from:]))
    return np.hstack([Xtr[:, :wide_from], A]), np.hstack([Xte[:, :wide_from], B])


def eval_folds(X: np.ndarray, y: np.ndarray, folds: np.ndarray, wide_from: int = 0,
               n_pca: int = 0) -> tuple[np.ndarray, np.ndarray]:
    """Train on every fold but one, score the held-out one, for each fold in turn.

    Returns (held-out prediction per row, ROC AUC per fold). Every row is scored exactly once, by a model
    that never saw its fold - and so never saw its protein, that protein's homologs, or a near-identical
    NES peptide, because a whole split_group sits in one fold."""
    pred = np.full(len(y), NAN)
    per_fold = []
    for k in sorted(set(folds)):
        te = folds == k
        tr = ~te
        Xtr, Xte = X[tr], X[te]
        if n_pca and wide_from < X.shape[1]:
            Xtr, Xte = _reduce(Xtr, Xte, wide_from, n_pca)
        m = _model().fit(Xtr, y[tr])
        pred[te] = m.predict_proba(Xte)[:, 1]
        per_fold.append(roc_auc_score(y[te], pred[te]) if len(set(y[te])) > 1 else NAN)
    return pred, np.array(per_fold)


def extra_training_rows(path: Path, kind: str, main: pd.DataFrame, folds: np.ndarray, test_folds: set):
    """Extra training rows from a decoy or variant table, each tagged with the fold it belongs to.

    Both kinds are segments of the table's own proteins, so each carries that protein's fold: it may be
    trained on only while that protein's own rows are not being scored, and one whose protein sits in
    the test split is dropped outright. Rows from a protein the table does not label keep fold -1 and
    are always trainable. The fold is looked up by accession rather than read from the file, so a table
    built from one export still works with another.

    Only build_features can be computed for them - there is no AAindex or ESM file for either - so the
    comparison runs on the sequence + position block.

    decoys:   random windows of the same proteins, every one a label 0. Easy negatives.
    variants: the tested mutants of known NESs, labelled by what the experiment showed - 0 where export
              was abolished, 1 where it survived. Hard rows of both labels, and the ones that bear on
              what makes a segment work rather than on what a segment looks like."""
    d = pd.read_csv(path, dtype=str).fillna("")
    if kind == "decoys" and "is_decoy" in d.columns:
        d = d[d["is_decoy"] == "True"].copy()
    if d.empty:
        raise SystemExit(f"{path} holds no {kind} rows")
    if "label" not in d.columns:
        raise SystemExit(f"{path} has no label column")
    by_acc = {}
    for acc, f in zip(main["uniprot_accession"], folds):
        by_acc.setdefault(acc, int(f))
    fold = np.array([by_acc.get(a, -1) for a in d["uniprot_accession"]])
    keep = ~np.isin(fold, sorted(test_folds))
    dropped = int((~keep).sum())
    d, fold = d[keep].copy(), fold[keep]
    X = build_features(d)
    y = (d["label"] == "1").astype(int).to_numpy()
    print(f"\n{kind}: {len(d)} rows from {d['uniprot_accession'].nunique()} proteins "
          f"(1: {y.sum()}, 0: {(1 - y).sum()}; {int((fold == -1).sum())} from proteins the table does "
          f"not label, always trainable; {dropped} dropped for sitting on a test protein)")
    return X.to_numpy(dtype=float), y, fold


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("table", type=Path, help="predictor table CSV (needs split, split_group, label)")
    ap.add_argument("--aaindex", type=Path, help="<table>_aaindex.csv, to add its aai_* columns")
    ap.add_argument("--esm", type=Path, help="<table>_esm_<model>.npz, to add its ctx vectors")
    ap.add_argument("--positional", action="store_true",
                    help="add nes_positional_features: the consensus fitted slot by slot, including "
                         "which end the tight spacer is at (pos_reverse)")
    ap.add_argument("--accessibility", type=Path,
                    help="<table>_accessibility.csv from nes_accessibility.py, to add its AlphaFold "
                         "pLDDT / RSA / contact / helicity columns as a block")
    ap.add_argument("--flanks", type=Path,
                    help="<table>_flanks_<model>.npz from build_nes_flanks.py, to add the ESM vectors "
                         "of the 10 residues each side of the NES as two more blocks")
    ap.add_argument("--out", type=Path, help="write every row with its held-out score to this CSV")
    ap.add_argument("--per-fold", action="store_true", help="also print each fold's AUC")
    ap.add_argument("--model", choices=MODELS + ("all",), default="xgb",
                    help="xgb (default), hgb, rf = random forest, et = extra trees, lr = logistic "
                         "regression, vote = mean of xgb + rf + lr, all = compare every one")
    ap.add_argument("--esm-pca", type=int, metavar="N",
                    help="reduce the ESM block to N components first (fit inside each fold)")
    ap.add_argument("--no-test", action="store_true",
                    help="stop after the cross-validation; leave the test rows unscored")
    ap.add_argument("--decoys", type=Path, metavar="CSV",
                    help="nes_decoys_*_train.csv: add its decoy windows as extra label-0 TRAINING rows "
                         "and report the same two figures again, so the effect of training on them is "
                         "visible. They are never scored: the comparison would otherwise be between two "
                         "different questions")
    ap.add_argument("--variants", type=Path, metavar="CSV",
                    help="nes_variants_*.csv from build_nes_variant_rows.py: add the tested mutants as "
                         "extra TRAINING rows, 0 where the experiment abolished export and 1 where it "
                         "did not. Also never scored. With --decoys as well, every combination is "
                         "reported, so each one's own contribution is visible")
    ap.add_argument("--anchor", action="store_true",
                    help="add the anchored positional block of nes_anchor_features.py: the 14-residue "
                         "frame NESmapper's assay-only matrix picks, described position by position")
    ap.add_argument("--anchor-profiles", type=Path,
                    help="which NESmapper matrix --anchor anchors on (default the assay-only one; the "
                         "program's own default was optimised on confirmed NESs - see README 5g)")
    args = ap.parse_args()
    global MODEL
    MODEL = args.model

    df = pd.read_csv(args.table, dtype=str).fillna("")
    for col in ("fold", "split_group", "label", "use_for_training"):
        if col not in df.columns:
            raise SystemExit(f"The table has no {col} column; rebuild it with build_nes_predictor_table.py")
    t = df[df["use_for_training"] == "True"].copy()
    y = (t["label"] == "1").astype(int).values
    folds = t["fold"].astype(int).values
    # Features and the .npz blocks are built for every labelled row, so the test rows have to stay in
    # `t` to keep that alignment; this mask is what keeps them out of everything that makes a choice.
    if "split" not in t.columns:
        raise SystemExit("the table has no split column; rebuild it with build_nes_predictor_table.py")
    held = (t["split"] == "test").to_numpy()
    seen = ~held
    straddling = set(t.loc[seen, "split_group"]) & set(t.loc[held, "split_group"])
    if straddling:
        raise SystemExit(f"{len(straddling)} split groups are on both sides of the split, so the test "
                         f"rows are not held out; rebuild the table with build_nes_predictor_table.py")

    feat = build_features(t)
    blocks = {"sequence + position": feat}

    if args.aaindex:
        aai = pd.read_csv(args.aaindex, dtype=str).fillna("")
        cols = [c for c in aai.columns if c.startswith("aai_")]
        if len(aai) != len(df):
            raise SystemExit("the aaindex table has a different number of rows than the predictor table")
        a = aai.loc[t.index, cols].apply(pd.to_numeric, errors="coerce")
        blocks["+ AAindex"] = pd.concat([feat, a], axis=1)

    if args.esm:
        z = np.load(args.esm)
        # the .npz was written for the training rows in table order, with their row index
        pos = {int(r): k for k, r in enumerate(z["row"])}
        ctx = np.full((len(t), z["ctx"].shape[1]), NAN)
        for k, i in enumerate(t.index):
            j = pos.get(int(i))
            if j is not None:
                ctx[k] = z["ctx"][j]
        e = pd.DataFrame(ctx, index=t.index, columns=[f"esm_ctx_{i}" for i in range(ctx.shape[1])])
        last = list(blocks.values())[-1]
        blocks["+ ESM-2 (in protein)"] = pd.concat([last, e], axis=1)

    if args.positional:
        # Computed here rather than read from a file: it is a pure function of nes_peptide, so there is
        # nothing to go stale and nothing to misalign.
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from nes_positional_features import positional_features
        pf = positional_features(t)
        last = list(blocks.values())[-1]
        blocks["+ positional consensus"] = pd.concat([last, pf], axis=1)

    if args.anchor:
        # The frame NESmapper's ASSAY-ONLY matrix picks, with our own features laid into it. The anchor
        # reads no label and no ScheMatiQ cell; see nes_anchor_features.py for why the assay-only matrix
        # and not the program's default, and README 5g for what that distinction was measured to be
        # worth. prov_* columns are dropped here, by the same rule that drops n_mut.
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from nes_anchor_features import anchor_features
        af = anchor_features(t, profile_path=args.anchor_profiles)
        af = af.drop(columns=[c for c in af.columns if c.startswith("prov_")])
        last = list(blocks.values())[-1]
        blocks["+ anchored positional"] = pd.concat([last, af], axis=1)

    if args.accessibility:
        # Sixteen explicit numbers from the AlphaFold model of the protein, computed label-blind. They
        # are added after ESM on purpose: 5d showed ESM's own clusters ARE burial and structure, so the
        # question this block answers is whether saying it in sixteen columns beats having it spread
        # over 320. A row with no AlphaFold model keeps NaN - the boosters read that natively, and
        # emptiness was checked not to carry the label (AUC 0.499 on the missingness alone).
        acc = pd.read_csv(args.accessibility, dtype=str).fillna("")
        acc.columns = [c.lstrip("\ufeff") for c in acc.columns]
        if len(acc) != len(df):
            raise SystemExit("the accessibility table has a different number of rows than the table")
        for key in ("uniprot_accession", "nes_peptide", "nes_start"):
            if key in acc.columns and key in df.columns and not (acc[key] == df[key]).all():
                raise SystemExit(f"the accessibility table is not row-for-row aligned on {key}; "
                                 f"rebuild it from this predictor table")
        cols = [c for c in ACCESSIBILITY_COLS if c in acc.columns]
        if not cols:
            raise SystemExit("the accessibility table has none of the expected columns")
        a = acc.loc[t.index, cols].apply(pd.to_numeric, errors="coerce")
        last = list(blocks.values())[-1]
        blocks["+ AlphaFold accessibility"] = pd.concat([last, a], axis=1)

    if args.flanks:
        # The flanks are added as their own step AFTER the NES itself, so the table below reads as
        # "what does the neighbourhood add to what the NES already said" - which is the question.
        z = np.load(args.flanks)
        pos = {int(r): k for k, r in enumerate(z["row"])}
        parts = []
        for key in ("left", "right"):
            M = np.full((len(t), z[key].shape[1]), NAN)
            for k, i in enumerate(t.index):
                j = pos.get(int(i))
                if j is not None:
                    M[k] = z[key][j]
            parts.append(pd.DataFrame(M, index=t.index,
                                      columns=[f"flank_{key}_{i}" for i in range(M.shape[1])]))
        last = list(blocks.values())[-1]
        blocks["+ flanks (10 aa each side)"] = pd.concat([last] + parts, axis=1)

    n_folds = len(set(folds[seen]))
    print(f"labelled rows {len(t)}: train {seen.sum()} (1: {y[seen].sum()}, 0: {(1 - y[seen]).sum()}), "
          f"test {held.sum()} (1: {y[held].sum()}, 0: {(1 - y[held]).sum()}), model {args.model}")
    print(f"{n_folds} folds over {t.loc[seen, 'split_group'].nunique()} train split groups; "
          f"the {t.loc[held, 'split_group'].nunique()} test groups share none of them")
    print(f"features: {feat.shape[1]} sequence + position")
    print(f"\n{n_folds}-fold cross-validation over the TRAIN rows only: train on {n_folds - 1} folds, "
          f"score the held-out one.\nEvery train row is scored once; pooled = ROC AUC over all of "
          f"them. The test rows take no part in this.\n")

    wide_from = feat.shape[1]  # --esm-pca touches only what comes after the hand-made features
    results = {}
    for mdl in (MODELS if args.model == "all" else (args.model,)):
        MODEL = mdl
        for name, block in blocks.items():
            pred, per = eval_folds(block.values[seen], y[seen], folds[seen], wide_from,
                                   args.esm_pca or 0)
            pooled = roc_auc_score(y[seen], pred)
            results[f"{mdl} / {name}"] = (pooled, block, pred)
            spread = f"  per fold {' '.join(f'{v:.3f}' for v in per)}" if args.per_fold else ""
            print(f"  {mdl:5s} {name:24s} dim {block.shape[1]:5d}   pooled AUC {pooled:.3f}   "
                  f"folds {np.nanmean(per):.3f} ± {np.nanstd(per):.3f}{spread}")
    MODEL = "xgb" if args.model == "all" else args.model
    yshuf = np.random.default_rng(0).permutation(y[seen])
    sh_pred, _ = eval_folds(feat.values[seen], yshuf, folds[seen])
    print(f"  {'':5s} {'shuffled labels (~0.5)':24s} {'':9s}   pooled AUC "
          f"{roc_auc_score(yshuf, sh_pred):.3f}")

    best = max(results, key=lambda k: results[k][0])
    pooled, block, pred = results[best]
    MODEL = best.split(" / ")[0]
    print(f"\nbest on the train rows: {best}  (pooled ROC AUC {pooled:.3f})")
    print(f"  average precision {average_precision_score(y[seen], pred):.3f}  "
          f"(a coin flip would give {y[seen].mean():.3f})")
    for thr in (0.3, 0.5, 0.7):
        pr = (pred >= thr).astype(int)
        ys = y[seen]
        tp = int(((pr == 1) & (ys == 1)).sum()); fp = int(((pr == 1) & (ys == 0)).sum())
        fn = int(((pr == 0) & (ys == 1)).sum())
        prec = tp / (tp + fp) if tp + fp else NAN
        rec = tp / (tp + fn) if tp + fn else NAN
        print(f"  at {thr:.1f}: precision {prec:.2f}, recall {rec:.2f}  (TP {tp}, FP {fp}, FN {fn})")

    # importances from a model fit on train folds 1..n-1, so fold 0 stays unseen by the model inspected
    inspect = seen & (folds != 0)
    m = _model().fit(block.values[inspect], y[inspect])
    imp = permutation_importance(m, block.values[inspect], y[inspect], n_repeats=10, random_state=0,
                                 scoring="roc_auc")
    print("\ntop features (permutation importance, model fit without fold 0)")
    for i in np.argsort(imp.importances_mean)[::-1][:15]:
        print(f"  {block.columns[i]:28s} {imp.importances_mean[i]:+.4f} ± {imp.importances_std[i]:.4f}")

    # The held-out test: one fit on every train row, one scoring of the test rows. Nothing above was
    # chosen on them, so this is the only figure here that has not been looked at while deciding
    # anything - and with a hundred-odd rows its interval is wide, so it cannot rank two models.
    test_pred = None
    if not args.no_test and held.any() and len(set(y[held])) > 1:
        X = block.values
        Xtr, Xte = X[seen], X[held]
        if args.esm_pca and wide_from < X.shape[1]:
            Xtr, Xte = _reduce(Xtr, Xte, wide_from, args.esm_pca)
        test_pred = _model().fit(Xtr, y[seen]).predict_proba(Xte)[:, 1]
        auc = roc_auc_score(y[held], test_pred)
        rng = np.random.default_rng(0)
        boot = [roc_auc_score(y[held][i], test_pred[i])
                for i in (rng.integers(0, held.sum(), held.sum()) for _ in range(2000))
                if len(set(y[held][i])) > 1]
        lo, hi = np.percentile(boot, [2.5, 97.5])
        print(f"\nHELD-OUT TEST ({held.sum()} rows, {y[held].sum()} positive, "
              f"base rate {y[held].mean():.3f}), fit on all {seen.sum()} train rows")
        print(f"  ROC AUC {auc:.3f}   95% bootstrap CI [{lo:.3f}, {hi:.3f}]")
        print(f"  average precision {average_precision_score(y[held], test_pred):.3f}")
    elif not args.no_test:
        print("\nno labelled test rows to score")

    if args.decoys or args.variants:
        test_folds = set(folds[held])
        extra = {}
        if args.decoys:
            extra["decoys"] = extra_training_rows(args.decoys, "decoys", t, folds, test_folds)
        if args.variants:
            extra["variants"] = extra_training_rows(args.variants, "variants", t, folds, test_folds)
        Xr = feat.values  # the only block an extra row can be given: no AAindex or ESM file for them
        combos = [()] + [(k,) for k in extra] + ([tuple(extra)] if len(extra) > 1 else [])
        print("\nTrained on each combination, scored on the SAME real rows every time, so only what the "
              "model\nwas trained on differs. The extra rows are never scored.")
        print(f"\n  {'trained on':<40} {'rows':>6} {'CV (train)':>11} {'TEST':>7}")
        for combo in combos:
            cv_pred = np.full(int(seen.sum()), NAN)
            for k in sorted(set(folds[seen])):
                te = folds[seen] == k
                Xtr, ytr = [Xr[seen][~te]], [y[seen][~te]]
                for name in combo:
                    Xe, ye, efold = extra[name]
                    add = efold != k  # a row whose protein is being scored leaves the training set
                    Xtr.append(Xe[add])
                    ytr.append(ye[add])
                m = _model().fit(np.vstack(Xtr), np.concatenate(ytr))
                cv_pred[te] = m.predict_proba(Xr[seen][te])[:, 1]
            cv = roc_auc_score(y[seen], cv_pred)
            te_auc = NAN
            if held.any() and len(set(y[held])) > 1:
                Xtr, ytr = [Xr[seen]], [y[seen]]
                for name in combo:
                    Xe, ye, _ = extra[name]
                    Xtr.append(Xe)
                    ytr.append(ye)
                m = _model().fit(np.vstack(Xtr), np.concatenate(ytr))
                te_auc = roc_auc_score(y[held], m.predict_proba(Xr[held])[:, 1])
            n = int(seen.sum()) + sum(len(extra[name][1]) for name in combo)
            label = "the table alone" if not combo else "the table + " + " + ".join(combo)
            print(f"  {label:<40} {n:>6d} {cv:>11.3f} {te_auc:>7.3f}")

    if args.out:
        o = t[["nes_peptide", "label", "split", "split_group", "fold"]].copy()
        for c in ("Full Name", "uniprot_accession"):
            if c in t.columns:
                o[c] = t[c]
        o["score"] = NAN
        o.loc[seen, "score"] = pred  # held out by the cross-validation
        if test_pred is not None:
            o.loc[held, "score"] = test_pred  # held out by the split
        o.sort_values("score", ascending=False).to_csv(args.out, index=False, encoding="utf-8-sig")
        print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
