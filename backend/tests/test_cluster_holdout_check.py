"""The point of this script is that the held-out rows take no part in building what judges them. These
tests pin exactly that, and that the permutation null carries the same "pick the most extreme of k"
selection the real statistic does - without it the p-value would be the thing it is meant to correct."""
import importlib.util
import sys
from pathlib import Path

import numpy as np
import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts" / "nes_dataset"
sys.path.insert(0, str(SCRIPTS))
spec = importlib.util.spec_from_file_location("cluster_holdout_check", SCRIPTS / "cluster_holdout_check.py")
ch = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ch)


def clouds(n=120, gap=10.0, seed=0):
    rng = np.random.default_rng(seed)
    X = rng.normal(size=(2 * n, 5))
    X[n:, 0] += gap
    return X, np.array([0] * n + [1] * n)


def test_assign_does_not_look_at_the_held_out_rows():
    """The centroids must be the same whatever the held-out rows contain - that is what makes the
    assignment out-of-sample rather than a second fit."""
    X, _ = clouds()
    tr, te = X[:200], X[200:]
    a1, b1 = ch.assign(tr, te, 2, 0)
    wild = te.copy() + 500.0                     # move the held-out rows anywhere at all
    a2, b2 = ch.assign(tr, wild, 2, 0)
    assert (a1 == a2).all()                      # the training labels did not move


def test_assign_puts_held_out_rows_in_the_cluster_they_belong_to():
    X, y = clouds()
    keep = np.ones(len(y), bool)
    keep[::5] = False                            # hold out every fifth row
    lab_tr, lab_te = ch.assign(X[keep], X[~keep], 2, 0)
    # the two clouds are ten standard deviations apart, so every held-out row must land with its own
    from sklearn.metrics import adjusted_rand_score
    assert adjusted_rand_score(y[~keep], lab_te) > 0.95


def test_pick_chooses_the_cluster_with_the_fewest_positives_on_train():
    y = np.array([1, 1, 1, 0, 0, 0, 0, 1])
    lab = np.array([0, 0, 0, 1, 1, 1, 1, 1])
    assert ch.pick(y, lab, 2) == 1
    assert ch.pick(1 - y, lab, 2) == 0


def test_pick_ignores_an_empty_cluster():
    y = np.array([1, 1, 0, 0])
    lab = np.array([0, 0, 1, 1])
    assert ch.pick(y, lab, 3) in (0, 1)          # cluster 2 is empty and must not win by default


def test_out_of_fold_marks_every_row_exactly_once_from_a_clustering_it_was_not_in():
    X, y = clouds(n=100)
    folds = np.arange(len(y)) % 4
    mark, keep = ch.out_of_fold(X, y, folds, 2, 0)
    assert mark.dtype == bool and len(mark) == len(y)
    assert len(keep) == 4
    covered = np.zeros(len(y), int)
    for te, _, _ in keep:
        covered += te
    assert (covered == 1).all()                  # each row held out once, no more, no less


def test_enrichment_reports_the_rate_inside_and_a_p_value():
    rate, p = ch.enrichment(np.array([0, 0, 0, 0, 1]), np.array([1] * 20))
    assert rate == pytest.approx(0.2)
    assert p < 0.01


def test_the_permutation_null_keeps_the_selection_inside_it():
    """With labels shuffled there is nothing to find, so the chosen cluster's positive rate must sit
    around the base rate - but it must sit BELOW it on average, because the selection picks a minimum.
    A null that came out at exactly the base rate would be the wrong null."""
    X, _ = clouds(n=150, gap=0.0)                # one cloud: no structure to find
    y = np.array([1] * 200 + [0] * 100)
    rng = np.random.default_rng(0)
    folds = rng.integers(0, 4, len(y))
    _, keep = ch.out_of_fold(X, y, folds, 4, 0)
    null = ch.permute(y, keep, 4, 200, np.random.default_rng(1))
    assert len(null) == 200
    assert np.nanmean(null) < y.mean()           # picking a minimum biases downward, as it must
    assert abs(np.nanmean(null) - y.mean()) < 0.2


def test_permutation_is_reproducible_from_its_generator():
    X, y = clouds(n=80)
    folds = np.arange(len(y)) % 3
    _, keep = ch.out_of_fold(X, y, folds, 3, 0)
    a = ch.permute(y, keep, 3, 50, np.random.default_rng(7))
    b = ch.permute(y, keep, 3, 50, np.random.default_rng(7))
    assert np.allclose(a, b, equal_nan=True)


def test_a_real_split_is_recovered_out_of_fold():
    """The control: when the clusters ARE the classes, the out-of-fold marked set must be almost pure.
    Without this a null result would say nothing about the data."""
    X, y = clouds(n=150, gap=12.0)
    folds = np.arange(len(y)) % 5
    mark, _ = ch.out_of_fold(X, y, folds, 2, 0)
    assert mark.sum() > 100
    assert y[mark].mean() < 0.05                 # the chosen cluster is the negative one, cleanly
