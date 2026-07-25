import pandas as pd

from src.transform.aggregate import _weighted_mean


def test_weighted_mean_basic():
    values = pd.Series([100.0, 0.0])
    weights = pd.Series([1.0, 9.0])  # small high-share country, big low-share country
    result = _weighted_mean(values, weights)
    assert result == 10.0  # dominated by the large-weight country, not a simple 50/50 average


def test_weighted_mean_ignores_nan_values():
    values = pd.Series([100.0, None, 50.0])
    weights = pd.Series([1.0, 5.0, 1.0])
    result = _weighted_mean(values, weights)
    assert result == 75.0  # the NaN row is dropped entirely, not treated as 0


def test_weighted_mean_ignores_zero_or_nan_weights():
    values = pd.Series([100.0, 40.0])
    weights = pd.Series([0.0, 2.0])
    result = _weighted_mean(values, weights)
    assert result == 40.0


def test_weighted_mean_all_missing_returns_nan():
    values = pd.Series([None, None])
    weights = pd.Series([1.0, 1.0])
    result = _weighted_mean(values, weights)
    assert pd.isna(result)


def test_weighted_mean_differs_from_simple_mean():
    """The whole point of using a weighted mean: it should give a
    different (and more meaningful) answer than a plain average when
    country sizes are lopsided — this is what the README's design
    rationale claims, so it should be demonstrably true.
    """
    values = pd.Series([100.0, 0.0])  # e.g. Iceland at 100%, a huge grid at 0%
    weights = pd.Series([1.0, 99.0])
    weighted = _weighted_mean(values, weights)
    simple = values.mean()
    assert abs(weighted - simple) > 40
