from __future__ import annotations

import warnings

import pytest
from packaging.version import Version

scipy = pytest.importorskip("scipy")
import numpy as np

import dask.array as da
import dask.array.stats
from dask.array.utils import allclose, assert_eq
from dask.delayed import Delayed, delayed


@pytest.mark.parametrize(
    "kind, kwargs", [("skew", {}), ("kurtosis", {}), ("kurtosis", {"fisher": False})]
)
@pytest.mark.parametrize("single_dim", [True, False])
def test_measures(kind, kwargs, single_dim):
    np.random.seed(seed=1337)
    if single_dim:
        x = np.random.random(size=(30,))
    else:
        x = np.random.random(size=(30, 2))
    y = da.from_array(x, 3)
    dfunc = getattr(dask.array.stats, kind)
    sfunc = getattr(scipy.stats, kind)

    expected = sfunc(x, **kwargs)
    result = dfunc(y, **kwargs)
    if np.isscalar(expected):
        # make it an array to account for possible numeric errors
        expected = np.array(expected)
    assert_eq(result, expected)
    assert isinstance(result, da.Array)


def test_bias_raises():
    x = np.random.random(size=(30, 2))
    y = da.from_array(x, 3)

    with pytest.raises(NotImplementedError):
        dask.array.stats.skew(y, bias=False)

    with pytest.raises(NotImplementedError):
        dask.array.stats.kurtosis(y, bias=False)


@pytest.mark.parametrize(
    "kind", ["chisquare", "power_divergence", "normaltest", "skewtest", "kurtosistest"]
)
def test_one(kind):
    a = np.random.random(size=30)
    a_ = da.from_array(a, 3)

    dask_test = getattr(dask.array.stats, kind)
    scipy_test = getattr(scipy.stats, kind)

    result = dask_test(a_)
    expected = scipy_test(a)

    assert isinstance(result, Delayed)
    assert allclose(result.compute(), expected)


@pytest.mark.parametrize(
    "kind, kwargs",
    [
        ("ttest_ind", {}),
        ("ttest_ind", {"equal_var": False}),
        pytest.param(
            "ttest_1samp",
            {},
            marks=pytest.mark.xfail(
                # NOTE: using nested `Version` calls here to handle night scipy releases
                Version(Version(scipy.__version__).base_version) >= Version("1.10.0"),
                reason="https://github.com/dask/dask/issues/9499",
            ),
        ),
        ("ttest_rel", {}),
        ("chisquare", {}),
        ("power_divergence", {}),
        ("power_divergence", {"lambda_": 0}),
        ("power_divergence", {"lambda_": -1}),
        ("power_divergence", {"lambda_": "neyman"}),
    ],
)
def test_two(kind, kwargs):
    # The sums of observed and expected frequencies must match
    a = np.random.random(size=30)
    b = a[::-1]

    a_ = da.from_array(a, 3)
    b_ = da.from_array(b, 3)

    dask_test = getattr(dask.array.stats, kind)
    scipy_test = getattr(scipy.stats, kind)

    with warnings.catch_warnings():  # maybe overflow warning (power_divergence)
        warnings.simplefilter("ignore", category=RuntimeWarning)
        result = dask_test(a_, b_, **kwargs)
        expected = scipy_test(a, b, **kwargs)

    assert isinstance(result, Delayed)
    assert allclose(result.compute(), expected)
    # fails occasionally. shouldn't this be exact?
    # assert dask.compute(*result) == expected


@pytest.mark.parametrize("kind", ["chisquare", "power_divergence"])
@pytest.mark.parametrize(
    "dtype, expected_count, difference",
    [
        (np.int8, 100, 20),
        (np.uint8, 125, 20),
        (np.int16, 300, 200),
        (np.uint16, 400, 300),
        (np.int32, 100000, 50000),
        (np.uint32, 200000, 100000),
        (np.int64, 8_000_000_000, 5_000_000_000),
        (np.uint64, 8_000_000_000, 5_000_000_000),
        (np.float32, 125, 20),
        (np.float64, 125, 20),
    ],
)
def test_pearson_statistic_large_frequency_difference(
    kind, dtype, expected_count, difference
):
    observed = np.array(
        [expected_count + difference, expected_count - difference], dtype=dtype
    )
    expected_freq = np.full(2, expected_count, dtype=dtype)

    dask_test = getattr(dask.array.stats, kind)
    scipy_test = getattr(scipy.stats, kind)
    result = dask_test(
        da.from_array(observed, chunks=1), da.from_array(expected_freq, chunks=1)
    )
    expected = scipy_test(observed, expected_freq)

    assert isinstance(result, Delayed)
    assert allclose(result.compute(), expected)


@pytest.mark.parametrize(
    "observed, expected_freq",
    [
        (np.array([145, 105], dtype=np.uint8), 125),
        (np.array([13_000_000_000, 3_000_000_000], dtype=np.uint64), 8_000_000_000),
        (125, np.array([145, 105], dtype=np.uint8)),
        (np.array([399, 1], dtype=np.int16), np.array([200, 200], dtype=np.uint8)),
        (np.array([145, 105], dtype=np.uint8), np.array([125, 125], dtype=np.float32)),
    ],
)
def test_chisquare_integer_mixed_frequency_types(observed, expected_freq):
    def as_dask_array_if_needed(x):
        return da.from_array(x, chunks=1) if isinstance(x, np.ndarray) else x

    result = dask.array.stats.chisquare(
        as_dask_array_if_needed(observed), as_dask_array_if_needed(expected_freq)
    )
    expected = scipy.stats.chisquare(observed, expected_freq)
    assert allclose(result.compute(), expected)


@pytest.mark.parametrize("as_sequence", [list, tuple])
@pytest.mark.parametrize("as_dask", [False, True])
@pytest.mark.parametrize("sequence_is_observed", [False, True])
@pytest.mark.parametrize("array_dtype", [np.uint8, np.float32])
def test_chisquare_array_and_sequence(
    as_sequence, as_dask, sequence_is_observed, array_dtype
):
    observed = [145, 105]
    expected_freq = [125, 125]

    def array_counts(counts):
        counts = np.asarray(counts, dtype=array_dtype)
        return da.from_array(counts, chunks=1) if as_dask else counts

    if sequence_is_observed:
        a, b = as_sequence(observed), array_counts(expected_freq)
    else:
        a, b = array_counts(observed), as_sequence(expected_freq)

    actual = dask.array.stats.chisquare(a, b).compute()
    expected = scipy.stats.chisquare(observed, expected_freq)
    assert allclose(actual, expected)


@pytest.mark.parametrize("dtype", ["Int64", "Int8", "Float32"])
@pytest.mark.parametrize("series_is_observed", [False, True])
def test_chisquare_nullable_series(dtype, series_is_observed):
    pd = pytest.importorskip("pandas")
    observed = [120, 80]
    expected_freq = [100, 100]

    def array_counts(counts):
        return da.from_array(np.asarray(counts, dtype=np.uint8), chunks=1)

    if series_is_observed:
        a, b = pd.Series(observed, dtype=dtype), array_counts(expected_freq)
    else:
        a, b = array_counts(observed), pd.Series(expected_freq, dtype=dtype)

    actual = dask.array.stats.chisquare(a, b).compute()
    expected = scipy.stats.chisquare(observed, expected_freq)
    assert allclose(actual, expected)


def test_chisquare_integer_dtype_inference_is_lazy():
    observed = np.array([145, 105], dtype=np.uint8)
    expected_freq = np.array([125, 125], dtype=np.uint8)
    calls = []

    @delayed
    def load_observed():
        calls.append(True)
        return observed

    a = da.from_delayed(load_observed(), shape=observed.shape, dtype=observed.dtype)
    result = dask.array.stats.chisquare(a, expected_freq)
    assert not calls
    assert allclose(
        result.compute(scheduler="sync"), scipy.stats.chisquare(observed, expected_freq)
    )
    assert calls


@pytest.mark.parametrize("k", range(5))
def test_moments(k):
    x = np.random.random(size=(30, 2))
    y = da.from_array(x, 3)

    expected = scipy.stats.moment(x, k)
    result = dask.array.stats.moment(y, k)
    assert_eq(result, expected)


def test_anova():
    np_args = [i * np.random.random(size=(30,)) for i in range(4)]
    da_args = [da.from_array(x, chunks=10) for x in np_args]

    result = dask.array.stats.f_oneway(*da_args)
    expected = scipy.stats.f_oneway(*np_args)

    assert allclose(result.compute(), expected)


@pytest.mark.parametrize(
    "func, nargs",
    [
        (dask.array.stats.ttest_1samp, 2),
        (dask.array.stats.ttest_rel, 2),
        (dask.array.stats.skewtest, 1),
        (dask.array.stats.kurtosis, 1),
        (dask.array.stats.kurtosistest, 1),
        (dask.array.stats.normaltest, 1),
        (dask.array.stats.moment, 1),
    ],
)
@pytest.mark.parametrize("nan_policy", ["omit", "raise"])
def test_nan_raises(func, nargs, nan_policy):
    with pytest.raises(NotImplementedError):
        func(*(None,) * nargs, nan_policy=nan_policy)


def test_power_divergence_invalid():
    a = np.random.random(size=30)
    a_ = da.from_array(a, 3)

    with pytest.raises(ValueError):
        dask.array.stats.power_divergence(a_, lambda_="wrong")


def test_skew_raises():
    a = da.ones((7,), chunks=(7,))
    with pytest.raises(ValueError, match="7 samples"):
        dask.array.stats.skewtest(a)


def test_skew_single_return_type():
    """This function tests the return type for the skew method for a 1d array."""
    numpy_array = np.random.random(size=(30,))
    dask_array = da.from_array(numpy_array, 3)
    result = dask.array.stats.skew(dask_array).compute()
    assert isinstance(result, np.float64)


def test_kurtosis_single_return_type():
    """This function tests the return type for the kurtosis method for a 1d array."""
    numpy_array = np.random.random(size=(30,))
    dask_array = da.from_array(numpy_array, 3)
    result = dask.array.stats.kurtosis(dask_array).compute()
    result_non_fisher = dask.array.stats.kurtosis(dask_array, fisher=False).compute()
    assert isinstance(result, np.float64)
    assert isinstance(result_non_fisher, np.float64)
