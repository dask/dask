from __future__ import annotations

import pickle

import pytest

pytest.importorskip("numpy")

import numpy as np

import dask
import dask.array as da
from dask.array.numpy_compat import NUMPY_GE_200
from dask.array.utils import assert_eq
from dask.array.wrap import ones


def test_ones():
    a = ones((10, 10), dtype="i4", chunks=(4, 4))
    x = np.array(a)
    assert (x == np.ones((10, 10), "i4")).all()

    assert a.name.startswith("ones_like-")


def test_size_as_list():
    a = ones([10, 10], dtype="i4", chunks=(4, 4))
    x = np.array(a)
    assert (x == np.ones((10, 10), dtype="i4")).all()


def test_singleton_size():
    a = ones(10, dtype="i4", chunks=(4,))
    x = np.array(a)
    assert (x == np.ones(10, dtype="i4")).all()


def test_kwargs():
    a = ones(10, dtype="i4", chunks=(4,))
    x = np.array(a)
    assert (x == np.ones(10, dtype="i4")).all()


def test_full():
    a = da.full((3, 3), 100, chunks=(2, 2), dtype="i8")

    assert (a.compute() == 100).all()
    assert a.dtype == a.compute(scheduler="sync").dtype == "i8"

    assert a.name.startswith("full_like-")


def test_full_error_nonscalar_fill_value():
    with pytest.raises(ValueError, match="fill_value must be scalar"):
        da.full((3, 3), [100, 100], chunks=(2, 2), dtype="i8")


def test_full_detects_da_dtype():
    x = da.from_array(100)
    # This shall not raise an NotImplementedError due to dtype detected as object.
    a = da.full(shape=(3, 3), fill_value=x)
    assert a.dtype == x.dtype
    expect = np.full(shape=(3, 3), fill_value=100)
    with pytest.warns(FutureWarning, match="not implemented by Dask array"):
        assert_eq(a, expect)


def test_full_none_dtype():
    a = da.full(shape=(3, 3), fill_value=100, dtype=None)
    assert_eq(a, np.full(shape=(3, 3), fill_value=100, dtype=None))


def test_full_like_error_nonscalar_fill_value():
    x = np.full((3, 3), 1, dtype="i8")
    with pytest.raises(ValueError, match="fill_value must be scalar"):
        da.full_like(x, [100, 100], chunks=(2, 2), dtype="i8")


def test_can_make_really_big_array_of_ones():
    ones((1000000, 1000000), chunks=(100000, 100000))
    ones(shape=(1000000, 1000000), chunks=(100000, 100000))


def test_wrap_consistent_names():
    assert sorted(ones(10, dtype="i4", chunks=(4,)).dask) == sorted(
        ones(10, dtype="i4", chunks=(4,)).dask
    )
    assert sorted(ones(10, dtype="i4", chunks=(4,)).dask) != sorted(
        ones(10, chunks=(4,)).dask
    )
    assert sorted(da.full((3, 3), 100, chunks=(2, 2), dtype="f8").dask) == sorted(
        da.full((3, 3), 100, chunks=(2, 2), dtype="f8").dask
    )
    assert sorted(da.full((3, 3), 100, chunks=(2, 2), dtype="i2").dask) != sorted(
        da.full((3, 3), 100, chunks=(2, 2)).dask
    )


@pytest.mark.parametrize("device", [None, "cpu"])
def test_broadcast_trick_tasks_stdlib_picklable(device):
    """broadcast_trick tasks must round-trip through stdlib pickle (not closures)."""
    if device is not None and not NUMPY_GE_200:
        pytest.skip("device kwarg requires numpy>=2.0")

    for arr, expected in [
        (da.ones((4,), chunks=2, device=device), np.ones(4)),
        (da.zeros((4,), chunks=2, device=device), np.zeros(4)),
        (da.full((4,), 3, chunks=2, device=device), np.full(4, 3)),
    ]:
        graph = pickle.loads(pickle.dumps(dict(arr.dask)))
        blocks = dask.get(graph, list(arr.__dask_keys__()), scheduler="sync")
        np.testing.assert_array_equal(np.concatenate(blocks), expected)


def test_device_none_matches_default():
    assert da.ones(4, device=None).dask == da.ones(4).dask
    assert da.zeros(4, device=None).dask == da.zeros(4).dask
    assert da.empty(4, device=None).dask == da.empty(4).dask
    assert da.full(4, 1, device=None).dask == da.full(4, 1).dask
