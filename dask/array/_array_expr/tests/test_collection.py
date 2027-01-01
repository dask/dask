from __future__ import annotations

import operator

import numpy as np
import pytest

import dask.array as da
from dask import is_dask_collection
from dask.array import Array, assert_eq
from dask.array._array_expr._rechunk import Rechunk


@pytest.fixture()
def arr():
    return da.random.random((10, 10), chunks=(5, 6))


@pytest.mark.array_expr
@pytest.mark.parametrize(
    "op",
    [
        "__add__",
        "__sub__",
        "__mul__",
        "__truediv__",
        "__floordiv__",
        "__pow__",
        "__radd__",
        "__rsub__",
        "__rmul__",
        "__rtruediv__",
        "__rfloordiv__",
        "__rpow__",
    ],
)
def test_arithmetic_ops(arr, op):
    result = getattr(arr, op)(2)
    expected = getattr(arr.compute(), op)(2)
    assert_eq(result, expected)


@pytest.mark.array_expr
def test_rechunk(arr):
    result = arr.rechunk((7, 3))
    expected = arr.compute()
    assert_eq(result, expected)


@pytest.mark.array_expr
def test_blockwise():
    x = da.random.random((10, 10), chunks=(5, 5))
    z = da.blockwise(operator.add, "ij", x, "ij", 100, None, dtype=x.dtype)
    assert_eq(z, x.compute() + 100)

    x = da.random.random((10, 10), chunks=(5, 5))
    z = da.blockwise(operator.add, "ij", x, "ij", x, "ij", dtype=x.dtype)
    expr = z.expr.optimize()
    assert len(list(expr.find_operations(Rechunk))) == 0
    assert_eq(z, x.compute() * 2)

    # align
    x = da.random.random((10, 10), chunks=(5, 5))
    y = da.random.random((10, 10), chunks=(7, 3))
    z = da.blockwise(operator.add, "ij", x, "ij", y, "ij", dtype=x.dtype)
    expr = z.expr.optimize()
    assert len(list(expr.find_operations(Rechunk))) > 0
    assert_eq(z, x.compute() + y.compute())


@pytest.mark.parametrize("func", ["min", "max", "sum", "prod", "mean", "any", "all"])
def test_reductions(arr, func):
    # var and std need __array_function__
    result = getattr(arr, func)(axis=0)
    expected = getattr(arr.compute(), func)(axis=0)
    assert_eq(result, expected)


@pytest.mark.parametrize(
    "func",
    [
        "sum",
        "mean",
        "any",
        "all",
        "max",
        "min",
        "nanmin",
        "nanmax",
        "nanmean",
        "nansum",
        "nanprod",
    ],
)
def test_reductions_toplevel(arr, func):
    # var and std need __array_function__
    result = getattr(da, func)(arr, axis=0)
    expected = getattr(np, func)(arr.compute(), axis=0)
    assert_eq(result, expected)


def test_from_array():
    x = np.random.random((10, 10))
    d = da.from_array(x, chunks=(5, 5))
    assert_eq(d, x)
    assert d.chunks == ((5, 5), (5, 5))


@pytest.mark.array_expr
def test_is_dask_collection_doesnt_materialize():
    class ArrayTest(Array):
        def __dask_graph__(self):
            raise NotImplementedError

    arr = ArrayTest(da.random.random((10, 10), chunks=(5, 5)).expr)
    assert is_dask_collection(arr)
    with pytest.raises(NotImplementedError):
        arr.__dask_graph__()


def test_astype():
    x = da.random.randint(1, 100, (10, 10), chunks=(5, 5))
    result = x.astype(np.float64)
    expected = x.compute().astype(np.float64)
    assert_eq(result, expected)


def test_stack_promote_type():
    i = np.arange(10, dtype="i4")
    f = np.arange(10, dtype="f4")
    di = da.from_array(i, chunks=5)
    df = da.from_array(f, chunks=5)
    res = da.stack([di, df])
    assert_eq(res, np.stack([i, f]))


@pytest.mark.normal_and_array_expr
@pytest.mark.parametrize("asarray", [np.asarray, np.asanyarray, np.array])
def test_numpy_array_materialization(asarray):
    x = da.asarray(np.arange(10, dtype="i2"), chunks=5)
    nx = asarray(x)
    assert isinstance(nx, np.ndarray)
    assert nx.dtype == np.int16
    np.testing.assert_array_equal(nx, np.arange(10, dtype="i2"))

    # Mutating materialized array must not corrupt graph buffer
    nx[0] = 42
    assert x[0].compute() == 0

    nx_f = asarray(x, dtype="f8")
    assert nx_f.dtype == np.float64

    with pytest.warns(FutureWarning, match="Can't acquire a memory view"):
        y = x.__array__(copy=False)
    np.testing.assert_array_equal(y, np.arange(10, dtype="i2"))

    with pytest.warns(FutureWarning, match="ignored"):
        x.__array__(something="foo")


@pytest.mark.normal_and_array_expr
def test_scalar_materialization_dunders():
    a = da.asarray(3)
    assert int(a) == 3
    assert float(a) == 3.0
    assert complex(a) == 3 + 0j
    assert operator.index(a) == 3
    assert bool(a) is True
    assert bool(da.asarray(0)) is False
    assert bool(a.any()) is True

    # Length-1 1D array also converts cleanly to Python scalars
    b = da.asarray([5])
    assert int(b) == 5
    assert float(b) == 5.0
    assert complex(b) == 5 + 0j
    assert operator.index(b) == 5
    assert bool(b) is True

    # Multi-element arrays raise the same errors as legacy dask.array.Array
    multi = da.asarray([1, 2, 3], chunks=2)
    with pytest.raises(ValueError, match="ambiguous"):
        bool(multi)
    for fn in (int, float, complex, operator.index):
        with pytest.raises(TypeError, match="length-1"):
            fn(multi)
