from __future__ import annotations

import numpy as np
import pytest
from numpy.testing import assert_equal

import dask.array as da
from dask.array import Array, apply_gufunc, as_gufunc, gufunc
from dask.array.gufunc import (
    _apply_and_validate_gufunc,
    _parse_gufunc_signature,
    _resolve_core_shapes,
    _validate_normalize_axes,
)
from dask.array.utils import assert_eq


# Copied from `numpy.lib.test_test_function_base.py`:
def test__parse_gufunc_signature():
    assert_equal(_parse_gufunc_signature("(x)->()"), ([("x",)], ()))
    assert_equal(_parse_gufunc_signature("(x,y)->()"), ([("x", "y")], ()))
    # whitespace
    assert_equal(_parse_gufunc_signature("  (x, y) ->()"), ([("x", "y")], ()))
    assert_equal(_parse_gufunc_signature("(x),(y)->()"), ([("x",), ("y",)], ()))
    assert_equal(_parse_gufunc_signature("(x)->(y)"), ([("x",)], ("y",)))
    assert_equal(_parse_gufunc_signature("(x)->(y),()"), ([("x",)], [("y",), ()]))
    assert_equal(
        _parse_gufunc_signature("(),(a,b,c),(d)->(d,e)"),
        ([(), ("a", "b", "c"), ("d",)], ("d", "e")),
    )
    with pytest.raises(ValueError):
        _parse_gufunc_signature("(x)(y)->()")
    with pytest.raises(ValueError):
        _parse_gufunc_signature("(x),(y)->")
    with pytest.raises(ValueError):
        _parse_gufunc_signature("((x))->(x)")
    with pytest.raises(ValueError):
        _parse_gufunc_signature("(x)->(x),")


def test_apply_gufunc_axes_input_validation_01():
    def foo(x):
        return np.mean(x, axis=-1)

    a = da.random.default_rng().normal(size=(20, 30), chunks=30)

    with pytest.raises(ValueError):
        apply_gufunc(foo, "(i)->()", a, axes=0)

    apply_gufunc(foo, "(i)->()", a, axes=[0])
    apply_gufunc(foo, "(i)->()", a, axes=[(0,)])
    apply_gufunc(foo, "(i)->()", a, axes=[0, ()])
    apply_gufunc(foo, "(i)->()", a, axes=[(0,), ()])

    with pytest.raises(ValueError):
        apply_gufunc(foo, "(i)->()", a, axes=[(0, 1)])

    with pytest.raises(ValueError):
        apply_gufunc(foo, "(i)->()", a, axes=[0, 0])


def test_apply_gufunc_axes_args_validation():
    def add(x, y):
        return x + y

    a = da.from_array(np.array([1, 2, 3]), chunks=2, name="a")
    b = da.from_array(np.array([1, 2, 3]), chunks=2, name="b")
    with pytest.raises(ValueError):
        apply_gufunc(add, "(),()->()", a, b, 0, output_dtypes=a.dtype)


def test__validate_normalize_axes_01():
    with pytest.raises(ValueError):
        _validate_normalize_axes([(1, 0)], None, False, [("i", "j")], ("j",))

    with pytest.raises(ValueError):
        _validate_normalize_axes([0, 0], None, False, [("i", "j")], ("j",))

    with pytest.raises(ValueError):
        _validate_normalize_axes([(0,), 0], None, False, [("i", "j")], ("j",))

    i, o = _validate_normalize_axes([(1, 0), 0], None, False, [("i", "j")], ("j",))
    assert i == [(1, 0)]
    assert o == [(0,)]


def test__validate_normalize_axes_02():
    i, o = _validate_normalize_axes(None, 0, False, [("i",), ("i",)], ())
    assert i == [(0,), (0,)]
    assert o == [()]

    i, o = _validate_normalize_axes(None, 0, False, [("i",)], ("i",))
    assert i == [(0,)]
    assert o == [(0,)]

    i, o = _validate_normalize_axes(None, 0, True, [("i",), ("i",)], ())
    assert i == [(0,), (0,)]
    assert o == [(0,)]

    with pytest.raises(ValueError):
        _validate_normalize_axes(None, (0,), False, [("i",), ("i",)], ())

    with pytest.raises(ValueError):
        _validate_normalize_axes(None, 0, False, [("i",), ("j",)], ())

    with pytest.raises(ValueError):
        _validate_normalize_axes(None, 0, False, [("i",), ("j",)], ("j",))


def test__validate_normalize_axes_03():
    i, o = _validate_normalize_axes(None, 0, True, [("i",)], ())
    assert i == [(0,)]
    assert o == [(0,)]

    with pytest.raises(ValueError):
        _validate_normalize_axes(None, 0, True, [("i",)], ("i",))

    with pytest.raises(ValueError):
        _validate_normalize_axes([(0, 1), (0, 1)], None, True, [("i", "j")], ("i", "j"))

    with pytest.raises(ValueError):
        _validate_normalize_axes([(0,), (0,)], None, True, [("i",), ("j",)], ())


def test_apply_gufunc_01():
    def stats(x):
        return np.mean(x, axis=-1), np.std(x, axis=-1)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=(5, 5, 30))
    result = apply_gufunc(stats, "(i)->(),()", a, output_dtypes=2 * (a.dtype,))
    mean, std = result
    assert isinstance(result, tuple)
    assert mean.compute().shape == (10, 20)
    assert std.compute().shape == (10, 20)


def test_apply_gufunc_01b():
    def stats(x):
        return np.mean(x, axis=-1), np.std(x, axis=-1)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=5)
    mean, std = apply_gufunc(
        stats, "(i)->(),()", a, output_dtypes=2 * (a.dtype,), allow_rechunk=True
    )
    assert mean.compute().shape == (10, 20)
    assert std.compute().shape == (10, 20)


@pytest.mark.parametrize("vectorize", [False, True])
def test_apply_gufunc_output_dtypes_string(vectorize):
    def stats(x):
        return np.mean(x, axis=-1)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=(5, 5, 30))
    mean = apply_gufunc(stats, "(i)->()", a, output_dtypes="f", vectorize=vectorize)
    assert mean.compute().shape == (10, 20)


@pytest.mark.parametrize("vectorize", [False, True])
def test_apply_gufunc_output_dtypes_string_many_outputs(vectorize):
    def stats(x):
        return np.mean(x, axis=-1), np.std(x, axis=-1), np.min(x, axis=-1)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=(5, 5, 30))
    mean, std, min = apply_gufunc(
        stats, "(i)->(),(),()", a, output_dtypes=("f", "f", "f"), vectorize=vectorize
    )
    assert mean.compute().shape == (10, 20)
    assert std.compute().shape == (10, 20)
    assert min.compute().shape == (10, 20)


def test_apply_gufunc_pass_additional_kwargs():
    def foo(x, bar):
        assert bar == 2
        return x

    ret = apply_gufunc(foo, "()->()", 1.0, output_dtypes=float, bar=2)
    assert_eq(ret, np.array(1.0, dtype=float))


def test_apply_gufunc_02():
    def outer_product(x, y):
        return np.einsum("...i,...j->...ij", x, y)

    rng = da.random.default_rng()
    a = rng.normal(size=(20, 30), chunks=(5, 30))
    b = rng.normal(size=(10, 1, 40), chunks=(10, 1, 40))
    c = apply_gufunc(outer_product, "(i),(j)->(i,j)", a, b, output_dtypes=a.dtype)

    assert c.compute().shape == (10, 20, 30, 40)


def test_apply_gufunc_scalar_output():
    def foo():
        return 1

    x = apply_gufunc(foo, "->()", output_dtypes=int)
    assert x.compute() == 1


def test_apply_gufunc_elemwise_01():
    def add(x, y):
        return x + y

    a = da.from_array(np.array([1, 2, 3]), chunks=2, name="a")
    b = da.from_array(np.array([1, 2, 3]), chunks=2, name="b")
    z = apply_gufunc(add, "(),()->()", a, b, output_dtypes=a.dtype)
    assert_eq(z, np.array([2, 4, 6]))


def test_apply_gufunc_elemwise_01b():
    def add(x, y):
        return x + y

    a = da.from_array(np.array([1, 2, 3]), chunks=2, name="a")
    b = da.from_array(np.array([1, 2, 3]), chunks=1, name="b")
    with pytest.raises(ValueError):
        apply_gufunc(add, "(),()->()", a, b, output_dtypes=a.dtype)


def test_apply_gufunc_elemwise_02():
    def addmul(x, y):
        assert x.shape in ((2,), (1,))
        return x + y, x * y

    a = da.from_array(np.array([1, 2, 3]), chunks=2, name="a")
    b = da.from_array(np.array([1, 2, 3]), chunks=2, name="b")
    z1, z2 = apply_gufunc(addmul, "(),()->(),()", a, b, output_dtypes=2 * (a.dtype,))
    assert_eq(z1, np.array([2, 4, 6]))
    assert_eq(z2, np.array([1, 4, 9]))


def test_gufunc_vector_output():
    def foo():
        return np.array([1, 2, 3], dtype=int)

    x = apply_gufunc(foo, "->(i_0)", output_dtypes=int, output_sizes={"i_0": 3})
    assert x.chunks == ((3,),)
    assert_eq(x, np.array([1, 2, 3]))


def test_apply_gufunc_elemwise_loop():
    def foo(x):
        assert x.shape in ((2,), (1,))
        return 2 * x

    a = da.from_array(np.array([1, 2, 3]), chunks=2, name="a")
    z = apply_gufunc(foo, "()->()", a, output_dtypes=int)
    assert z.chunks == ((2, 1),)
    assert_eq(z, np.array([2, 4, 6]))


def test_apply_gufunc_elemwise_core():
    def foo(x):
        assert x.shape == (3,)
        return 2 * x

    a = da.from_array(np.array([1, 2, 3]), chunks=3, name="a")
    z = apply_gufunc(foo, "(i)->(i)", a, output_dtypes=int)
    assert z.chunks == ((3,),)
    assert_eq(z, np.array([2, 4, 6]))


# TODO: In case single tuple output will get enabled:
# def test_apply_gufunc_one_scalar_output():
#     def foo():
#         return 1,
#     x, = apply_gufunc(foo, "->(),", output_dtypes=(int,))
#     assert x.compute() == 1


def test_apply_gufunc_two_scalar_output():
    def foo():
        return 1, 2

    x, y = apply_gufunc(foo, "->(),()", output_dtypes=(int, int))
    assert x.compute() == 1
    assert y.compute() == 2


def test_apply_gufunc_two_mixed_outputs():
    def foo():
        return 1, np.ones((2, 3), dtype=float)

    x, y = apply_gufunc(
        foo, "->(),(i,j)", output_dtypes=(int, float), output_sizes={"i": 2, "j": 3}
    )
    assert x.compute() == 1
    assert y.chunks == ((2,), (3,))
    assert_eq(y, np.ones((2, 3), dtype=float))


@pytest.mark.parametrize("output_dtypes", [int, (int,)])
def test_apply_gufunc_output_dtypes(output_dtypes):
    def foo(x):
        return y

    x = np.random.default_rng().standard_normal(10)
    y = x.astype(int)
    dy = apply_gufunc(foo, "()->()", x, output_dtypes=output_dtypes)
    # print(x, x.compute())
    assert_eq(y, dy)


def test_gufunc_two_inputs():
    def foo(x, y):
        return np.einsum("...ij,...jk->ik", x, y)

    a = da.ones((2, 3), chunks=100, dtype=int)
    b = da.ones((3, 4), chunks=100, dtype=int)
    x = apply_gufunc(foo, "(i,j),(j,k)->(i,k)", a, b, output_dtypes=int)
    assert_eq(x, 3 * np.ones((2, 4), dtype=int))


def test_gufunc_mixed_inputs():
    def foo(x, y):
        return x + y

    a = np.ones((2, 1), dtype=int)
    b = da.ones((1, 8), chunks=(2, 3), dtype=int)
    x = apply_gufunc(foo, "(),()->()", a, b, output_dtypes=int)
    assert_eq(x, 2 * np.ones((2, 8), dtype=int))


def test_gufunc_mixed_inputs_vectorize():
    def foo(x, y):
        return (x + y).sum(axis=1)

    a = da.ones((8, 3, 5), chunks=(2, 3, 5), dtype=int)
    b = np.ones(5, dtype=int)
    x = apply_gufunc(foo, "(m,n),(n)->(m)", a, b, vectorize=True)

    assert_eq(x, np.full((8, 3), 10, dtype=int))


def test_gufunc_vectorize_whitespace():
    # Regression test for https://github.com/dask/dask/issues/7972.
    # NumPy versions before https://github.com/numpy/numpy/pull/19627
    # would not ignore whitespace characters in `signature` like they
    # are supposed to. We remove the whitespace in Dask as a workaround.

    def foo(x, y):
        return (x + y).sum(axis=1)

    a = da.ones((8, 3, 5), chunks=(2, 3, 5), dtype=int)
    b = np.ones(5, dtype=int)
    x = apply_gufunc(foo, "(m, n),(n)->(m)", a, b, vectorize=True)

    assert_eq(x, np.full((8, 3), 10, dtype=int))

    a = da.random.default_rng().random((6, 5, 5))

    @da.as_gufunc(signature="(n, n)->(n, n)", output_dtypes=float, vectorize=True)
    def gufoo(x):
        return np.linalg.inv(x)

    # Previously calling `gufoo` would raise an error due to the whitespace
    # in its `signature`. Let's make sure it doesn't raise here.
    gufoo(a)


def test_gufunc():
    x = da.random.default_rng().normal(size=(10, 5), chunks=(2, 5))

    def foo(x):
        return np.mean(x, axis=-1)

    gufoo = gufunc(
        foo,
        signature="(i)->()",
        axis=-1,
        keepdims=False,
        output_dtypes=float,
        vectorize=True,
    )

    y = gufoo(x)
    valy = y.compute()
    assert isinstance(y, Array)
    assert valy.shape == (10,)


def test_as_gufunc():
    x = da.random.default_rng().normal(size=(10, 5), chunks=(2, 5))

    @as_gufunc("(i)->()", axis=-1, keepdims=False, output_dtypes=float, vectorize=True)
    def foo(x):
        return np.mean(x, axis=-1)

    y = foo(x)
    valy = y.compute()
    assert isinstance(y, Array)
    assert valy.shape == (10,)


def test_apply_gufunc_broadcasting_loopdims():
    def foo(x, y):
        assert len(x.shape) == 2
        assert len(y.shape) == 3
        x, y = np.broadcast_arrays(x, y)
        return x, y, x * y

    rng = da.random.default_rng()
    a = rng.normal(size=(10, 30), chunks=(8, 30))
    b = rng.normal(size=(20, 1, 30), chunks=(3, 1, 30))

    x, y, z = apply_gufunc(
        foo, "(i),(i)->(i),(i),(i)", a, b, output_dtypes=3 * (float,), vectorize=False
    )

    assert x.compute().shape == (20, 10, 30)
    assert y.compute().shape == (20, 10, 30)
    assert z.compute().shape == (20, 10, 30)


def test_apply_gufunc_check_same_dimsizes():
    def foo(x, y):
        return x + y

    rng = da.random.default_rng()
    a = rng.normal(size=(3,), chunks=(2,))
    b = rng.normal(size=(4,), chunks=(2,))

    with pytest.raises(ValueError) as excinfo:
        apply_gufunc(foo, "(),()->()", a, b, output_dtypes=float, allow_rechunk=True)
    assert "different lengths in arrays" in str(excinfo.value)


def test_apply_gufunc_check_coredim_chunksize():
    def foo(x):
        return np.sum(x, axis=-1)

    a = da.random.default_rng().normal(size=(8,), chunks=3)
    with pytest.raises(ValueError) as excinfo:
        da.apply_gufunc(foo, "(i)->()", a, output_dtypes=float, allow_rechunk=False)
    assert "consists of multiple chunks" in str(excinfo.value)


def test_apply_gufunc_check_inhomogeneous_chunksize():
    def foo(x, y):
        return x + y

    rng = da.random.default_rng()
    a = rng.normal(size=(8,), chunks=((2, 2, 2, 2),))
    b = rng.normal(size=(8,), chunks=((2, 3, 3),))

    with pytest.raises(ValueError) as excinfo:
        da.apply_gufunc(
            foo, "(),()->()", a, b, output_dtypes=float, allow_rechunk=False
        )
    assert "with different chunksize present" in str(excinfo.value)


def test_apply_gufunc_infer_dtype():
    x = np.arange(50).reshape((5, 10))
    y = np.arange(10)
    dx = da.from_array(x, chunks=5)
    dy = da.from_array(y, chunks=5)

    def foo(x, *args, **kwargs):
        cast = kwargs.pop("cast", "i8")
        return (x + sum(args)).astype(cast)

    dz = apply_gufunc(foo, "(),(),()->()", dx, dy, 1)
    z = foo(dx, dy, 1)
    assert_eq(dz, z)

    dz = apply_gufunc(foo, "(),(),()->()", dx, dy, 1, cast="f8")
    z = foo(dx, dy, 1, cast="f8")
    assert_eq(dz, z)

    dz = apply_gufunc(foo, "(),(),()->()", dx, dy, 1, cast="f8", output_dtypes="f8")
    z = foo(dx, dy, 1, cast="f8")
    assert_eq(dz, z)

    def foo(x):
        raise RuntimeError("Woops")

    with pytest.raises(ValueError) as e:
        apply_gufunc(foo, "()->()", dx)
    msg = str(e.value)
    assert msg.startswith("`dtype` inference failed")
    assert "Please specify the dtype explicitly" in msg
    assert "RuntimeError" in msg

    # Multiple outputs
    def foo(x, y):
        return x + y, x - y

    z0, z1 = apply_gufunc(foo, "(),()->(),()", dx, dy)

    assert_eq(z0, dx + dy)
    assert_eq(z1, dx - dy)


@pytest.mark.parametrize("keepdims", [False, True])
def test_apply_gufunc_axis_01(keepdims):
    def mymedian(x):
        return np.median(x, axis=-1)

    a = np.random.default_rng().standard_normal((10, 5))
    da_ = da.from_array(a, chunks=2)

    m = np.median(a, axis=0, keepdims=keepdims)
    dm = apply_gufunc(
        mymedian, "(i)->()", da_, axis=0, keepdims=keepdims, allow_rechunk=True
    )
    assert_eq(m, dm)


def test_apply_gufunc_axis_02():
    def myfft(x):
        return np.fft.fft(x, axis=-1)

    a = np.random.default_rng().standard_normal((10, 5))
    da_ = da.from_array(a, chunks=2)

    m = np.fft.fft(a, axis=0)
    dm = apply_gufunc(myfft, "(i)->(i)", da_, axis=0, allow_rechunk=True)
    assert_eq(m, dm)


def test_apply_gufunc_axis_02b():
    def myfilter(x, cn=10, axis=-1):
        y = np.fft.fft(x, axis=axis)
        y[cn:-cn] = 0
        nx = np.fft.ifft(y, axis=axis)
        return np.real(nx)

    a = np.random.default_rng().standard_normal((3, 6, 4))
    da_ = da.from_array(a, chunks=2)

    m = myfilter(a, axis=1)
    dm = apply_gufunc(myfilter, "(i)->(i)", da_, axis=1, allow_rechunk=True)
    assert_eq(m, dm)


def test_apply_gufunc_axis_03():
    def mydiff(x):
        return np.diff(x, axis=-1)

    a = np.random.default_rng().standard_normal((3, 6, 4))
    da_ = da.from_array(a, chunks=2)

    m = np.diff(a, axis=1)
    dm = apply_gufunc(
        mydiff, "(i)->(i)", da_, axis=1, output_sizes={"i": 5}, allow_rechunk=True
    )
    assert_eq(m, dm)


@pytest.mark.parametrize("axis", [-2, -1, None])
def test_apply_gufunc_axis_keepdims(axis):
    def mymedian(x):
        return np.median(x, axis=-1)

    a = np.random.default_rng().standard_normal((10, 5))
    da_ = da.from_array(a, chunks=2)

    m = np.median(a, axis=axis or -1, keepdims=True)
    dm = apply_gufunc(
        mymedian, "(i)->()", da_, axis=axis, keepdims=True, allow_rechunk=True
    )
    assert_eq(m, dm)


@pytest.mark.parametrize("axes", [[0, 1], [(0,), (1,)]])
def test_apply_gufunc_axes_01(axes):
    def mystats(x, y):
        return np.std(x, axis=-1) * np.mean(y, axis=-1)

    rng = np.random.default_rng()
    a = rng.standard_normal((10, 5))
    b = rng.standard_normal((5, 6))
    da_ = da.from_array(a, chunks=2)
    db_ = da.from_array(b, chunks=2)

    m = np.std(a, axis=0) * np.mean(b, axis=1)
    dm = apply_gufunc(mystats, "(i),(j)->()", da_, db_, axes=axes, allow_rechunk=True)
    assert_eq(m, dm)


def test_apply_gufunc_axes_02():
    def matmul(x, y):
        return np.einsum("...ij,...jk->...ik", x, y)

    rng = np.random.default_rng()
    a = rng.standard_normal((3, 2, 1))
    b = rng.standard_normal((3, 7, 5))

    da_ = da.from_array(a, chunks=2)
    db = da.from_array(b, chunks=3)

    m = np.einsum("jiu,juk->uik", a, b)
    dm = apply_gufunc(
        matmul,
        "(i,j),(j,k)->(i,k)",
        da_,
        db,
        axes=[(1, 0), (0, -1), (-2, -1)],
        allow_rechunk=True,
    )
    assert_eq(m, dm)


def test_apply_gufunc_axes_two_kept_coredims():
    rng = da.random.default_rng()
    a = rng.normal(size=(20, 30), chunks=(10, 30))
    b = rng.normal(size=(10, 1, 40), chunks=(5, 1, 40))

    def outer_product(x, y):
        return np.einsum("i,j->ij", x, y)

    c = apply_gufunc(outer_product, "(i),(j)->(i,j)", a, b, vectorize=True)
    assert c.compute().shape == (10, 20, 30, 40)


@pytest.mark.xfail(
    da._array_expr_enabled(), reason="numba doesn't tokenize deterministically"
)
def test_apply_gufunc_via_numba_01():
    numba = pytest.importorskip("numba")

    @numba.guvectorize(
        [(numba.float64[:], numba.float64[:], numba.float64[:])], "(n),(n)->(n)"
    )
    def g(x, y, res):
        for i in range(x.shape[0]):
            res[i] = x[i] + y[i]

    rng = da.random.default_rng()
    a = rng.normal(size=(20, 30), chunks=30)
    b = rng.normal(size=(20, 30), chunks=30)

    x = a + b
    y = g(a, b, axis=0)

    assert_eq(x, y)


@pytest.mark.xfail(
    da._array_expr_enabled(), reason="numba doesn't tokenize deterministically"
)
def test_apply_gufunc_via_numba_02():
    numba = pytest.importorskip("numba")

    @numba.guvectorize([(numba.float64[:], numba.float64[:])], "(n)->()")
    def mysum(x, res):
        res[0] = 0.0
        for i in range(x.shape[0]):
            res[0] += x[i]

    a = da.random.default_rng().normal(size=(20, 30), chunks=30)

    x = a.sum(axis=0, keepdims=True)
    y = mysum(a, axis=0, keepdims=True)
    assert_eq(x, y)


def test_preserve_meta_type():
    sparse = pytest.importorskip("sparse")

    def stats(x):
        return np.sum(x, axis=-1), np.mean(x, axis=-1)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=(5, 5, 30))
    a = a.map_blocks(sparse.COO.from_numpy)
    sum, mean = apply_gufunc(stats, "(i)->(),()", a, output_dtypes=2 * (a.dtype,))

    assert isinstance(a._meta, sparse.COO)
    assert isinstance(sum._meta, sparse.COO)
    assert isinstance(mean._meta, sparse.COO)

    assert_eq(sum, sum)
    assert_eq(mean, mean)


def test_apply_gufunc_with_meta():
    def stats(x):
        return np.mean(x, axis=-1), np.std(x, axis=-1, dtype=np.float32)

    a = da.random.default_rng().normal(size=(10, 20, 30), chunks=(5, 5, 30))
    meta = (np.ones(0, dtype=np.float64), np.ones(0, dtype=np.float32))
    result = apply_gufunc(stats, "(i)->(),()", a, meta=meta)
    expected = stats(a.compute())
    assert_eq(expected[0], result[0])
    assert_eq(expected[1], result[1])


@pytest.mark.xfail(da._array_expr_enabled(), reason="Create our Own Scalar Class")
def test_as_gufunc_with_meta():
    stack = da.ones((1, 50, 60), chunks=(1, -1, -1))
    expected = (stack, stack.max())

    meta = (np.array((), dtype=np.float64), np.array((), dtype=np.float64))

    @da.as_gufunc(signature="(i,j) ->(i,j), ()", meta=meta)
    def array_and_max(arr):
        return arr, np.atleast_1d(arr.max())

    result = array_and_max(stack)
    assert_eq(expected[0], result[0])

    # Because `np.max` returns a scalar instead of an `np.ndarray`, we cast
    # the expected output to a `np.ndarray`, as `meta` defines the output
    # should be.
    assert_eq(np.array([expected[1].compute()]), result[1].compute())


def test_gufunc_chunksizes_adjustment():
    def foo(x, *args):
        # simulating xarray interpolate (kind off)
        return x

    arr = da.random.random((1, 459, 750), chunks=(1, -1, 250))
    arr2 = da.random.random((750,), chunks=(-1,))

    result = apply_gufunc(
        foo,
        "(dim0_0),(dim0_1),(dim0_2)->(dim0)",
        *[arr, arr2, arr2.copy()],
        keepdims=False,
        output_dtypes=["float64"],
        output_sizes={"dim0": 750},
        vectorize=False,
        allow_rechunk=True,
    )
    assert result.chunks == ((1,), (153, 153, 153), (750,))
    assert_eq(result, arr.compute())


def test_apply_gufunc_malformed_output_shape_issue_8844():
    # Regression test for https://github.com/dask/dask/issues/8844
    raw = np.arange(25).reshape((5, 5))
    a = da.from_array(raw, chunks=(5, 1))

    # Positive control: core dimension is moved to the last axis
    good = apply_gufunc(lambda x: x.sum(-1), "(i)->()", a, axes=[0])
    assert good.shape == (5,)
    assert_eq(good, raw.sum(axis=0))

    # Negative case: sum(0) reduces loop axis instead of core axis
    bad = apply_gufunc(lambda x: x.sum(0), "(i)->()", a, axes=[0])
    assert bad.shape == (5,)
    with pytest.raises(
        ValueError,
        match=r"Unexpected output block shape.*'\(i\)->\(\)'.*got \(5,\), expected \(1,\).*trailing axes",
    ):
        bad.compute()

    # Preserve downstream laziness and token naming across legacy and array_expr
    calls = 0

    def bad_sum(x):
        nonlocal calls
        calls += 1
        return x.sum(0)

    lazy_bad = apply_gufunc(bad_sum, "(i)->()", a, axes=[0], output_dtypes=a.dtype)
    downstream = lazy_bad + 1
    assert calls == 0
    prefixes = {k[0].split("-")[0] for k in downstream.dask if isinstance(k, tuple)}
    assert {"bad_sum", "bad_sum_0"} <= prefixes
    with pytest.raises(ValueError, match=r"got \(5,\), expected \(1,\)"):
        downstream.compute()
    assert calls > 0


def test_apply_gufunc_output_shape_validation_cases():
    raw = np.arange(25, dtype=float).reshape((5, 5))
    a = da.from_array(raw, chunks=(5, 1))

    # Wrong ndim (scalar () instead of (1,))
    bad_scalar = apply_gufunc(
        lambda x: x.sum(), "(i)->()", a, axes=[0], output_dtypes=a.dtype
    )
    with pytest.raises(ValueError, match=r"got \(\), expected \(1,\)"):
        bad_scalar.compute()

    # Output core mismatch vs valid output_sizes with output axis transposition
    bad_diff = apply_gufunc(
        lambda x: np.diff(x, axis=-1),
        "(i)->(i)",
        a,
        axes=[0, 0],
        output_dtypes=a.dtype,
    )
    with pytest.raises(ValueError, match=r"got \(1, 4\), expected \(1, 5\)"):
        bad_diff.compute()

    good_diff = apply_gufunc(
        lambda x: np.diff(x, axis=-1),
        "(i)->(i)",
        a,
        axes=[0, 0],
        output_sizes={"i": 4},
        output_dtypes=a.dtype,
    )
    assert_eq(good_diff, np.diff(raw, axis=0))

    # Broadcasting and keepdims
    b_raw = np.arange(20, dtype=float).reshape((4, 5))
    b = da.from_array(b_raw, chunks=(2, 5))
    c = da.ones((1, 5), chunks=(1, 5), dtype=float)
    assert_eq(
        apply_gufunc(lambda x, y: (x + y).sum(-1), "(i),(i)->()", b, c),
        (b_raw + 1.0).sum(axis=-1),
    )
    with pytest.raises(ValueError, match=r"got \(1,\), expected \(2,\)"):
        apply_gufunc(
            lambda x, y: y.sum(-1), "(i),(i)->()", b, c, output_dtypes=float
        ).compute()

    assert_eq(
        apply_gufunc(lambda x: x.sum(-1), "(i)->()", a, axes=[0], keepdims=True),
        raw.sum(axis=0, keepdims=True),
    )
    with pytest.raises(ValueError, match=r"got \(5,\), expected \(1,\)"):
        apply_gufunc(
            lambda x: x.sum(0),
            "(i)->()",
            a,
            axes=[0],
            keepdims=True,
            output_dtypes=float,
        ).compute()

    # Custom token and wrapper kwarg non-collision
    def with_kwargs(x, nout=0):
        return x.sum(-1) + nout

    res = apply_gufunc(
        with_kwargs,
        "(i)->()",
        a,
        axes=[0],
        output_dtypes=float,
        nout=2,
        token="custom_tok",
    )
    prefixes = {k[0].split("-")[0] for k in res.dask if isinstance(k, tuple)}
    assert {"custom_tok", "custom_tok_0"} <= prefixes
    assert_eq(res, raw.sum(axis=0) + 2)

    # MaskedArray duck array
    masked = np.ma.masked_array(raw, mask=np.eye(5, dtype=bool))
    dm = da.from_array(masked, chunks=(5, 1), asarray=False)
    res_m = apply_gufunc(lambda x: x.sum(-1), "(i)->()", dm, axes=[0]).compute()
    assert isinstance(res_m, np.ma.MaskedArray)
    assert_equal(res_m.data, masked.sum(axis=0).data)
    assert_equal(res_m.mask, masked.sum(axis=0).mask)
    with pytest.raises(ValueError, match=r"got \(5,\), expected \(1,\)"):
        apply_gufunc(
            lambda x: x.sum(0), "(i)->()", dm, axes=[0], meta=masked[:0, 0]
        ).compute()


@pytest.mark.xfail(
    da._array_expr_enabled(),
    reason="array-expr Blockwise._meta does not support tuple meta",
)
def test_apply_gufunc_output_shape_validation_multiple_outputs():
    raw = np.arange(25, dtype=float).reshape((5, 5))
    a = da.from_array(raw, chunks=(5, 1))

    s, m = apply_gufunc(lambda x: (x.sum(-1), x.mean(-1)), "(i)->(),()", a, axes=[0])
    assert_eq(s, raw.sum(axis=0))
    assert_eq(m, raw.mean(axis=0))

    _, m_bad = apply_gufunc(
        lambda x: (x.sum(-1), x.sum(0)),
        "(i)->(),()",
        a,
        axes=[0],
        output_dtypes=(float, float),
    )
    with pytest.raises(
        ValueError,
        match=r"Unexpected block shape for output 1.*got \(5,\), expected \(1,\)",
    ):
        m_bad.compute()

    _, m_missing = apply_gufunc(
        lambda x: (x.sum(-1),),
        "(i)->(),()",
        a,
        axes=[0],
        output_dtypes=(float, float),
    )
    with pytest.raises(
        ValueError, match=r"Unexpected number of outputs.*got 1, expected 2"
    ):
        m_missing.compute()

    # Non-tuple/list indexable container with mixed output shapes
    def object_container(x):
        out = np.empty(2, dtype=object)
        out[0] = x * 3
        out[1] = x.sum()
        return out

    raw_vec = np.arange(5)
    vec = da.from_array(raw_vec, chunks=5)
    v_out, s_out = apply_gufunc(
        object_container, "(i)->(i),()", vec, output_dtypes=(int, int)
    )
    assert_eq(v_out, raw_vec * 3)
    assert_eq(s_out, raw_vec.sum())


def test_apply_gufunc_broadcast_core_dim():
    a = da.from_array(np.arange(4, dtype=np.int64), chunks=(4,))
    b = da.from_array(np.arange(1, dtype=np.int64), chunks=(1,))

    res = apply_gufunc(lambda x, y: x + y, "(i),(i)->(i)", a, b, output_dtypes=np.int64)
    assert res.shape == (4,)
    assert_eq(res, np.arange(4, dtype=np.int64))

    # Explicit output_sizes still takes precedence over resolved input core size
    res_override = apply_gufunc(
        lambda x, y: (x + y)[:2],
        "(i),(i)->(i)",
        a,
        b,
        output_sizes={"i": 2},
        output_dtypes=np.int64,
    )
    assert res_override.shape == (2,)
    assert_eq(res_override, np.arange(2, dtype=np.int64))

    # Returning the unbroadcasted size-1 block is still rejected
    bad = apply_gufunc(lambda x, y: y, "(i),(i)->(i)", a, b, output_dtypes=np.int64)
    with pytest.raises(ValueError, match=r"got \(1,\), expected \(4,\)"):
        bad.compute()

    # Zero-length shared core dimension stays 0
    z0 = da.from_array(np.arange(0, dtype=np.int64), chunks=(0,))
    z1 = da.from_array(np.arange(0, dtype=np.int64), chunks=(0,))
    res_zero = apply_gufunc(
        lambda x, y: x + y, "(i),(i)->(i)", z0, z1, output_dtypes=np.int64
    )
    assert res_zero.shape == (0,)
    assert_eq(res_zero, np.arange(0, dtype=np.int64))


def test_apply_and_validate_gufunc_helper_edge_cases():
    calls = 0
    sentinel = object()

    def passthrough(x):
        nonlocal calls
        calls += 1
        return sentinel

    assert (
        _apply_and_validate_gufunc(passthrough, (1,), ((),), None, "(i)->()", object())
        is sentinel
    )
    assert calls == 1

    calls = 0
    assert (
        _apply_and_validate_gufunc(
            passthrough, (2,), ((),), None, "(i,j)->()", np.arange(3)
        )
        is sentinel
    )
    assert calls == 1

    assert _resolve_core_shapes([(4,), (1,)], [0, 0], [("i",), ("i",)], {}) == {"i": 4}
    assert _resolve_core_shapes([(1,), (4,)], [0, 0], [("i",), ("i",)], {}) == {"i": 4}
    assert _resolve_core_shapes([(0,), (1,)], [0, 0], [("i",), ("i",)], {}) == {"i": 0}
    assert _resolve_core_shapes([(4,), (1,)], [0, 0], [("i",), ("i",)], {"i": 2}) == {
        "i": 2
    }
    unknown = _resolve_core_shapes([(np.nan,), (1,)], [0, 0], [("i",), ("i",)], {})
    assert np.isnan(unknown["i"])

    block = np.ones((2, 4))
    assert_equal(
        _apply_and_validate_gufunc(
            lambda x: x, (1,), ((np.nan,),), None, "(i)->(i)", block
        ),
        block,
    )
    with pytest.raises(ValueError, match=r"got \(3, 4\), expected \(2, nan\)"):
        _apply_and_validate_gufunc(
            lambda x: np.ones((3, 4)), (1,), ((np.nan,),), None, "(i)->(i)", block
        )
    with pytest.raises(ValueError, match=r"got \(4,\), expected \(2, nan\)"):
        _apply_and_validate_gufunc(
            lambda x: np.ones((4,)), (1,), ((np.nan,),), None, "(i)->(i)", block
        )
