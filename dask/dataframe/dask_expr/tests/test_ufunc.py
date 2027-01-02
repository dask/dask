from __future__ import annotations

import numpy as np
import pytest

import dask.array as da
from dask.dataframe.dask_expr import Index, from_pandas
from dask.dataframe.dask_expr.tests._util import _backend_library, assert_eq

pd = _backend_library()


@pytest.fixture
def pdf():
    pdf = pd.DataFrame({"x": range(100)})
    pdf["y"] = pdf.x // 7  # Not unique; duplicates span different partitions
    yield pdf


@pytest.fixture
def df(pdf):
    yield from_pandas(pdf, npartitions=10)


def test_ufunc(df, pdf):
    ufunc = "conj"
    dafunc = getattr(da, ufunc)
    npfunc = getattr(np, ufunc)

    pandas_type = pdf.__class__
    dask_type = df.__class__

    assert isinstance(dafunc(df), dask_type)
    assert_eq(dafunc(df), npfunc(pdf))

    if isinstance(npfunc, np.ufunc):
        assert isinstance(npfunc(df), dask_type)
    else:
        assert isinstance(npfunc(df), pandas_type)
    assert_eq(npfunc(df), npfunc(pdf))

    # applying Dask ufunc to normal Series triggers computation
    assert isinstance(dafunc(pdf), pandas_type)
    assert_eq(dafunc(df), npfunc(pdf))

    assert isinstance(dafunc(df.index), Index)
    assert_eq(dafunc(df.index), npfunc(pdf.index))

    if isinstance(npfunc, np.ufunc):
        assert isinstance(npfunc(df.index), Index)
    else:
        assert isinstance(npfunc(df.index), pd.Index)

    assert_eq(npfunc(df.index), npfunc(pdf.index))


@pytest.mark.parametrize(
    "ufunc",
    [
        np.mean,
        np.std,
        np.sum,
        np.cumsum,
        np.cumprod,
        np.var,
        np.min,
        np.max,
        np.all,
        np.any,
        np.prod,
    ],
)
def test_reducers(pdf, df, ufunc):
    assert_eq(ufunc(pdf, axis=0), ufunc(df, axis=0))


def test_clip(pdf, df):
    assert_eq(np.clip(pdf, 10, 20), np.clip(df, 10, 20))


@pytest.mark.normal_and_array_expr
def test_da_clip_preserves_dataframe_type(df, pdf):
    # da.clip preserves Dask DataFrame/Series and pandas collection types.
    result = da.clip(df, 10, 20)
    assert isinstance(result, type(df))
    assert_eq(result, np.clip(pdf, 10, 20))

    result = da.clip(df, 5.5, 40.5)
    assert isinstance(result, type(df))
    expected = np.clip(pdf, 5.5, 40.5)
    assert result.dtypes.tolist() == expected.dtypes.tolist()
    assert_eq(result, expected)

    result = da.clip(df.x, 10, 20)
    assert isinstance(result, type(df.x))
    assert_eq(result, np.clip(pdf.x, 10, 20))

    assert_eq(da.clip(df, min=10, max=20), np.clip(pdf, 10, 20))
    assert_eq(da.clip(df, a_min=10, a_max=20), np.clip(pdf, 10, 20))
    assert_eq(da.clip(df, min=10), np.clip(pdf, 10, None))
    assert_eq(da.clip(df, max=20), np.clip(pdf, None, 20))

    # Plain pandas input is evaluated eagerly and keeps its type.
    result = da.clip(pdf, 5.5, 40.5)
    assert isinstance(result, type(pdf))
    assert_eq(result, expected)
    result = da.clip(pdf.x, 10, 20)
    assert isinstance(result, type(pdf.x))
    assert_eq(result, np.clip(pdf.x, 10, 20))
