from __future__ import annotations

import numpy as np
import pytest

import dask.array as da


def test_array_api_version():
    assert da.__array_api_version__ == "2025.12"


def test_array_namespace_info_basic():
    info = da.__array_namespace_info__()

    assert isinstance(info, da.__array_namespace_info__)

    capabilities = info.capabilities()
    assert capabilities == {
        "boolean indexing": True,
        "data-dependent shapes": True,
        "max dimensions": 64,
    }

    assert info.devices() == ("cpu",)
    assert info.default_device() == "cpu"


def test_array_namespace_info_default_dtypes():
    info = da.__array_namespace_info__()

    default_dtypes = info.default_dtypes()
    assert set(default_dtypes) == {
        "real floating",
        "complex floating",
        "integral",
        "indexing",
    }
    assert all(isinstance(dtype, np.dtype) for dtype in default_dtypes.values())
    assert default_dtypes["real floating"] == np.dtype(np.float64)
    assert default_dtypes["complex floating"] == np.dtype(np.complex128)
    assert default_dtypes["integral"] == default_dtypes["indexing"] == np.dtype(np.intp)


@pytest.mark.parametrize("device", [None, "cpu"])
def test_array_namespace_info_device(device):
    info = da.__array_namespace_info__()

    assert info.default_dtypes(device=device) == info.default_dtypes()
    assert info.dtypes(device=device) == info.dtypes()


@pytest.mark.parametrize("device", ["gpu", "cuda", ""])
def test_array_namespace_info_invalid_device(device):
    info = da.__array_namespace_info__()

    with pytest.raises(ValueError, match="Unsupported device"):
        info.default_dtypes(device=device)
    with pytest.raises(ValueError, match="Unsupported device"):
        info.dtypes(device=device)


def test_array_namespace_info_dtypes():
    info = da.__array_namespace_info__()

    dtypes = info.dtypes()
    assert all(isinstance(dtype, np.dtype) for dtype in dtypes.values())
    assert all(dtype == np.dtype(name) for name, dtype in dtypes.items())
    assert {"bool", "float64", "complex128"} <= dtypes.keys()


def test_array_namespace_info_dtypes_by_kind():
    info = da.__array_namespace_info__()

    bool_dtypes = info.dtypes(kind="bool")
    signed = info.dtypes(kind="signed integer")
    unsigned = info.dtypes(kind="unsigned integer")
    integral = info.dtypes(kind="integral")
    real = info.dtypes(kind="real floating")
    complex_ = info.dtypes(kind="complex floating")
    numeric = info.dtypes(kind="numeric")

    assert bool_dtypes == {"bool": np.dtype(np.bool_)}
    assert {"int8", "int64"} <= signed.keys()
    assert {"uint8", "uint64"} <= unsigned.keys()
    assert signed.keys().isdisjoint(unsigned.keys())
    assert integral == {**signed, **unsigned}
    assert {"float32", "float64"} <= real.keys()
    assert {"complex64", "complex128"} <= complex_.keys()
    assert numeric == {**integral, **real, **complex_}
    assert info.dtypes() == {**bool_dtypes, **numeric}

    for kind_dtypes in (
        bool_dtypes,
        signed,
        unsigned,
        integral,
        real,
        complex_,
        numeric,
    ):
        assert all(isinstance(dtype, np.dtype) for dtype in kind_dtypes.values())
        assert all(dtype == np.dtype(name) for name, dtype in kind_dtypes.items())


def test_array_namespace_info_dtypes_kind_tuple():
    info = da.__array_namespace_info__()

    expected = {**info.dtypes(kind="bool"), **info.dtypes(kind="real floating")}
    assert info.dtypes(kind=("bool", "real floating")) == expected


@pytest.mark.parametrize("kind", ["integer", "all", ("bool", "invalid")])
def test_array_namespace_info_invalid_dtype_kind(kind):
    info = da.__array_namespace_info__()

    with pytest.raises(ValueError, match="Unsupported dtype kind"):
        info.dtypes(kind=kind)


def test_array_namespace_info_dtypes_returns_copy():
    info = da.__array_namespace_info__()

    result = info.dtypes()
    result.pop("bool")
    assert "bool" in info.dtypes()


@pytest.mark.parametrize(
    "dtype, kind",
    [
        (np.bool_, "bool"),
        (np.dtype(np.bool_), "bool"),
        (np.int8, "signed integer"),
        (np.dtype(np.int32), "signed integer"),
        (np.uint16, "unsigned integer"),
        (np.int64, "integral"),
        (np.uint64, "integral"),
        (np.float16, "real floating"),
        (np.float32, "real floating"),
        (np.dtype("float64"), "real floating"),
        (np.complex64, "complex floating"),
        (np.complex128, "complex floating"),
        (np.int32, "numeric"),
        (np.float32, "numeric"),
        (np.complex128, "numeric"),
        (np.float32, np.float32),
        (np.float32, np.dtype("float32")),
        (np.dtype("float32"), np.float32),
    ],
)
def test_isdtype_true(dtype, kind):
    out = da.isdtype(dtype, kind)
    assert out is True


@pytest.mark.parametrize(
    "dtype, kind",
    [
        (np.bool_, "integral"),
        (np.int32, "bool"),
        (np.int32, "unsigned integer"),
        (np.uint32, "signed integer"),
        (np.float64, "integral"),
        (np.complex128, "real floating"),
        (np.bool_, "numeric"),
        (np.dtype("datetime64[ns]"), "numeric"),
        (np.dtype("timedelta64[ns]"), "integral"),
        (np.str_, "bool"),
        (np.object_, "numeric"),
        (np.float32, np.float64),
        (np.dtype("float32"), np.float64),
    ],
)
def test_isdtype_false(dtype, kind):
    out = da.isdtype(dtype, kind)
    assert out is False


@pytest.mark.parametrize(
    "dtype, kind, expected",
    [
        (np.float32, ("real floating", "complex floating"), True),
        (np.complex128, ("real floating", "complex floating"), True),
        (np.int32, ("real floating", "complex floating"), False),
        (np.int32, ("bool", np.int32), True),
        (np.uint8, (np.int8, np.uint8), True),
        (np.bool_, (np.int8, "numeric"), False),
        (np.float32, (), False),
    ],
)
def test_isdtype_tuple_kind(dtype, kind, expected):
    out = da.isdtype(dtype, kind)
    assert out is expected


@pytest.mark.parametrize("kind", ["integer", "floating", ("real floating", "invalid")])
def test_isdtype_invalid_kind_string(kind):
    with pytest.raises(ValueError, match="not a known kind name"):
        da.isdtype(np.float32, kind)


@pytest.mark.parametrize("kind", [1, None, float, bool, [np.float32], (np.float32, 1)])
def test_isdtype_invalid_kind_type(kind):
    with pytest.raises(TypeError, match="kind argument"):
        da.isdtype(np.float32, kind)


@pytest.mark.parametrize("dtype", ["float32", float, int, bool, None, np.ones(1), 1])
def test_isdtype_invalid_dtype(dtype):
    with pytest.raises(TypeError, match="dtype argument"):
        da.isdtype(dtype, "real floating")
