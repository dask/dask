from __future__ import annotations

import inspect

import numpy as np
import pytest

import dask.array as da
from dask.array.numpy_compat import NUMPY_GE_200


def test_array_api_version():
    assert da.__array_api_version__ == "2025.12"


def test_array_namespace():
    x = da.ones(3, chunks=3)

    assert x.__array_namespace__() is da
    assert x.__array_namespace__(api_version=None) is da
    assert x.__array_namespace__(api_version="2025.12") is da
    assert x.__array_namespace__(api_version=da.__array_api_version__) is da


def test_array_namespace_signature():
    sig = inspect.signature(da.Array.__array_namespace__)
    assert list(sig.parameters) == ["self", "api_version"]
    assert sig.parameters["self"].kind is inspect.Parameter.POSITIONAL_ONLY
    assert sig.parameters["api_version"].kind is inspect.Parameter.KEYWORD_ONLY
    assert sig.parameters["api_version"].default is None


def test_array_namespace_api_version_keyword_only():
    x = da.ones(3, chunks=3)

    with pytest.raises(TypeError):
        x.__array_namespace__("2025.12")


@pytest.mark.parametrize(
    "api_version", ["2024.12", "1999.01", "", "invalid", 2025, object()]
)
def test_array_namespace_invalid_version(api_version):
    x = da.ones(3, chunks=3)

    with pytest.raises(ValueError, match="Unsupported Array API version"):
        x.__array_namespace__(api_version=api_version)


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


def test_isdtype():
    if NUMPY_GE_200:
        assert da.isdtype is np.isdtype
        assert "isdtype" in da.__all__
    else:
        assert not hasattr(da, "isdtype")
        assert "isdtype" not in da.__all__
