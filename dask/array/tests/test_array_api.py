from __future__ import annotations

import numpy as np
import pytest

import dask.array as da

DTYPES = {
    "bool": np.dtype(np.bool_),
    "int8": np.dtype(np.int8),
    "int16": np.dtype(np.int16),
    "int32": np.dtype(np.int32),
    "int64": np.dtype(np.int64),
    "uint8": np.dtype(np.uint8),
    "uint16": np.dtype(np.uint16),
    "uint32": np.dtype(np.uint32),
    "uint64": np.dtype(np.uint64),
    "float32": np.dtype(np.float32),
    "float64": np.dtype(np.float64),
    "complex64": np.dtype(np.complex64),
    "complex128": np.dtype(np.complex128),
}

KIND_TO_NAMES = {
    "bool": ("bool",),
    "signed integer": ("int8", "int16", "int32", "int64"),
    "unsigned integer": ("uint8", "uint16", "uint32", "uint64"),
    "integral": (
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
    ),
    "real floating": ("float32", "float64"),
    "complex floating": ("complex64", "complex128"),
    "numeric": (
        "int8",
        "int16",
        "int32",
        "int64",
        "uint8",
        "uint16",
        "uint32",
        "uint64",
        "float32",
        "float64",
        "complex64",
        "complex128",
    ),
}


def test_array_api_version():
    assert da.__array_api_version__ == "2025.12"


def test_array_namespace_info():
    info = da.__array_namespace_info__()

    assert isinstance(info, da.__array_namespace_info__)
    assert info.capabilities() == {
        "boolean indexing": True,
        "data-dependent shapes": True,
        "max dimensions": 64,
    }
    assert info.devices() == ("cpu",)
    assert info.default_device() == "cpu"


@pytest.mark.parametrize("device", [None, "cpu"])
def test_default_dtypes(device):
    info = da.__array_namespace_info__()

    assert info.default_dtypes(device=device) == {
        "real floating": np.dtype(np.float64),
        "complex floating": np.dtype(np.complex128),
        "integral": np.dtype(np.intp),
        "indexing": np.dtype(np.intp),
    }


@pytest.mark.parametrize("device", ["gpu", "cuda", ""])
def test_invalid_device(device):
    info = da.__array_namespace_info__()

    with pytest.raises(ValueError, match="Unsupported device"):
        info.default_dtypes(device=device)
    with pytest.raises(ValueError, match="Unsupported device"):
        info.dtypes(device=device)


@pytest.mark.parametrize("device", [None, "cpu"])
def test_dtypes(device):
    info = da.__array_namespace_info__()

    assert info.dtypes(device=device) == DTYPES


@pytest.mark.parametrize("kind, names", KIND_TO_NAMES.items())
def test_dtypes_by_kind(kind, names):
    info = da.__array_namespace_info__()

    assert info.dtypes(kind=kind) == {name: DTYPES[name] for name in names}


def test_dtypes_kind_tuple():
    info = da.__array_namespace_info__()

    assert info.dtypes(kind=("bool", "real floating")) == {
        "bool": DTYPES["bool"],
        "float32": DTYPES["float32"],
        "float64": DTYPES["float64"],
    }


@pytest.mark.parametrize("kind", ["integer", "all", ("bool", "invalid")])
def test_invalid_dtype_kind(kind):
    info = da.__array_namespace_info__()

    with pytest.raises(ValueError, match="Unsupported dtype kind"):
        info.dtypes(kind=kind)


def test_dtypes_returns_copy():
    info = da.__array_namespace_info__()

    result = info.dtypes()
    result.pop("bool")
    assert "bool" in info.dtypes()
