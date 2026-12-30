from __future__ import annotations

from typing import Literal

import numpy as np

DTypeKind = Literal[
    "bool",
    "signed integer",
    "unsigned integer",
    "integral",
    "real floating",
    "complex floating",
    "numeric",
]

_DTYPES: dict[str, np.dtype] = {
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

_KIND_TO_NAMES: dict[DTypeKind, tuple[str, ...]] = {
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


def _validate_device(device: str | None) -> None:
    if device not in (None, "cpu"):
        raise ValueError(f"Unsupported device: {device!r}")


class __array_namespace_info__:
    """Inspection utilities for the dask.array namespace.

    Implements the Array API ``__array_namespace_info__`` namespace.
    """

    __module__ = "dask.array"

    def capabilities(self) -> dict[str, bool | int | None]:
        """Return the array library capabilities."""
        return {
            "boolean indexing": True,
            "data-dependent shapes": True,
            "max dimensions": 64,
        }

    def devices(self) -> tuple[str, ...]:
        """Return the devices supported by dask.array."""
        return ("cpu",)

    def default_device(self) -> str:
        """Return the default device for new dask arrays."""
        return "cpu"

    def default_dtypes(self, *, device: str | None = None) -> dict[str, np.dtype]:
        """Return the default dtypes for new dask arrays."""
        _validate_device(device)
        return {
            "real floating": np.dtype(np.float64),
            "complex floating": np.dtype(np.complex128),
            "integral": np.dtype(np.intp),
            "indexing": np.dtype(np.intp),
        }

    def dtypes(
        self,
        *,
        device: str | None = None,
        kind: DTypeKind | tuple[DTypeKind, ...] | None = None,
    ) -> dict[str, np.dtype]:
        """Return the Array API dtypes supported by dask.array."""
        _validate_device(device)
        if kind is None:
            return dict(_DTYPES)
        if isinstance(kind, tuple):
            result: dict[str, np.dtype] = {}
            for k in kind:
                result.update(self.dtypes(kind=k))
            return result
        if kind not in _KIND_TO_NAMES:
            raise ValueError(f"Unsupported dtype kind: {kind!r}")
        return {name: _DTYPES[name] for name in _KIND_TO_NAMES[kind]}
