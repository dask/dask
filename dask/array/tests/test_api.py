from __future__ import annotations

import os
import subprocess
import sys
from types import ModuleType

import pytest

pytest.importorskip("numpy")

DA_EXPORTED_SUBMODULES = {"backends", "fft", "lib", "linalg", "ma", "overlap", "random"}


def test_api():
    """Tests that `dask.array.__all__` is correct"""
    import dask.array as da

    member_dict = vars(da)
    members = set(member_dict)
    # unexported submodules
    members -= {"tests"}
    members -= {
        m
        for m, mod in member_dict.items()
        if m not in DA_EXPORTED_SUBMODULES
        if isinstance(mod, ModuleType) and mod.__spec__.parent == "dask.array"
    }
    # imported utility modules
    members -= {"annotations", "builtins", "importlib", "warnings"}
    # private utilities and `__dunder__` members
    members -= {"ARRAY_EXPR_ENABLED"}
    members -= {m for m in members if m.startswith("_")}

    assert set(da.__all__) == members


def test_array_expr_enabled_type_checking():
    import dask.array as da

    assert not hasattr(da, "TYPE_CHECKING")

    env = os.environ.copy()
    env["DASK_ARRAY__QUERY_PLANNING"] = "true"
    out = subprocess.check_output(
        [
            sys.executable,
            "-c",
            (
                "import dask.array as da; "
                "assert da._array_expr_enabled() is True; "
                "assert da.Array.__module__ == 'dask.array._array_expr._collection'; "
                "assert not hasattr(da, 'TYPE_CHECKING'); "
                "print('ok')"
            ),
        ],
        env=env,
        text=True,
    )
    assert out.strip() == "ok"
