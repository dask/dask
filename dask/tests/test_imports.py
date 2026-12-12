from __future__ import annotations

import gc
import importlib
import sys
import weakref

import pytest


@pytest.fixture(autouse=True)
def invalidate_caches():
    importlib.invalidate_caches()


@pytest.mark.parametrize(
    "module",
    [
        "dask",
        "dask.bag",
        "dask.base",
        "dask.delayed",
        "dask.graph_manipulation",
        "dask.layers",
        "dask.multiprocessing",
        "dask.optimization",
        "dask.threaded",
    ],
)
def test_defaults(module):
    __import__(module)


def test_missing_jinja2_releases_importer(monkeypatch: pytest.MonkeyPatch) -> None:
    import dask.widgets

    monkeypatch.delattr(dask, "widgets")
    monkeypatch.delitem(sys.modules, "dask.widgets")
    monkeypatch.delitem(sys.modules, "dask.widgets.widgets", raising=False)
    monkeypatch.setitem(sys.modules, "jinja2", None)

    class Payload:
        pass

    def load() -> weakref.ReferenceType[Payload]:
        payload = Payload()
        importlib.import_module("dask.widgets")
        return weakref.ref(payload)

    ref = load()
    gc.collect()
    assert ref() is None

    with pytest.raises(ImportError, match="Dask diagnostics") as exc:
        dask.widgets.get_environment()
    assert isinstance(exc.value.__cause__, ImportError)
    assert exc.value.__cause__.name == "jinja2"


def test_array():
    pytest.importorskip("numpy")
    import dask.array  # noqa: F401


def test_pandas_pyarrow():
    pytest.importorskip("pandas")
    pytest.importorskip("pyarrow")
    import dask.dataframe  # noqa: F401


def test_bokeh():
    pytest.importorskip("bokeh")
    import dask.diagnostics  # noqa: F401


def test_distributed():
    pytest.importorskip("distributed")
    import dask.distributed  # noqa: F401
