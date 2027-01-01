from __future__ import annotations

import pytest

from dask._task_spec import Alias, DataNode

pytest.importorskip("numpy")

import numpy as np

import dask
import dask.array as da
from dask.array.chunk import getitem
from dask.array.core import getter
from dask.array.optimization import fuse_slice, optimize, optimize_blockwise
from dask.array.utils import assert_eq
from dask.highlevelgraph import HighLevelGraph


def _check_get_task_eq(a, b) -> bool:
    """
    Check that two tasks (possibly containing nested tasks) are equal, where
    equality is lax by allowing the callable in a SubgraphCallable to be the same
    as a non-wrapped task.
    """
    if len(a) < 1 or len(a) != len(b):
        return False

    a_callable = a[0]
    b_callable = b[0]
    if a_callable != b_callable:
        return False

    for ae, be in zip(a[1:], b[1:]):
        if dask.core.istask(ae):
            if not _check_get_task_eq(ae, be):
                return False
        elif ae != be:
            return False
    return True


def test_optimize_with_getitem_fusion():
    dsk = {
        "a": "some-array",
        "b": (getter, "a", (slice(10, 20), slice(100, 200))),
        "c": (getter, "b", (5, slice(50, 60))),
    }

    result = optimize(dsk, ["c"])
    assert isinstance(result["c"], Alias)
    assert len(result) < len(dsk)


def test_fuse_slice():
    assert fuse_slice(slice(10, 15), slice(0, 5, 2)) == slice(10, 15, 2)

    assert fuse_slice((slice(100, 200),), (None, slice(10, 20))) == (
        None,
        slice(110, 120),
    )
    assert fuse_slice((slice(100, 200),), (slice(10, 20), None)) == (
        slice(110, 120),
        None,
    )
    assert fuse_slice((1,), (None,)) == (1, None)
    assert fuse_slice((1, slice(10, 20)), (None, None, 3, None)) == (
        1,
        None,
        None,
        13,
        None,
    )

    with pytest.raises(NotImplementedError):
        fuse_slice(slice(10, 15, 2), -1)
    # Regression test for #3076
    with pytest.raises(NotImplementedError):
        fuse_slice(None, np.array([0, 0]))


def test_fuse_slice_with_lists():
    assert fuse_slice(slice(10, 20, 2), [1, 2, 3]) == [12, 14, 16]
    assert fuse_slice([10, 20, 30, 40, 50], [3, 1, 2]) == [40, 20, 30]
    assert fuse_slice([10, 20, 30, 40, 50], 3) == 40
    assert fuse_slice([10, 20, 30, 40, 50], -1) == 50
    assert fuse_slice([10, 20, 30, 40, 50], slice(1, None, 2)) == [20, 40]
    assert fuse_slice(
        (slice(None), slice(0, 10), [1, 2, 3]), (slice(None), slice(1, 5), slice(None))
    ) == (slice(0, None), slice(1, 5), [1, 2, 3])
    assert fuse_slice(
        (slice(None), slice(None), [1, 2, 3]), (slice(None), slice(1, 5), 1)
    ) == (slice(0, None), slice(1, 5), 2)


def test_nonfusible_fancy_indexing():
    nil = slice(None)
    cases = [  # x[:, list, :][int, :, :]
        ((nil, [1, 2, 3], nil), (0, nil, nil)),
        # x[int, :, :][:, list, :]
        ((0, nil, nil), (nil, [1, 2, 3], nil)),
        # x[:, list, :, :][:, :, :, int]
        ((nil, [1, 2], nil, nil), (nil, nil, nil, 0)),
    ]

    for a, b in cases:
        with pytest.raises(NotImplementedError):
            fuse_slice(a, b)


def test_dont_fuse_numpy_arrays():
    x = np.ones(10)
    for _ in [(5,), (10,)]:
        y = da.from_array(x, chunks=(10,))

        dsk = y.__dask_optimize__(y.dask, y.__dask_keys__())
        assert (
            sum(
                isinstance(v, DataNode) and isinstance(v.value, np.ndarray)
                for v in dsk.values()
            )
            == 1
        )


def test_fuse_slices_with_alias():
    dsk = {
        "x": np.arange(16).reshape((4, 4)),
        ("dx", 0, 0): (getter, "x", (slice(0, 4), slice(0, 4))),
        ("alias", 0, 0): ("dx", 0, 0),
        ("dx2", 0): (getitem, ("alias", 0, 0), (slice(None), 0)),
    }
    keys = [("dx2", 0)]
    dsk2 = optimize(dsk, keys)
    assert len(dsk2) == 2


@pytest.mark.parametrize("chunks", [10, 5, 3])
def test_fuse_getter_with_asarray(chunks):
    x = np.ones(10) * 1234567890
    y = da.ones(10, chunks=chunks)
    z = x + y
    dsk = z.__dask_optimize__(z.dask, z.__dask_keys__())
    if chunks == 10:
        assert len(dsk) == 2 and any(isinstance(t, Alias) for t in dsk.values())
    else:
        assert any(
            isinstance(v, DataNode) and isinstance(v.value, np.ndarray)
            for v in dsk.values()
        )
    assert_eq(z, x + 1)


@pytest.mark.xfail(reason="blockwise fusion does not respect this, which is ok")
def test_turn_off_fusion():
    x = da.ones(10, chunks=(5,))
    y = da.sum(x + 1 + 2 + 3)

    a = y.__dask_optimize__(y.dask, y.__dask_keys__())

    with dask.config.set({"optimization.fuse.ave-width": 0}):
        b = y.__dask_optimize__(y.dask, y.__dask_keys__())

    assert dask.get(a, y.__dask_keys__()) == dask.get(b, y.__dask_keys__())
    assert len(a) < len(b)


def test_disable_lowlevel_fusion():
    """Check that by disabling fusion, the HLG survives through optimizations"""

    with dask.config.set({"optimization.fuse.active": False}):
        y = da.ones(3, chunks=(3,), dtype="int")
        optimize = y.__dask_optimize__
        dsk1 = y.__dask_graph__()
        dsk2 = optimize(dsk1, y.__dask_keys__())
        assert isinstance(dsk1, HighLevelGraph)
        assert isinstance(dsk2, HighLevelGraph)
        assert dsk1 == dsk2
        y = y.persist()
        assert isinstance(y.__dask_graph__(), HighLevelGraph)
        assert_eq(y, [1] * 3)


def test_array_creation_blockwise_fusion():
    """
    Check that certain array creation routines work with blockwise and can be
    fused with other blockwise operations.
    """
    x = da.ones(3, chunks=(3,))
    y = da.zeros(3, chunks=(3,))
    z = da.full(3, fill_value=2, chunks=(3,))
    a = x + y + z
    dsk1 = a.__dask_graph__()
    assert len(dsk1) == 5
    dsk2 = optimize_blockwise(dsk1)
    assert len(dsk2) == 1
    assert_eq(a, np.full(3, 3.0))


def test_gh3937():
    # test for github issue #3937
    x = da.from_array([1, 2, 3.0], (2,))
    x = da.concatenate((x, [x[-1]]))
    y = x.rechunk((2,))
    # This will produce Integral type indices that are not ints (np.int64), failing
    # the optimizer
    y = da.coarsen(np.sum, y, {0: 2})
    # How to trigger the optimizer explicitly?
    y.compute()


def test_double_dependencies():
    x = np.arange(56).reshape((7, 8))
    d = da.from_array(x, chunks=(4, 4))
    X = d + 1
    X = da.dot(X, X.T)

    assert_eq(X.compute(optimize_graph=False), X)


def test_fuse_roots():
    x = da.ones(10, chunks=(2,))
    y = da.zeros(10, chunks=(2,))
    z = (x + 1) + (2 * y**2)
    (zz,) = dask.optimize(z)
    # assert len(zz.dask) == 5
    assert sum(map(dask.istask, zz.dask.values())) == 5  # there are some aliases
    assert_eq(zz, z)


def test_fuse_roots_annotations():
    x = da.ones(10, chunks=(2,))
    y = da.zeros(10, chunks=(2,))

    with dask.annotate(foo="bar"):
        y = y**2

    z = (x + 1) + (2 * y)
    hlg = dask.blockwise.optimize_blockwise(z.dask)
    assert len(hlg.layers) == 3
    assert {"foo": "bar"} in [l.annotations for l in hlg.layers.values()]
    za = da.Array(hlg, z.name, z.chunks, z.dtype)
    assert_eq(za, z)


@pytest.mark.parametrize("optimize_graph", [True, False])
def test_optimize_blockwise_duplicate_dependency(optimize_graph):
    # Two blockwise operations in a row with duplicate name
    # (See: https://github.com/dask/dask/issues/8535)
    xx = da.from_array(np.array([[1, 1], [2, 2]]), chunks=1)
    xx = xx * 2
    z = da.matmul(xx, xx)

    # Compare to known answer
    result = z.compute(optimize_graph=optimize_graph)
    assert assert_eq(result, [[12, 12], [24, 24]])


@pytest.fixture
def h5_source(tmp_path, monkeypatch):
    import threading

    h5py = pytest.importorskip("h5py")
    reads = []
    lock = threading.Lock()
    read = h5py.Dataset.__getitem__

    def record(self, index, *args, **kwargs):
        reads.append((index, lock.locked()))
        return read(self, index, *args, **kwargs)

    monkeypatch.setattr(h5py.Dataset, "__getitem__", record)
    with h5py.File(tmp_path / "source.h5", "w") as f:
        yield f, reads, lock


@pytest.mark.parametrize("aliases", [1, 2])
@pytest.mark.parametrize("fancy", [False, True])
def test_alias_slices_reach_array(h5_source, aliases, fancy):
    f, reads, lock = h5_source
    x = np.arange(60).reshape(6, 10)
    source = f.create_dataset("data", data=x)
    a = da.from_array(source, chunks=(3, 10), lock=lock, fancy=fancy, name="source")
    b = da.concatenate([a, da.zeros_like(a)])
    if aliases == 2:
        b = da.concatenate([b, da.zeros_like(b)])
    reads.clear()
    result = b[1:6:2, 4].compute(scheduler="synchronous")
    np.testing.assert_array_equal(result, x[1:6:2, 4])
    assert len(reads) == 2
    assert all(locked for _, locked in reads)
    assert sum(x[index].size for index, _ in reads) == result.size


def test_alias_slices_do_not_narrow_shared_chunk():
    x = np.arange(16).reshape(4, 4)
    dsk = {
        "x": x,
        "read": (getter, "x", (slice(0, 4), slice(0, 4))),
        "alias": "read",
        "col": (getitem, "alias", (slice(None), 1)),
        "row": (getitem, "alias", (2, slice(None))),
    }
    keys = ["col", "row", "read"]
    column, row, whole = dask.get(optimize(dsk, keys), keys)
    np.testing.assert_array_equal(column, x[:, 1])
    np.testing.assert_array_equal(row, x[2])
    np.testing.assert_array_equal(whole, x)


@pytest.mark.parametrize(
    "index",
    [
        (slice(None), slice(1, 4, 2)),
        (slice(None, None, -1), 1),
        (slice(1, 1), slice(None)),
        (slice(None), [2, 1]),
        (None, slice(None), 1),
        (1, 1),
    ],
)
def test_alias_slice_result(index):
    x = np.arange(60).reshape(6, 10)
    dsk = {
        "x": x,
        "read": (getter, "x", (slice(1, 5), slice(1, 10, 2))),
        "alias": "read",
        "other": "alias",
        "select": (getitem, "other", index),
    }
    result = dask.get(optimize(dsk, ["select"]), "select")
    expected = x[1:5, 1:10:2][index]
    np.testing.assert_array_equal(result, expected)
    assert type(result) is type(expected)


@pytest.mark.parametrize("axis", [0, 1, 2])
@pytest.mark.parametrize("as_concat", [True, False])
def test_stack_slice_reaches_backend(h5_source, axis, as_concat):
    f, reads, lock = h5_source
    x = np.arange(60).reshape(6, 10)
    source = f.create_dataset("data", data=x)
    a = da.from_array(source, chunks=-1, name="source", lock=lock)
    b = da.ones_like(a)
    if as_concat:
        # xarray inserts an axis before concatenating single-time images.
        insert = [slice(None)] * x.ndim
        insert.insert(axis, None)
        stacked = da.concatenate([a[tuple(insert)], b[tuple(insert)]], axis=axis)
    else:
        stacked = da.stack([a, b], axis=axis)
    index = [slice(1, 5, 2), 4]
    index.insert(axis, slice(None))
    reads.clear()
    result = stacked[tuple(index)].compute(scheduler="synchronous")
    expected = np.stack([x, np.ones_like(x)], axis=axis)[tuple(index)]
    np.testing.assert_array_equal(result, expected)
    assert len(reads) == 1
    assert x[reads[0][0]].shape == (2, 1)


def test_alias_slice_does_not_retain_large_view():
    # A reader may itself implement partial reads by slicing a full array.
    x = np.arange(60).reshape(6, 10)
    dsk = {
        "x": x,
        "read": (getter, "x", (slice(0, 6), slice(0, 10))),
        "alias": "read",
        "col": (getitem, "alias", (slice(None), 2)),
    }
    result = dask.get(optimize(dsk, ["col"]), "col")
    np.testing.assert_array_equal(result, x[:, 2])
    assert not np.shares_memory(result, x)


@pytest.mark.parametrize("kind", ["concat", "stack", "expand"])
def test_empty_slice_after_join(kind):
    x = np.arange(60).reshape(6, 10)

    class Array:
        shape = x.shape
        dtype = x.dtype
        ndim = x.ndim

        def __getitem__(self, index):
            # cfgrib interprets a zero stop on header axes as an open bound.
            s, col = index
            return x[slice(s.start, s.stop or x.shape[0], s.step), col]

    a = da.from_array(Array(), chunks=-1, name="source", meta=x[:0, :0])
    b = da.zeros_like(a)
    if kind == "concat":
        result = da.concatenate([a, b])[:0, 2]
    elif kind == "stack":
        result = da.stack([a, b])[:, :0, 2]
    else:
        result = da.concatenate([a[None], b[None]])[:, :0, 2]
    assert result.compute(scheduler="synchronous").shape == result.shape


@pytest.mark.parametrize("inline_array", [False, True])
@pytest.mark.parametrize("chunks", [-1, 3])
@pytest.mark.parametrize("kind", ["concat", "stack"])
def test_masked_netcdf_after_join(inline_array, chunks, kind):
    netCDF4 = pytest.importorskip("netCDF4")

    with netCDF4.Dataset("masked.nc", mode="w", diskless=True) as f:
        f.createDimension("i", 6)
        var = f.createVariable("v", "i4", ("i",), fill_value=-77)
        var.missing_value = -88
        var[:] = [-77, 1, 0, -77, 2, -88]
        a = da.from_array(var, chunks=chunks, name="source", inline_array=inline_array)
        b = da.zeros_like(a)
        if kind == "concat":
            joined = da.concatenate([a, b])
            result = da.ma.filled(joined[:5])
        else:
            joined = da.stack([a, b])
            result = da.ma.filled(joined[:, :5])
        expected = result.compute(scheduler="synchronous", optimize_graph=False)
        actual = result.compute(scheduler="synchronous")
        np.testing.assert_array_equal(actual, expected)


@pytest.mark.parametrize("start", [0, 1])
@pytest.mark.parametrize("one_dimensional", [True, False])
def test_stride_over_full_chunk_after_join(h5_source, start, one_dimensional):
    f, reads, lock = h5_source
    x = np.arange(60) if one_dimensional else np.arange(60).reshape(6, 10)
    source = f.create_dataset("data", data=x)
    a = da.from_array(source, chunks=-1, name="source", lock=lock)
    b = da.zeros_like(a)
    joined = da.concatenate([a, b])
    if one_dimensional:
        selected = joined[start:60:2]
    else:
        selected = joined[:6, start::2]
    reads.clear()
    result = selected.compute(scheduler="synchronous")
    np.testing.assert_array_equal(result, x[..., start::2])
    assert len(reads) == 1
    assert reads[0][0][-1].step in (None, 1)


def test_numeric_xarray_slices_reach_backend(tmp_path, h5_source):
    xr = pytest.importorskip("xarray")
    pytest.importorskip("h5netcdf")
    _, reads, _ = h5_source
    x = np.arange(60).reshape(6, 10)
    path = tmp_path / "numeric.nc"
    xr.Dataset({"x": (("i", "j"), x)}).to_netcdf(path, engine="h5netcdf")
    with xr.open_dataset(path, engine="h5netcdf", chunks=-1) as ds:
        a = ds.x.data
        b = da.concatenate([a[None], da.zeros_like(a)[None]])
        reads.clear()
        actual = b[:, 1:5:2, 4].compute(scheduler="synchronous")
        np.testing.assert_array_equal(actual, [[14, 34], [0, 0]])
        assert sum(x[index].size for index, _ in reads) == 2


@pytest.mark.parametrize("chunks, start", [(100, 40), (200, 1)])
@pytest.mark.parametrize("method", ["blockwise", "map_blocks"])
def test_alias_slice_numpy_bounds(chunks, start, method):
    # Supplying a lock makes from_array use getter even on an ndarray.
    a = da.from_array(np.arange(2 * chunks), chunks=chunks, lock=True)
    b = da.concatenate([a, da.zeros_like(a)])
    window = (slice(np.int8(start), np.int8(start + 3)),)
    if method == "blockwise":
        y = da.blockwise(
            getitem, "i", b, "i", window, None, dtype=b.dtype, adjust_chunks={"i": 3}
        )
    else:
        y = b.map_blocks(getitem, window, dtype=b.dtype, chunks=(3,))
    expected = np.r_[start : start + 3, chunks + start : chunks + start + 3, [0] * 6]
    np.testing.assert_array_equal(y.compute(scheduler="synchronous"), expected)


@pytest.mark.parametrize("kind", ["cftime", "datetime", "timedelta"])
@pytest.mark.filterwarnings("ignore:Unable to decode time axis")
@pytest.mark.filterwarnings("ignore:Can't decode floating point")
def test_alias_slice_preserves_cf_decoding(tmp_path, kind):
    xr = pytest.importorskip("xarray", minversion="2025.6.0")
    netcdf = pytest.importorskip("netCDF4")
    filename = tmp_path / "time.nc"
    with netcdf.Dataset(filename, mode="w") as f:
        f.createDimension("i", 4)
        for k in ("a", "b"):
            v = f.createVariable(k, "f8", ("i",))
            if kind == "cftime":
                v.units = "days since 2000-01-01"
                v[:] = [0, 1, 2, 150000]
            else:
                v.units = "seconds"
                if kind == "datetime":
                    v.units += " since 2000-01-01"
                else:
                    v.setncattr("dtype", "timedelta64[s]")
                v[:] = [0.25, 1.375, 2, 3]
    options = {}
    if kind == "datetime":
        options["decode_times"] = xr.coders.CFDatetimeCoder(time_unit="s")
    if kind == "timedelta":
        options["decode_timedelta"] = xr.coders.CFTimedeltaCoder(time_unit="s")
    with xr.open_dataset(filename, engine="netcdf4", chunks={"i": 4}, **options) as ds:
        y = xr.concat([ds.a, ds.b], dim="i").isel(i=slice(2, 6)).data
        expected = y.compute(scheduler="synchronous", optimize_graph=False)
        actual = y.compute(scheduler="synchronous")
        assert actual.dtype == expected.dtype
        assert type(actual[2]) is type(expected[2])
        np.testing.assert_array_equal(actual, expected)


@pytest.mark.parametrize("mode", ["delayed", "declared", "inferred", "passthrough"])
def test_alias_slice_masked_reader(mode):
    netcdf = pytest.importorskip("netCDF4")
    with netcdf.Dataset("masked.nc", mode="w", diskless=True) as f:
        f.createDimension("i", 6)
        var = f.createVariable("v", "i4", ("i",), fill_value=-77)
        var.missing_value = -88
        var[:] = [-77, 1, 0, -77, 2, -88]

        class Reader:
            shape = var.shape
            ndim = var.ndim
            dtype = var.dtype

            def __getitem__(self, index):
                return var[index]

        if mode == "passthrough":
            var.set_always_mask(False)
            a = da.from_array(Reader(), chunks=-1, name="source", asarray=False)
        elif mode == "delayed":
            reader = dask.delayed(lambda: var)()
            a = da.blockwise(
                getter,
                "i",
                reader,
                None,
                (slice(0, 6),),
                None,
                new_axes={"i": 6},
                dtype=var.dtype,
                meta=var[:0],
                name="source",
            )
        else:
            meta = var[:0] if mode == "declared" else None
            a = da.from_array(Reader(), chunks=-1, name="source", meta=meta)
        y = da.ma.filled(da.concatenate([a, da.zeros_like(a)])[:5])
        np.testing.assert_array_equal(
            y.compute(scheduler="synchronous"), [-88, 1, 0, -88, 2]
        )


@pytest.mark.parametrize("kind", ["text", "numeric"])
def test_alias_slice_list_conversion(kind):
    if kind == "text":
        x = np.array(["longword", "other", "a", "b"])
    else:
        x = np.array([3.5, 1.25, 2, 3], dtype=object)

    class Lists:
        shape = x.shape
        ndim = x.ndim
        dtype = x.dtype

        def __getitem__(self, index):
            return x[index].tolist()

    parts = [
        da.from_array(Lists(), chunks=-1, name=name, asarray=True, meta=x[:0])
        for name in ("left", "right")
    ]
    y = da.concatenate(parts)[2:6]
    actual = y.compute(scheduler="synchronous")
    expected = y.compute(scheduler="synchronous", optimize_graph=False)
    assert actual.dtype == expected.dtype
    np.testing.assert_array_equal(actual, expected)


@pytest.mark.parametrize("selection", [slice(None, 5), slice(1, 3)])
def test_conditional_mask_under_opaque_reader(selection):
    netCDF4 = pytest.importorskip("netCDF4")
    with netCDF4.Dataset("masked.nc", mode="w", diskless=True) as f:
        f.createDimension("i", 6)
        var = f.createVariable("v", "i4", ("i",), fill_value=-77)
        var.missing_value = -88
        var[:] = [-77, 1, 0, -77, 2, -88]
        var.set_always_mask(False)

        class Reader:
            shape, dtype, ndim = var.shape, var.dtype, var.ndim

            def __getitem__(self, index):
                return var[index]

        a = da.from_array(Reader(), chunks=-1, name="source")
        y = da.concatenate([a, da.zeros_like(a)])[selection]
        expected = y.compute(scheduler="synchronous", optimize_graph=False)
        actual = y.compute(scheduler="synchronous")
        assert type(actual) is type(expected)
        np.testing.assert_array_equal(np.ma.filled(actual), np.ma.filled(expected))


def test_h5_large_step_after_join(h5_source):
    f, _, lock = h5_source
    x = np.arange(60).reshape(6, 10)
    source = f.create_dataset("data", data=x)
    a = da.from_array(source, chunks=-1, name="source", lock=lock)
    out = da.concatenate([a, da.zeros_like(a)])[1 : 5 : 2**64, 4]
    np.testing.assert_array_equal(out.compute(), [14])


def test_custom_xarray_reader_after_join():
    xr = pytest.importorskip("xarray", minversion="2025.6.0")
    netcdf = pytest.importorskip("netCDF4")
    from xarray.core import indexing

    with netcdf.Dataset("masked.nc", mode="w", diskless=True) as f:
        f.createDimension("i", 6)
        var = f.createVariable("v", "i4", ("i",), fill_value=-77)
        var.missing_value = -88
        var[:] = [-77, 1, 0, -77, 2, -88]

        class Reader(xr.backends.BackendArray):
            shape, dtype = var.shape, var.dtype

            def __getitem__(self, index):
                value = indexing.explicit_indexing_adapter(
                    index, self.shape, indexing.IndexingSupport.BASIC, var.__getitem__
                )
                return np.ma.filled(value)

        x = xr.Variable(("i",), indexing.LazilyIndexedArray(Reader()))
        a = x.chunk({"i": -1}, name="source").data
        y = da.concatenate([a, da.zeros_like(a)])[:5]
        np.testing.assert_array_equal(
            y.compute(scheduler="synchronous"), [-88, 1, 0, -88, 2]
        )


def test_alias_slices_leave_reused_inner_graph_intact():
    from dask._task_spec import Task, TaskRef

    task = Task.fuse(
        Task("read", getter, TaskRef("x"), (slice(0, 6),)),
        Alias("alias", "read"),
        Task("select", getitem, TaskRef("alias"), (slice(None, 5),)),
        key="first",
    )
    other = task.substitute({"x": "y"}, key="second")
    graph = {
        "x": DataNode("x", np.arange(6)),
        "y": DataNode("y", np.arange(6)),
        "first": task,
        "second": other,
    }
    optimized = optimize(graph, ["first", "x"])
    np.testing.assert_array_equal(dask.get(optimized, "first"), np.arange(5))
    assert other.args[0]["read"].args[1] == (slice(0, 6),)


def test_alias_slices_keep_strict_cf_decoding(tmp_path):
    xr = pytest.importorskip("xarray")
    netcdf = pytest.importorskip("netCDF4")
    path = tmp_path / "scale.nc"
    with netcdf.Dataset(path, mode="w") as f:
        f.createDimension("i", 4)
        v = f.createVariable("v", "f4", ("i",))
        v[:] = [1, 2, 3, np.finfo("f4").max]
        v.scale_factor = np.float32(2)

    with xr.open_dataset(path, engine="netcdf4", chunks=-1) as ds:
        a = ds.v.data
        y = da.concatenate([a, da.zeros_like(a)])[:3]
        with np.errstate(over="raise"), pytest.raises(FloatingPointError):
            y.compute(scheduler="synchronous")
