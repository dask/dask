from __future__ import annotations

import numpy as np

import dask.array as da
from dask.array.utils import assert_eq
from dask.base import collections_to_expr


def test_map_blocks_block_id_fusion():
    arr = da.ones((20, 10), chunks=(2, 5))

    def dummy(x, block_id=None, block_info=None):
        return x

    result = arr.map_blocks(dummy).astype("f8")
    dsk = collections_to_expr([result])
    assert len(dsk.__dask_graph__()) == 20


def test_map_blocks_drop_axis_with_lower_ndim():
    # https://github.com/dask/dask/issues/11686
    # A lower-dimensional array lines up with the axes that remain after
    # drop_axis. Its own chunks are not concatenated just because a
    # higher-dimensional input drops an axis the smaller array does not have.
    array_3d = np.arange(24).reshape(2, 3, 4)
    array_2d = np.arange(6).reshape(2, 3)
    d3 = da.from_array(array_3d, chunks=(1, 2, 3))
    d2 = da.from_array(array_2d, chunks=(1, 2))

    def combine(block_3d, block_2d):
        return block_2d + block_3d.sum(axis=-1)

    result = da.map_blocks(combine, d3, d2, drop_axis=2, dtype=array_2d.dtype)
    assert result.shape == array_2d.shape
    assert result.chunks == d2.chunks
    assert_eq(result, array_2d + array_3d.sum(axis=-1))


def test_map_blocks_drop_leading_axis_keeps_trailing_alignment():
    # Dropping a leading axis still lines the shorter array up with the
    # trailing dimensions, same as NumPy broadcasting.
    array_3d = np.arange(24).reshape(2, 3, 4)
    array_2d = np.arange(12).reshape(3, 4)
    d3 = da.from_array(array_3d, chunks=(1, 3, 2))
    d2 = da.from_array(array_2d, chunks=(3, 2))

    def combine(block_3d, block_2d):
        return block_2d + block_3d.sum(axis=0)

    result = da.map_blocks(combine, d3, d2, drop_axis=0, dtype=array_2d.dtype)
    assert_eq(result, array_2d + array_3d.sum(axis=0))
