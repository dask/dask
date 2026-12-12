from __future__ import annotations

from typing import Any

import numpy as np
import pytest

import dask.array as da
from dask.base import collections_to_expr


def test_map_blocks_block_id_fusion():
    arr = da.ones((20, 10), chunks=(2, 5))

    def dummy(x, block_id=None, block_info=None):
        return x

    result = arr.map_blocks(dummy).astype("f8")
    dsk = collections_to_expr([result])
    assert len(dsk.__dask_graph__()) == 20


@pytest.mark.normal_and_array_expr
@pytest.mark.parametrize("add_axis", [False, True])
def test_map_blocks_enforce_ndim_with_metadata(add_axis: bool) -> None:
    values = np.arange(6)
    array = da.from_array(values, chunks=6)

    def transform(
        block: np.ndarray,
        block_id: tuple[int, ...] | None = None,
        block_info: dict[int | None, dict[str, Any]] | None = None,
    ) -> np.ndarray:
        assert block_id == (0,)
        assert block_info is not None
        assert block_info[None]["chunk-shape"] == (6,)
        return block[:, None] if add_axis else block

    result = array.map_blocks(transform, dtype=values.dtype, enforce_ndim=True)
    if add_axis:
        with pytest.raises(ValueError, match="Dimension mismatch:.*dims = 1.*Got 2"):
            result.compute(scheduler="synchronous")
    else:
        np.testing.assert_array_equal(result.compute(scheduler="synchronous"), values)
