from __future__ import annotations

import functools
import math
from collections.abc import Callable
from typing import Any, ClassVar

from dask.dataframe import methods
from dask.dataframe.dask_expr._expr import (
    Blockwise,
    Expr,
    Projection,
    plain_column_projection,
)
from dask.dataframe.utils import is_dataframe_like, is_series_like
from dask.utils import M


class CumulativeAggregations(Expr):
    _parameters: ClassVar[list[str]] = ["frame", "axis", "skipna"]
    _defaults: ClassVar[dict[str, Any]] = {"axis": None}

    chunk_operation = None
    aggregate_operation: Callable | None = None
    neutral_element: int | None = None

    def _divisions(self):
        return self.frame._divisions()

    @functools.cached_property
    def _meta(self):
        return self.frame._meta

    def _lower(self):
        chunks = CumulativeBlockwise(
            self.frame, self.axis, self.skipna, self.chunk_operation
        )
        chunks_last = TakeLast(chunks, self.skipna)
        return CumulativeFinalize(
            chunks, chunks_last, self.aggregate_operation, self.neutral_element
        )

    def _simplify_up(self, parent, dependents):
        if isinstance(parent, Projection):
            return plain_column_projection(self, parent, dependents)


class CumulativeBlockwise(Blockwise):
    _parameters: ClassVar[list[str]] = ["frame", "axis", "skipna", "operation"]
    _defaults: ClassVar[dict[str, Any]] = {"skipna": True, "axis": None}
    _projection_passthrough = True

    @functools.cached_property
    def _meta(self):
        return self.frame._meta

    @functools.cached_property
    def operation(self):
        return self.operand("operation")

    @functools.cached_property
    def _args(self) -> list:
        return self.operands[:-1]


class TakeLast(Blockwise):
    _parameters: ClassVar[list[str]] = ["frame", "skipna"]
    _projection_passthrough = True

    @staticmethod
    def operation(a, skipna=True):
        if skipna:
            if a.ndim == 1 and (a.empty or a.isna().all()):
                return None
            a = a.ffill()
        return a.tail(n=1).squeeze()


class CumulativeFinalize(Expr):
    _parameters: ClassVar[list[str]] = [
        "frame",
        "previous_partitions",
        "aggregator",
        "neutral_element",
    ]

    def _divisions(self):
        return self.frame._divisions()

    @functools.cached_property
    def _meta(self):
        return self.frame._meta

    def _layer(self) -> dict:
        dsk: dict[tuple, Any] = {}
        frame, previous_partitions = self.frame, self.previous_partitions
        dsk[(self._name, 0)] = (frame._name, 0)

        intermediate_name = f"{self._name}-intermediate"
        for i in range(1, self.frame.npartitions):
            if i == 1:
                dsk[(intermediate_name, i)] = (previous_partitions._name, i - 1)
            else:
                # aggregate with previous cumulation results
                dsk[(intermediate_name, i)] = (
                    cumulative_wrapper_intermediate,
                    self.aggregator,
                    (intermediate_name, i - 1),
                    (previous_partitions._name, i - 1),
                    self.neutral_element,
                )
            dsk[(self._name, i)] = (
                cumulative_wrapper,
                self.aggregator,
                (self.frame._name, i),
                (intermediate_name, i),
                self.neutral_element,
            )
        return dsk


def _is_empty_carry(x):
    # The last value of an empty partition is None or an empty Series/DataFrame
    return x is None or ((is_series_like(x) or is_dataframe_like(x)) and len(x) == 0)


def cumulative_wrapper(func, x, y, neutral_element):
    if _is_empty_carry(y):
        return x
    return func(x, y)


def cumulative_wrapper_intermediate(func, x, y, neutral_element):
    if _is_empty_carry(y):
        return x
    if _is_empty_carry(x):
        return y
    return methods._cum_aggregate_apply(func, x, y)


class CumSum(CumulativeAggregations):
    chunk_operation = M.cumsum
    aggregate_operation = staticmethod(methods.cumsum_aggregate)
    neutral_element = 0


class CumProd(CumulativeAggregations):
    chunk_operation = M.cumprod
    aggregate_operation = staticmethod(methods.cumprod_aggregate)
    neutral_element = 1


class CumMax(CumulativeAggregations):
    chunk_operation = M.cummax
    aggregate_operation = staticmethod(methods.cummax_aggregate)
    neutral_element = -math.inf  # type: ignore[assignment]


class CumMin(CumulativeAggregations):
    chunk_operation = M.cummin
    aggregate_operation = staticmethod(methods.cummin_aggregate)
    neutral_element = math.inf  # type: ignore[assignment]
