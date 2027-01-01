from __future__ import annotations

import numpy as np
import pytest

from dask.dataframe import from_array
from dask.dataframe.dask_expr import (
    DataFrame,
    FrameBase,
    Len,
    Series,
    concat,
    from_dict,
    from_pandas,
)
from dask.dataframe.dask_expr._describe import DescribeNumeric
from dask.dataframe.dask_expr.tests._util import _backend_library, assert_eq

# Set DataFrame backend for this module
pd = _backend_library()


@pytest.fixture
def pdf():
    pdf = pd.DataFrame({"x": range(100)})
    pdf["y"] = pdf.x * 10.0
    yield pdf


@pytest.fixture
def df(pdf):
    yield from_pandas(pdf, npartitions=10)


def test_concat_str(df):
    result = str(concat([df, df], join="inner"))
    expected = "Expr=Concat(frames=[df, df], join='inner')"
    assert expected in result, result


def test_concat(pdf, df):
    result = concat([df, df])
    expected = pd.concat([pdf, pdf])
    assert_eq(result, expected)
    assert all(div is None for div in result.divisions)


def test_concat_pdf(pdf, df):
    result = concat([df, pdf])
    expected = pd.concat([pdf, pdf])
    assert_eq(result, expected)
    assert all(div is None for div in result.divisions)


def test_concat_divisions(pdf, df):
    pdf2 = pdf.set_index(np.arange(200, 300))
    df2 = from_pandas(pdf2, npartitions=10)
    result = concat([df, df2])
    expected = pd.concat([pdf, pdf2])
    assert_eq(result, expected)
    assert not any(div is None for div in result.divisions)


@pytest.mark.parametrize("join", ["right", "left"])
def test_invalid_joins(join):
    with pytest.raises(ValueError, match="'join' must be"):
        concat([df, df], join=join)


def test_concat_invalid():
    with pytest.raises(TypeError, match="dfs must"):
        concat(df)
    with pytest.raises(ValueError, match="No objects to"):
        concat([])


def test_concat_one_object(df, pdf):
    result = concat([df])
    expected = pd.concat([pdf])
    assert_eq(result, expected)
    assert not any(div is None for div in result.divisions)


def test_concat_one_no_columns(df, pdf):
    result = concat([df, df[[]]])
    expected = pd.concat([pdf, pdf[[]]])
    assert_eq(result, expected)


def test_concat_multiple_no_columns(df, pdf):
    result = concat([df[[]], df[[]]])
    expected = pd.concat([pdf[[]], pdf[[]]])
    assert_eq(result, expected)


def test_concat_simplify(pdf, df):
    pdf2 = pdf.copy()
    pdf2["z"] = 1
    df2 = from_pandas(pdf2)
    q = concat([df, df2])[["z", "x"]]
    result = q.simplify()
    expected = concat([df[["x"]], df2[["x", "z"]]]).simplify()[["z", "x"]]
    assert result._name == expected._name

    assert_eq(q, pd.concat([pdf, pdf2])[["z", "x"]])


def test_concat_simplify_projection_not_added(pdf, df):
    pdf2 = pdf.copy()
    pdf2["z"] = 1
    df2 = from_pandas(pdf2)
    q = concat([df, df2])[["y", "x"]]
    result = q.simplify()
    expected = concat([df, df2[["x", "y"]]]).simplify()[["y", "x"]]
    assert result._name == expected._name

    assert_eq(q, pd.concat([pdf, pdf2])[["y", "x"]])


def test_concat_axis_one_co_aligned(pdf, df):
    df2 = df.add_suffix("_2")
    pdf2 = pdf.add_suffix("_2")
    assert_eq(concat([df, df2], axis=1), pd.concat([pdf, pdf2], axis=1))


def test_concat_axis_one_all_divisions_unknown(pdf):
    pdf = pdf.sort_values(by="x", ascending=False, ignore_index=True)
    pdf.index = list(reversed(pdf.index))
    df = from_pandas(pdf, npartitions=2, sort=False)
    pdf2 = pdf.add_suffix("_2")
    df2 = from_pandas(pdf2, npartitions=2, sort=False)
    with pytest.warns(UserWarning):
        assert_eq(concat([df, df2], axis=1), pd.concat([pdf, pdf2], axis=1))
    assert_eq(
        concat([df, df2], axis=1, ignore_unknown_divisions=True),
        pd.concat([pdf, pdf2], axis=1),
    )


def test_concat_axis_one_drop_dfs_not_selected(pdf, df):
    df2 = df.add_suffix("_2")
    pdf2 = pdf.add_suffix("_2")
    df3 = df.add_suffix("_3")
    pdf3 = pdf.add_suffix("_3")
    result = concat([df, df2, df3], axis=1)[["x", "y", "x_2"]].simplify()
    expected = concat([df, df2[["x_2"]]], axis=1).simplify()
    assert result._name == expected._name
    assert_eq(result, pd.concat([pdf, pdf2, pdf3], axis=1)[["x", "y", "x_2"]])


def test_concat_ignore_order():
    pdf1 = pd.DataFrame(
        {
            "x": pd.Categorical(
                ["a", "b", "c", "a"], categories=["a", "b", "c"], ordered=True
            )
        }
    )
    ddf1 = from_pandas(pdf1, 2)
    pdf2 = pd.DataFrame(
        {"x": pd.Categorical(["c", "b", "a"], categories=["c", "b", "a"], ordered=True)}
    )
    ddf2 = from_pandas(pdf2, 2)
    expected = pd.concat([pdf1, pdf2])
    expected["x"] = expected["x"].astype("category")
    result = concat([ddf1, ddf2], ignore_order=True)
    assert_eq(result, expected)


def test_concat_index(df, pdf):
    df2 = from_pandas(pdf, npartitions=3)
    result = concat([df, df2])
    expected = pd.concat([pdf, pdf])
    assert_eq(len(result), len(expected))

    query = Len(result.expr).optimize(fuse=False)
    expected = (0 + Len(df.expr) + Len(df2.expr)).optimize(fuse=False)
    assert query._name == expected._name


def test_concat_one_series(df):
    c = concat([df.x], axis=0)
    assert isinstance(c, Series)

    c = concat([df.x], axis=1)
    assert isinstance(c, DataFrame)


def test_concat_dataframe_empty():
    df = pd.DataFrame({"a": [100, 200, 300]}, dtype="int64")
    empty_df = pd.DataFrame([], dtype="int64")
    df_concat = pd.concat([df, empty_df])

    ddf = from_pandas(df, npartitions=1)
    empty_ddf = from_pandas(empty_df, npartitions=1)
    ddf_concat = concat([ddf, empty_ddf])
    assert_eq(df_concat, ddf_concat)


def test_concat_after_merge():
    pdf1 = pd.DataFrame(
        {"x": range(10), "y": [1, 2, 3, 4, 5] * 2, "z": ["cat", "dog"] * 5}
    )
    pdf2 = pd.DataFrame(
        {"i": range(10), "j": [2, 3, 4, 5, 6] * 2, "k": ["bird", "dog"] * 5}
    )
    _pdf1 = pdf1[pdf1["z"] == "cat"].merge(pdf2, left_on="y", right_on="j")
    _pdf2 = pdf1[pdf1["z"] == "dog"].merge(pdf2, left_on="y", right_on="j")
    ptotal = pd.concat([_pdf1, _pdf2])

    df1 = from_pandas(pdf1, npartitions=2)
    df2 = from_pandas(pdf2, npartitions=2)
    _df1 = df1[df1["z"] == "cat"].merge(df2, left_on="y", right_on="j")
    _df2 = df1[df1["z"] == "dog"].merge(df2, left_on="y", right_on="j")
    total = concat([_df1, _df2])

    assert_eq(total, ptotal, check_index=False)


def test_concat4_interleave_partitions():
    pdf1 = pd.DataFrame(
        np.random.randn(10, 5), columns=list("ABCDE"), index=list("abcdefghij")
    )
    pdf2 = pd.DataFrame(
        np.random.randn(13, 5), columns=list("ABCDE"), index=list("fghijklmnopqr")
    )
    pdf3 = pd.DataFrame(
        np.random.randn(13, 6), columns=list("CDEXYZ"), index=list("fghijklmnopqr")
    )

    ddf1 = from_pandas(pdf1, 2)
    ddf2 = from_pandas(pdf2, 3)
    ddf3 = from_pandas(pdf3, 2)

    cases = [
        [ddf1, ddf1],
        [ddf1, ddf2],
        [ddf1, ddf3],
        [ddf2, ddf1],
        [ddf2, ddf3],
        [ddf3, ddf1],
        [ddf3, ddf2],
    ]
    for case in cases:
        pdcase = [c.compute() for c in case]

        assert_eq(
            concat(case, interleave_partitions=True), pd.concat(pdcase, sort=False)
        )
        assert_eq(
            concat(case, join="inner", interleave_partitions=True),
            pd.concat(pdcase, join="inner", sort=False),
        )

    with pytest.raises(ValueError, match="'join' must be 'inner' or 'outer'"):
        concat([ddf1, ddf1], join="invalid", interleave_partitions=True)


def test_concat5():
    pdf1 = pd.DataFrame(
        np.random.randn(7, 5), columns=list("ABCDE"), index=list("abcdefg")
    )
    pdf2 = pd.DataFrame(
        np.random.randn(7, 6), columns=list("FGHIJK"), index=list("abcdefg")
    )
    pdf3 = pd.DataFrame(
        np.random.randn(7, 6), columns=list("FGHIJK"), index=list("cdefghi")
    )
    pdf4 = pd.DataFrame(
        np.random.randn(7, 5), columns=list("FGHAB"), index=list("cdefghi")
    )
    pdf5 = pd.DataFrame(
        np.random.randn(7, 5), columns=list("FGHAB"), index=list("fklmnop")
    )

    ddf1 = from_pandas(pdf1, 2)
    ddf2 = from_pandas(pdf2, 3)
    ddf3 = from_pandas(pdf3, 2)
    ddf4 = from_pandas(pdf4, 2)
    ddf5 = from_pandas(pdf5, 3)

    cases = [
        [ddf1, ddf2],
        [ddf1, ddf3],
        [ddf1, ddf4],
        [ddf1, ddf5],
        [ddf3, ddf4],
        [ddf3, ddf5],
        [ddf5, ddf1, ddf4],
        [ddf5, ddf3],
        [ddf1.A, ddf4.A],
        [ddf2.F, ddf3.F],
        [ddf4.A, ddf5.A],
        [ddf1.A, ddf4.F],
        [ddf2.F, ddf3.H],
        [ddf4.A, ddf5.B],
        [ddf1, ddf4.A],
        [ddf3.F, ddf2],
        [ddf5, ddf1.A, ddf2],
    ]

    for case in cases:
        pdcase = [c.compute() for c in case]

        assert_eq(
            concat(case, interleave_partitions=True),
            pd.concat(pdcase, sort=False),
        )

        assert_eq(
            concat(case, join="inner", interleave_partitions=True),
            pd.concat(pdcase, join="inner"),
        )

        assert_eq(concat(case, axis=1), pd.concat(pdcase, axis=1))

        assert_eq(
            concat(case, axis=1, join="inner"),
            pd.concat(pdcase, axis=1, join="inner"),
        )

    # Dask + pandas
    cases = [
        [ddf1, pdf2],
        [ddf1, pdf3],
        [pdf1, ddf4],
        [pdf1.A, ddf4.A],
        [ddf2.F, pdf3.F],
        [ddf1, pdf4.A],
        [ddf3.F, pdf2],
        [ddf2, pdf1, ddf3.F],
    ]

    for case in cases:
        pdcase = [c.compute() if isinstance(c, FrameBase) else c for c in case]

        assert_eq(concat(case, interleave_partitions=True), pd.concat(pdcase))

        assert_eq(
            concat(case, join="inner", interleave_partitions=True),
            pd.concat(pdcase, join="inner"),
        )

        assert_eq(concat(case, axis=1), pd.concat(pdcase, axis=1))

        assert_eq(
            concat(case, axis=1, join="inner"),
            pd.concat(pdcase, axis=1, join="inner"),
        )


def test_concat_series(pdf):
    pdf["z"] = 1
    df = from_pandas(pdf, npartitions=5)
    q = concat([df.y, df.x, df.z], axis=1)[["x", "y"]]
    df2 = df[["x", "y"]]
    expected = concat([df2.y, df2.x], axis=1)[["x", "y"]]
    assert q.optimize(fuse=False)._name == expected.optimize(fuse=False)._name
    assert_eq(q, pd.concat([pdf.y, pdf.x, pdf.z], axis=1)[["x", "y"]])


def test_concat_series_and_projection(df, pdf):
    result = concat([df.x, df.y], axis=1)["x"]
    expected = pd.concat([pdf.x, pdf.y], axis=1)["x"]
    assert_eq(result, expected)

    result = concat([df.x, df.y], axis=1)[["x"]]
    expected = pd.concat([pdf.x, pdf.y], axis=1)[["x"]]
    assert_eq(result, expected)


@pytest.mark.parametrize("npartitions", [1, 2])
@pytest.mark.parametrize("join", ["inner", "outer"])
def test_concat_single_partition_known_divisions(join, npartitions):
    df1 = from_dict({"a": [1, 2, 3], "b": [1, 2, 3]}, npartitions=npartitions)
    df2 = from_dict({"c": [1, 2]}, npartitions=npartitions)

    result = concat([df1, df2], axis=1, join=join)
    expected = pd.concat([df1.compute(), df2.compute()], axis=1, join=join)
    assert_eq(result, expected)


def test_concat_mixed_dtype_columns():
    arr = np.random.random(size=(500, 4))
    df1 = from_array(arr, chunksize=200, columns=[0, 1, 2, "_y"])
    df2 = from_array(arr, chunksize=200, columns=[0, 1, 2, "_y"])
    result = concat([df1, df2]).drop(["_y"], axis=1)
    expected = pd.concat([df1.compute(), df2.compute()]).drop(columns="_y")
    assert_eq(result, expected)


@pytest.mark.parametrize("axis", [0, 1])
@pytest.mark.parametrize("interleave_partitions", [True, False])
def test_concat_optimize_project(axis, interleave_partitions):
    df1 = from_dict({"a": range(10), "b": range(10)}, npartitions=2)
    df2 = from_dict({"c": [5, 2, 3] + list(range(7))}, npartitions=3)
    df2.clear_divisions()
    concatenated = concat(
        [df1, df2], axis=axis, interleave_partitions=interleave_partitions
    )
    optimized = concatenated.optimize()
    optimized_project = optimized[["a", "c"]]
    assert_eq(optimized_project, concatenated[["a", "c"]])
    assert (
        optimized_project.optimize()._name == concatenated[["a", "c"]].optimize()._name
    )


@pytest.fixture(params=[1, 2, 4])
def misaligned(request):
    # The two indexes only overlap partially
    pdf1 = pd.DataFrame({"a": [1, 2, 3, 4], "b": 1}, index=[0, 1, 2, 3])
    pdf2 = pd.DataFrame({"c": [1.0, 2.0, 3.0, 4.0], "d": 1}, index=[2, 3, 4, 5])
    npartitions = request.param
    return (
        pdf1,
        pdf2,
        from_pandas(pdf1, npartitions=npartitions),
        from_pandas(pdf2, npartitions=npartitions),
    )


@pytest.mark.parametrize("join", ["inner", "outer"])
@pytest.mark.parametrize(
    "select",
    [
        lambda x, y: [x[[]], y],
        lambda x, y: [x, y[[]]],
        lambda x, y: [x[[]], y[[]]],
        lambda x, y: [x[[]], y.c],
        lambda x, y: [x.a, y[[]]],
    ],
)
def test_concat_axis_one_no_columns_keeps_index(misaligned, join, select):
    # https://github.com/dask/dask/issues/12935
    pdf1, pdf2, df1, df2 = misaligned
    result = concat(select(df1, df2), axis=1, join=join)
    expected = pd.concat(select(pdf1, pdf2), axis=1, join=join)
    assert_eq(result, expected)


@pytest.mark.parametrize("join", ["inner", "outer"])
@pytest.mark.parametrize("columns", ["a", "c", ["a"], ["c"], ["b", "a"], []])
@pytest.mark.parametrize("series", [True, False])
def test_concat_axis_one_projection_keeps_index(misaligned, join, columns, series):
    pdf1, pdf2, df1, df2 = misaligned
    if series:
        pdf2, df2 = pdf2.c, df2.c
    result = concat([df1, df2], axis=1, join=join)[columns]
    expected = pd.concat([pdf1, pdf2], axis=1, join=join)[columns]
    assert_eq(result, expected)


@pytest.mark.parametrize("join", ["inner", "outer"])
@pytest.mark.parametrize(
    "func",
    [
        lambda df: df[df.a > 2],
        lambda df: df.rename_axis(index="other"),
        lambda df: df.loc[1:2],
    ],
)
def test_concat_axis_one_projection_same_parent(misaligned, join, func):
    # Both inputs come from the same frame but have a different index
    pdf, _, df, _ = misaligned
    result = concat([func(df)[["a"]], df[["b"]]], axis=1, join=join)
    expected = pd.concat([func(pdf)[["a"]], pdf[["b"]]], axis=1, join=join)
    assert_eq(result["a"], expected["a"])
    assert_eq(result["b"], expected["b"])


def test_concat_axis_one_projection_new_index():
    pdf = pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]}, index=[2, 3, 4])
    df = from_pandas(pdf, npartitions=1)
    for func in [
        lambda df: df.a.reset_index(drop=True),
        lambda df: (df.index + 1).to_frame(name="a"),
        lambda df: df.a.rename(lambda x: x + 1),
        # The union of two different indexes
        lambda df: (df.a[df.a > 2] + df.a[df.a < 2]).rename("a"),
        lambda df: (df.a[df.a < 2] + df.a[df.a > 2]).rename("a"),
    ]:
        result = concat([func(df), df[["b"]]], axis=1)
        expected = pd.concat([func(pdf), pdf[["b"]]], axis=1)
        assert_eq(result["a"], expected["a"])
        assert_eq(result["b"], expected["b"])


def test_concat_axis_one_projection_add_prefix():
    pdf = pd.DataFrame({"a": [1, 2], "b": [3, 4]}, index=["p", "q"])
    df = from_pandas(pdf, npartitions=2)
    result = concat([df.a.add_prefix("x"), df[["b"]]], axis=1)["b"]
    expected = pd.concat([pdf.a.add_prefix("x"), pdf[["b"]]], axis=1)["b"]
    assert_eq(result, expected)


def test_concat_axis_one_projection_drops_shared_index(misaligned):
    _, _, df1, df2 = misaligned
    unused = [
        df1[["b"]] * 2,
        df1[["b"]].cumsum(),
        (df1.b + df1.b.sum()).rename("e"),
        df1[["b"]].optimize(fuse=False),
    ]
    for frame in unused:
        result = concat([df1.a + 1, frame, df2], axis=1)[["a", "c", "d"]]
        expected = concat([df1.a + 1, df2], axis=1)
        assert result.simplify()._name == expected.simplify()._name

    # A single frame is enough to keep the index
    result = concat([df1[["a"]], df1[["b"]], df2], axis=1)[["c", "d"]]
    expected = concat([df1[[]], df2], axis=1)
    assert result.simplify()._name == expected.simplify()._name


def test_projection_describe_mode():
    pdf = pd.DataFrame(
        {
            "x": [1, 1, 2, 3],
            "y": [1.0, 2.0, 3.0, 4.0],
            "t": pd.date_range("2020-01-01", periods=4),
        }
    )
    df = from_pandas(pdf, npartitions=2)

    # Only compute what was selected if the statistics are the same
    result = df[["x", "y"]].describe()["x"].simplify()
    assert len(list(result.expr.find_operations(DescribeNumeric))) == 1
    # There is no std for datetimes
    assert "std" in df.describe()["t"].compute().index

    # Every value of y is a mode
    assert_eq(df[["x", "y"]].mode()["x"], pdf[["x", "y"]].mode()["x"])


def test_concat_axis_one_series_with_empty_partitions():
    pser = pd.Series([1, 2, 3, 4], index=[0, 1, 8, 9], name="s")
    pdf = pd.DataFrame({"x": [1, 2, 3, 4]}, index=[0, 1, 8, 9])
    ser, df = from_pandas(pser, npartitions=2), from_pandas(pdf, npartitions=2)
    result = concat([ser, df[df.x > 3]], axis=1)["s"]
    expected = pd.concat([pser, pdf[pdf.x > 3]], axis=1)["s"]
    assert_eq(result, expected)


def test_concat_axis_one_single_partition_divisions():
    pdf1 = pd.DataFrame({"a": [1, 2]}, index=[1, 2])
    pdf2 = pd.DataFrame({"b": range(6)})
    pdf3 = pd.DataFrame({"c": range(6)})
    df1, df2 = from_pandas(pdf1, npartitions=1), from_pandas(pdf2, npartitions=1)
    df3 = from_pandas(pdf3, npartitions=2)
    result = concat([df1, df2], axis=1)
    assert result.divisions == result.optimize().divisions == (0, 5)
    # The outer concat repartitions based on the divisions of the inner one
    expected = pd.concat([pd.concat([pdf1, pdf2], axis=1), pdf3], axis=1)
    assert_eq(concat([result, df3], axis=1), expected)


@pytest.mark.parametrize("npartitions", [1, 2])
def test_concat_axis_one_empty_pandas(npartitions):
    pdf = pd.DataFrame({"a": [1, 2, 3]})
    df = from_pandas(pdf, npartitions=npartitions)
    assert_eq(concat([pd.DataFrame(), df], axis=1), pdf)
    assert_eq(concat([df, pd.DataFrame()], axis=1), pdf)


def test_concat_axis_one_all_empty_pandas():
    result = concat([pd.DataFrame(), pd.DataFrame()], axis=1)
    assert_eq(result, pd.DataFrame(), check_index_type=False)


@pytest.mark.filterwarnings("ignore:Sorting by default")
def test_concat_axis_one_projection_to_timestamp():
    pdf = pd.DataFrame(
        {"a": [1, 2], "b": [3, 4]}, index=pd.period_range("2020", periods=2, freq="D")
    )
    df = from_pandas(pdf, npartitions=1)

    def func(df, m):
        frames = [df[["a"]].to_timestamp(), df[["b"]].to_timestamp(how="end")]
        return m(frames, axis=1)["a"]

    assert_eq(func(df, concat), func(pdf, pd.concat))


def test_concat_axis_one_projection_assigned_index():
    pdf = pd.DataFrame({"a": [1, 2], "b": [3, 4], "i": [7, 8]})
    df = from_pandas(pdf, npartitions=1)

    def func(df, m):
        renamed = df[["a"]].copy()
        renamed.index = df.i
        return m([renamed, df[["b"]]], axis=1)["b"]

    # Assigning an index doesn't update the divisions
    assert_eq(func(df, concat), func(pdf, pd.concat), check_divisions=False)


def test_concat_axis_one_projection_combined_index():
    pdf = pd.DataFrame({"a": [1, 2, 3], "b": [4, 5, 6]}, index=[2, 3, 4])
    df = from_pandas(pdf, npartitions=1)

    def func(df, m, left, right):
        combined = (left(df).a + right(df).a).rename("c")
        return m([left(df)[["b"]], combined], axis=1)["b"]

    def low(df):
        return df[df.a < 2]

    def high(df):
        return df[df.a > 2]

    assert_eq(func(df, concat, low, high), func(pdf, pd.concat, low, high))
    assert_eq(func(df, concat, high, low), func(pdf, pd.concat, high, low))
