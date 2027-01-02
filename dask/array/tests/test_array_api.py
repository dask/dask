from __future__ import annotations

import inspect

import numpy as np
import pytest

import dask
import dask.array as da
from dask.array.numpy_compat import NUMPY_GE_200, NUMPY_GE_210
from dask.array.utils import assert_eq
from dask.base import tokenize


def test_array_api_version():
    assert da.__array_api_version__ == "2025.12"


@pytest.mark.parametrize("shape,chunks", [((2, 3), (1, 2)), ((2, 3, 4), (1, 2, 2))])
def test_array_mT(shape, chunks):
    np_x = np.arange(np.prod(shape)).reshape(shape)
    x = da.from_array(np_x, chunks=chunks)

    result = x.mT
    expected = np.swapaxes(np_x, -1, -2)

    assert result.shape == expected.shape
    assert result.chunks == (*x.chunks[:-2], x.chunks[-1], x.chunks[-2])
    assert result.dtype == x.dtype
    assert_eq(result, expected)
    assert_eq(result.mT, x)


def test_array_mT_2d_equivalent_to_T():
    np_x = np.arange(12).reshape((3, 4))
    x = da.from_array(np_x, chunks=(2, 2))

    assert_eq(x.mT, x.T)
    assert_eq(x.mT, np_x.T)


def test_array_mT_keys_and_tokenization():
    np_x = np.arange(24).reshape((2, 3, 4))
    x = da.from_array(np_x, chunks=(1, 2, 2))
    result = x.mT

    assert result.numblocks == (2, 2, 2)
    assert result.__dask_keys__() == [
        [[(result.name, i, j, k) for k in range(2)] for j in range(2)] for i in range(2)
    ]
    assert result.name == x.mT.name
    assert tokenize(result) == tokenize(x.mT)
    assert result.compute(scheduler="sync").shape == (2, 4, 3)


@pytest.mark.parametrize("shape", [(), (4,)])
def test_array_mT_invalid_ndim(shape):
    x = da.ones(shape, chunks=2)
    with pytest.raises(ValueError, match="at least 2-dimensional"):
        _ = x.mT


def test_array_mT_preserves_meta():
    np_x = np.ma.masked_array(
        np.arange(12).reshape((3, 4)),
        mask=np.arange(12).reshape((3, 4)) % 3 == 0,
    )
    x = da.from_array(np_x, chunks=(2, 2))

    result = x.mT

    assert isinstance(result._meta, np.ma.MaskedArray)
    assert isinstance(result.compute(scheduler="sync"), np.ma.MaskedArray)
    assert_eq(result, np.swapaxes(np_x, -1, -2))


def test_array_mT_preserves_sparse_backend():
    sparse = pytest.importorskip("sparse")
    np_x = np.arange(12, dtype=float).reshape((3, 4))
    x = da.from_array(sparse.COO.from_numpy(np_x), chunks=(2, 2))

    result = x.mT

    assert isinstance(result._meta, sparse.COO)
    assert isinstance(result.compute(scheduler="sync"), sparse.COO)
    assert_eq(result, np_x.T)


def test_clip_array_api():
    np_x = np.array([-3, -1, 0, 2, 5], dtype=np.float32)
    x = da.from_array(np_x, chunks=2)

    assert_eq(da.clip(x), np_x)
    assert_eq(da.clip(x, min=0), np.clip(np_x, 0, None))
    assert_eq(da.clip(x, max=2), np.clip(np_x, None, 2))
    assert_eq(da.clip(x, min=0, max=2), np.clip(np_x, 0, 2))
    assert_eq(da.clip(x, 0.5, 2.5), np.clip(np_x, 0.5, 2.5))

    result = da.clip(x, 0.1, 2)
    assert result.dtype == np.dtype(np.float32)
    assert result.shape == x.shape
    assert_eq(result, np.clip(np_x, np.float32(0.1), np.float32(2)))


def test_clip_broadcast():
    np_x = np.arange(-6, 6, dtype=np.int64).reshape(3, 4)
    np_min = np.array([[-2], [-4], [1]], dtype=np.int64)
    np_max = np.array([-1, 0, 1, 2], dtype=np.int64)
    x = da.from_array(np_x, chunks=(2, 2))
    lower = da.from_array(np_min, chunks=(2, 1))
    upper = da.from_array(np_max, chunks=2)

    result = da.clip(x, lower, upper)

    assert result.dtype == np_x.dtype
    assert result.shape == (3, 4)
    assert_eq(result, np.clip(np_x, np_min, np_max))


def test_clip_float_bounds_integer_array():
    np_x = np.array([-3, -1, 0, 2, 5], dtype=np.int64)
    x = da.from_array(np_x, chunks=2)

    result = da.clip(x, 1.5, 2.5)

    assert result.dtype == np_x.dtype
    assert_eq(result, np.array([1, 1, 1, 2, 2], dtype=np.int64))


@pytest.mark.parametrize("dtype", [np.float32, np.float64])
def test_clip_float_array_bounds(dtype):
    np_x = np.array([-3, -1, 0, 2, 5], dtype=dtype)
    np_min = np.array([0.5, 1.5, 0.5, 1.5, 0.5], dtype=dtype)
    np_max = np.array([2.5, 4.5, 2.5, 4.5, 2.5], dtype=dtype)
    x = da.from_array(np_x, chunks=1)
    lower = da.from_array(np_min, chunks=1)
    upper = da.from_array(np_max, chunks=1)

    result = da.clip(x, lower, upper)

    assert result.dtype == np.dtype(dtype)
    assert_eq(result, np.array([0.5, 1.5, 0.5, 2, 2.5], dtype=dtype))


def test_clip_scalar_array_broadcast():
    np_x = np.arange(-6, 6, dtype=np.int64).reshape(3, 4)
    np_min = np.array([[-2], [-4], [1]], dtype=np.int64)
    np_max = np.array([-1, 0, 1, 2], dtype=np.int64)
    x = da.from_array(np_x, chunks=(2, 2))
    lower = da.from_array(np_min, chunks=(2, 1))
    upper = da.from_array(np_max, chunks=2)

    assert_eq(da.clip(x, lower, None), np.clip(np_x, np_min, None))
    assert_eq(da.clip(x, None, upper), np.clip(np_x, None, np_max))


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        (1, None),
        (None, 2**63 - 1),
        (1, 2**63 - 1),
        (None, 2**64 - 1),
    ],
)
def test_clip_uint64_with_integer_bounds(lower, upper):
    values = np.array([0, 2**63 - 2, 2**63 + 2, 2**64 - 1], dtype=np.uint64)
    x = da.from_array(values, chunks=2)

    result = da.clip(x, lower, upper)

    assert result.dtype == x.dtype
    assert_eq(result, np.clip(values, lower, upper))


@pytest.mark.parametrize("dtype", [np.uint8, np.int8])
@pytest.mark.parametrize(("lower", "upper"), [(-1, None), (None, 257), (-1, 257)])
def test_clip_out_of_bounds_integer_bounds(dtype, lower, upper):
    values = np.array([0, 1, 2], dtype=dtype)
    x = da.from_array(values, chunks=2)

    result = da.clip(x, lower, upper)

    assert result.dtype == x.dtype
    assert_eq(result, np.clip(values, lower, upper))


def test_clip_no_compute():
    x = da.from_array(np.arange(6, dtype=np.float32), chunks=2)
    lower = da.from_array(np.array(1, dtype=np.float32), chunks=())

    def fail(*args, **kwargs):
        raise AssertionError("compute() was called during graph construction")

    with dask.config.set(scheduler=fail):
        da.clip(x, 1, 4)
        da.clip(x, min=1, max=lower)
        da.clip(x)


def test_clip_numpy_compat_kwargs():
    np_x = np.array([-3, -1, 0, 2, 5], dtype=np.int64)
    x = da.from_array(np_x, chunks=2)

    assert_eq(da.clip(x, a_min=0, a_max=2), np.clip(np_x, 0, 2))
    assert_eq(da.clip(a=x, a_min=0, a_max=2), np.clip(np_x, 0, 2))
    result = da.clip(x, 0, 2, dtype=np.float32)
    assert result.dtype == np.dtype(np.float32)
    assert_eq(result, np.clip(np_x, 0, 2).astype(np.float32))

    with pytest.raises(TypeError, match="multiple values for argument 'min'"):
        da.clip(x, 0, a_min=1)
    with pytest.raises(TypeError, match="multiple values for argument 'max'"):
        da.clip(x, 0, 1, a_max=2)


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


def test_array_device():
    x = da.from_array(np.arange(4), chunks=2)

    if NUMPY_GE_200:
        assert x.device == x._meta.device

        class Meta:
            device = "custom-device"

        x._meta = Meta()
        assert x.device == "custom-device"
    else:
        with pytest.raises(AttributeError, match="device"):
            x.device


def test_array_device_missing_attribute():
    x = da.from_array(np.arange(4), chunks=2)
    x._meta = object()

    with pytest.raises(AttributeError, match="device"):
        x.device


def test_array_to_device():
    device_calls = []

    class DeviceArray(np.ndarray):
        def __new__(cls, arr, device="cpu"):
            obj = np.asarray(arr).view(cls)
            obj._device = device
            return obj

        def __array_finalize__(self, obj):
            if obj is None:
                return
            self._device = getattr(obj, "_device", "cpu")

        @property
        def device(self):
            return self._device

        def to_device(self, device, /, *, stream=None):
            device_calls.append((device, stream))
            out = np.asarray(self).view(type(self))
            out._device = device
            return out

    np_x = np.arange(4)
    x = da.from_array(np_x.view(DeviceArray), chunks=2)

    y = x.to_device("gpu", stream=42)

    assert isinstance(y, da.Array)
    assert y.chunks == x.chunks
    assert y.dtype == x.dtype
    assert y.device == "gpu"
    assert ("gpu", 42) in device_calls
    np.testing.assert_array_equal(y.compute(scheduler="sync"), np_x)


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_empty():
    result = da.empty((4,), chunks=2, device="cpu")
    assert result.shape == (4,)
    assert result.dtype == np.dtype("float64")
    assert result.device == "cpu"
    assert result.compute(scheduler="sync").shape == (4,)


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_empty_like():
    x = da.from_array(np.arange(4), chunks=2)
    result = da.empty_like(x, device="cpu")
    assert result.shape == x.shape
    assert result.dtype == x.dtype
    assert result.device == "cpu"
    assert result.compute(scheduler="sync").shape == x.shape


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_ones():
    result = da.ones((4,), chunks=2, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.ones((4,)))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_ones_like():
    np_x = np.arange(4)
    x = da.from_array(np_x, chunks=2)
    result = da.ones_like(x, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.ones_like(np_x))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_zeros():
    result = da.zeros((4,), chunks=2, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.zeros((4,)))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_zeros_like():
    np_x = np.arange(4)
    x = da.from_array(np_x, chunks=2)
    result = da.zeros_like(x, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.zeros_like(np_x))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_full():
    result = da.full((4,), 5, chunks=2, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.full((4,), 5))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_full_like():
    np_x = np.arange(4)
    x = da.from_array(np_x, chunks=2)
    result = da.full_like(x, 5, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.full_like(np_x, 5))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_arange():
    result = da.arange(4, chunks=2, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.arange(4))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_linspace():
    result = da.linspace(0, 1, 4, chunks=2, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.linspace(0, 1, 4))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_eye():
    result = da.eye(4, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.eye(4))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_asarray():
    np_x = np.arange(4)
    result = da.asarray(np_x, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.asarray(np_x))


@pytest.mark.skipif(not NUMPY_GE_210, reason="astype device kwarg requires numpy>=2.1")
def test_device_kwarg_astype():
    np_x = np.arange(4)
    x = da.from_array(np_x, chunks=2)
    result = da.astype(x, np.float64, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np_x.astype(np.float64))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_fftfreq():
    result = da.fft.fftfreq(4, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.fft.fftfreq(4))


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
def test_device_kwarg_rfftfreq():
    result = da.fft.rfftfreq(4, device="cpu")
    assert result.device == "cpu"
    assert_eq(result, np.fft.rfftfreq(4))


@pytest.mark.parametrize(
    "make_result",
    [
        lambda x, device: da.empty((4,), chunks=2, device=device),
        lambda x, device: da.ones((4,), chunks=2, device=device),
        lambda x, device: da.zeros((4,), chunks=2, device=device),
        lambda x, device: da.full((4,), 2, chunks=2, device=device),
        lambda x, device: da.empty_like(x, device=device),
        lambda x, device: da.ones_like(x, device=device),
        lambda x, device: da.zeros_like(x, device=device),
        lambda x, device: da.full_like(x, 2, device=device),
        lambda x, device: da.arange(4, chunks=2, device=device),
        lambda x, device: da.linspace(0, 1, 4, chunks=2, device=device),
        lambda x, device: da.eye(4, device=device),
        lambda x, device: da.asarray([1, 2, 3, 4], device=device),
        lambda x, device: da.astype(x, np.float64, device=device),
        lambda x, device: da.fft.fftfreq(4, device=device),
        lambda x, device: da.fft.rfftfreq(4, device=device),
    ],
)
def test_creation_device_forwarded_to_backend(make_result):
    """A non-None device is passed through to the wrapped array library."""
    x = da.from_array(np.arange(4), chunks=2)
    sentinel = object()

    with pytest.raises((TypeError, ValueError)):
        result = make_result(x, sentinel)
        result.compute(scheduler="sync")


@pytest.mark.skipif(not NUMPY_GE_200, reason="device kwarg requires numpy>=2.0")
@pytest.mark.parametrize(
    "func,expected",
    [
        (lambda x, device: da.empty_like(x, device=device), None),
        (lambda x, device: da.ones_like(x, device=device), np.ones),
        (lambda x, device: da.zeros_like(x, device=device), np.zeros),
        (lambda x, device: da.full_like(x, 2, device=device), lambda s: np.full(s, 2)),
    ],
    ids=["empty_like", "ones_like", "zeros_like", "full_like"],
)
def test_like_device_updates_meta_device(func, expected):
    """meta is moved with meta.to_device(device), keeping its type and device."""
    meta_devices = []

    class DeviceArray(np.ndarray):
        def __new__(cls, arr, device="dev0"):
            obj = np.asarray(arr).view(cls)
            obj._device = device
            return obj

        def __array_finalize__(self, obj):
            if obj is None:
                return
            self._device = getattr(obj, "_device", "dev0")

        @property
        def device(self):
            return self._device

        def to_device(self, device, /, *, stream=None):
            out = np.asarray(self).view(type(self))
            out._device = device
            meta_devices.append((device, self.shape))
            return out

    np_a = np.arange(4).view(DeviceArray)
    x = da.from_array(np_a, chunks=2, asarray=False, meta=np_a[:0])
    assert x.device == "dev0"

    result = func(x, "cpu")

    assert meta_devices == [("cpu", (0,))]
    assert isinstance(result._meta, DeviceArray)
    assert result._meta.device == "cpu"
    assert result.device == "cpu"


def test_astype_device_with_casting_uses_namespace():
    """`casting` must not block namespace dispatch or reach `xp.astype`."""

    class NamespaceArray:
        def __init__(self, arr, device="cpu"):
            self._arr = np.asarray(arr)
            self._device = device

        @property
        def device(self):
            return self._device

        @property
        def dtype(self):
            return self._arr.dtype

        @property
        def shape(self):
            return self._arr.shape

        @property
        def ndim(self):
            return self._arr.ndim

        def __len__(self):
            return len(self._arr)

        def __getitem__(self, idx):
            return type(self)(self._arr[idx], device=self._device)

        def astype(self, dtype, *, copy=True):
            # Strict method without `casting` or `device` support
            return type(self)(self._arr.astype(dtype, copy=copy), device=self._device)

        def __array_namespace__(self, api_version=None):
            class Namespace:
                @staticmethod
                def astype(x, dtype, /, *, copy=True, device=None):
                    target = x._device if device is None else device
                    return type(x)(x._arr.astype(dtype, copy=copy), device=target)

            return Namespace

    arr = NamespaceArray(np.arange(4))
    x = da.from_array(arr, chunks=2, asarray=False, meta=arr[:0])
    result = x.astype(np.float64, casting="safe", device="gpu")

    assert result.device == "gpu"
    assert result.dtype == np.dtype(np.float64)
    blocks = dask.get(result.dask, list(result.__dask_keys__()), scheduler="sync")
    assert all(b.device == "gpu" for b in blocks)
    np.testing.assert_array_equal(
        np.concatenate([b._arr for b in blocks]), np.arange(4, dtype=np.float64)
    )


def test_device_none_matches_default():
    assert da.ones(4, device=None).dask == da.ones(4).dask
    assert da.zeros(4, device=None).dask == da.zeros(4).dask
    assert da.empty(4, device=None).dask == da.empty(4).dask
    assert da.full(4, 1, device=None).dask == da.full(4, 1).dask
