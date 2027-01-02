from __future__ import annotations

import functools
from functools import partial
from operator import getitem
from typing import ClassVar

import numpy as np

from dask import core
from dask._collections import new_collection
from dask.array._array_expr._collection import Array, asarray, blockwise, elemwise
from dask.array._array_expr._expr import ArrayExpr
from dask.array.core import apply_infer_dtype
from dask.base import is_dask_collection
from dask.tokenize import _tokenize_deterministic, normalize_token
from dask.utils import derived_from, funcname


def wrap_elemwise(numpy_ufunc, source=np):
    """Wrap up numpy function into dask.array"""

    def wrapped(*args, **kwargs):
        dsk = [arg for arg in args if hasattr(arg, "_elemwise")]
        if len(dsk) > 0:
            return dsk[0]._elemwise(numpy_ufunc, *args, **kwargs)
        else:
            return numpy_ufunc(*args, **kwargs)

    wrapped.__name__ = numpy_ufunc.__name__
    return derived_from(source)(wrapped)


class da_frompyfunc:
    """A serializable `frompyfunc` object"""

    def __init__(self, func, nin, nout):
        self._ufunc = np.frompyfunc(func, nin, nout)
        self._func = func
        self.nin = nin
        self.nout = nout
        self._name = funcname(func)
        self.__name__ = f"frompyfunc-{self._name}"

    def __repr__(self):
        return f"da.frompyfunc<{self._name}, {self.nin}, {self.nout}>"

    def __dask_tokenize__(self):
        return (normalize_token(self._func), self.nin, self.nout)

    def __reduce__(self):
        return (da_frompyfunc, (self._func, self.nin, self.nout))

    def __call__(self, *args, **kwargs):
        return self._ufunc(*args, **kwargs)

    def __getattr__(self, a):
        if not a.startswith("_"):
            return getattr(self._ufunc, a)
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {a!r}")

    def __dir__(self):
        o = set(dir(type(self)))
        o.update(self.__dict__)
        o.update(dir(self._ufunc))
        return list(o)


@derived_from(np)
def frompyfunc(func, nin, nout):
    if nout > 1:
        raise NotImplementedError("frompyfunc with more than one output")
    return ufunc(da_frompyfunc(func, nin, nout))


class ufunc:
    _forward_attrs: ClassVar[set[str]] = {
        "nin",
        "nargs",
        "nout",
        "ntypes",
        "identity",
        "signature",
        "types",
    }

    def __init__(self, ufunc):
        if not isinstance(ufunc, (np.ufunc, da_frompyfunc)):
            raise TypeError(
                "must be an instance of `ufunc` or "
                f"`da_frompyfunc`, got `{type(ufunc).__name__}"
            )
        self._ufunc = ufunc
        self.__name__ = ufunc.__name__
        if isinstance(ufunc, np.ufunc):
            derived_from(np)(self)

    def __dask_tokenize__(self):
        return self.__name__, normalize_token(self._ufunc)

    def __getattr__(self, key):
        if key in self._forward_attrs:
            return getattr(self._ufunc, key)
        raise AttributeError(f"{type(self).__name__!r} object has no attribute {key!r}")

    def __dir__(self):
        return list(self._forward_attrs.union(dir(type(self)), self.__dict__))

    def __repr__(self):
        return repr(self._ufunc)

    def __call__(self, *args, **kwargs):
        dsks = [arg for arg in args if hasattr(arg, "_elemwise")]
        if len(dsks) > 0:
            for dsk in dsks:
                result = dsk._elemwise(self._ufunc, *args, **kwargs)
                if type(result) != type(NotImplemented):
                    return result
            raise TypeError(
                f"Parameters of such types are not supported by {self.__name__}"
            )
        else:
            return self._ufunc(*args, **kwargs)

    @derived_from(np.ufunc)
    def outer(self, A, B, **kwargs):
        if self.nin != 2:
            raise ValueError("outer product only supported for binary functions")
        if "out" in kwargs:
            raise ValueError("`out` kwarg not supported")

        A_is_dask = is_dask_collection(A)
        B_is_dask = is_dask_collection(B)
        if not A_is_dask and not B_is_dask:
            return self._ufunc.outer(A, B, **kwargs)
        elif (
            A_is_dask
            and not isinstance(A, Array)
            or B_is_dask
            and not isinstance(B, Array)
        ):
            raise NotImplementedError(
                "Dask objects besides `dask.array.Array` "
                "are not supported at this time."
            )

        A = asarray(A)
        B = asarray(B)
        ndim = A.ndim + B.ndim
        out_inds = tuple(range(ndim))
        A_inds = out_inds[: A.ndim]
        B_inds = out_inds[A.ndim :]

        dtype = apply_infer_dtype(
            self._ufunc.outer, [A, B], kwargs, "ufunc.outer", suggest_dtype=False
        )

        if "dtype" in kwargs:
            func = partial(self._ufunc.outer, dtype=kwargs.pop("dtype"))
        else:
            func = self._ufunc.outer

        return blockwise(
            func,
            out_inds,
            A,
            A_inds,
            B,
            B_inds,
            dtype=dtype,
            name=self.__name__ + ".outer-" + _tokenize_deterministic(self._ufunc),
            **kwargs,
        )


# ufuncs, copied from this page:
# https://docs.scipy.org/doc/numpy/reference/ufuncs.html

# math operations
add = ufunc(np.add)
subtract = ufunc(np.subtract)
multiply = ufunc(np.multiply)
divide = ufunc(np.divide)
logaddexp = ufunc(np.logaddexp)
logaddexp2 = ufunc(np.logaddexp2)
true_divide = ufunc(np.true_divide)
floor_divide = ufunc(np.floor_divide)
negative = ufunc(np.negative)
positive = ufunc(np.positive)
power = ufunc(np.power)
float_power = ufunc(np.float_power)
remainder = ufunc(np.remainder)
mod = ufunc(np.mod)
# fmod: see below
conj = conjugate = ufunc(np.conjugate)
exp = ufunc(np.exp)
exp2 = ufunc(np.exp2)
log = ufunc(np.log)
log2 = ufunc(np.log2)
log10 = ufunc(np.log10)
log1p = ufunc(np.log1p)
expm1 = ufunc(np.expm1)
sqrt = ufunc(np.sqrt)
square = ufunc(np.square)
cbrt = ufunc(np.cbrt)
reciprocal = ufunc(np.reciprocal)

# trigonometric functions
sin = ufunc(np.sin)
cos = ufunc(np.cos)
tan = ufunc(np.tan)
arcsin = ufunc(np.arcsin)
arccos = ufunc(np.arccos)
arctan = ufunc(np.arctan)
arctan2 = ufunc(np.arctan2)
hypot = ufunc(np.hypot)
sinh = ufunc(np.sinh)
cosh = ufunc(np.cosh)
tanh = ufunc(np.tanh)
arcsinh = ufunc(np.arcsinh)
arccosh = ufunc(np.arccosh)
arctanh = ufunc(np.arctanh)
deg2rad = ufunc(np.deg2rad)
rad2deg = ufunc(np.rad2deg)

# comparison functions
greater = ufunc(np.greater)
greater_equal = ufunc(np.greater_equal)
less = ufunc(np.less)
less_equal = ufunc(np.less_equal)
not_equal = ufunc(np.not_equal)
equal = ufunc(np.equal)
isneginf = partial(equal, -np.inf)
isposinf = partial(equal, np.inf)
logical_and = ufunc(np.logical_and)
logical_or = ufunc(np.logical_or)
logical_xor = ufunc(np.logical_xor)
logical_not = ufunc(np.logical_not)
maximum = ufunc(np.maximum)
minimum = ufunc(np.minimum)
fmax = ufunc(np.fmax)
fmin = ufunc(np.fmin)

# bitwise functions
bitwise_and = ufunc(np.bitwise_and)
bitwise_or = ufunc(np.bitwise_or)
bitwise_xor = ufunc(np.bitwise_xor)
bitwise_not = ufunc(np.bitwise_not)
invert = bitwise_not
left_shift = ufunc(np.left_shift)
right_shift = ufunc(np.right_shift)

# floating functions
isfinite = ufunc(np.isfinite)
isinf = ufunc(np.isinf)
isnan = ufunc(np.isnan)
signbit = ufunc(np.signbit)
copysign = ufunc(np.copysign)
nextafter = ufunc(np.nextafter)
spacing = ufunc(np.spacing)
# modf: see below
ldexp = ufunc(np.ldexp)
# frexp: see below
fmod = ufunc(np.fmod)
floor = ufunc(np.floor)
ceil = ufunc(np.ceil)
trunc = ufunc(np.trunc)

# more math routines, from this page:
# https://docs.scipy.org/doc/numpy/reference/routines.math.html
degrees = ufunc(np.degrees)
radians = ufunc(np.radians)
rint = ufunc(np.rint)
fabs = ufunc(np.fabs)
sign = ufunc(np.sign)
absolute = ufunc(np.absolute)
abs = absolute


def _clip_bound(bound, dtype):
    if bound is None:
        return None

    if type(bound) is int and np.issubdtype(dtype, np.integer):
        # Preserve weak scalar promotion. In particular, a uint64 array
        # combined with an int64 bound would otherwise be promoted to float64,
        # losing precision before casting back to the array's dtype.
        info = np.iinfo(dtype)
        if info.min <= bound <= info.max:
            return np.asarray(bound, dtype=dtype)[()]
        return np.asarray(bound)

    if np.isscalar(bound) or (isinstance(bound, np.ndarray) and bound.ndim == 0):
        try:
            return np.asarray(bound, dtype=dtype)[()]
        except OverflowError:
            return bound

    bound = asarray(bound)
    return bound.astype(dtype) if bound.dtype != dtype else bound


@derived_from(np)
def clip(
    a,
    min=None,
    max=None,
    out=None,
    *,
    a_min=None,
    a_max=None,
    amin=None,
    amax=None,
    dtype=None,
    **kwargs,
):
    """Clamp each element of an array to the interval ``[min, max]``.

    Parameters
    ----------
    a : dask.array.Array
        Input array.
    min : int, float, array-like, optional
        Lower bound. If ``None``, no lower bound is applied.
    max : int, float, array-like, optional
        Upper bound. If ``None``, no upper bound is applied.
    out : dask.array.Array, optional
        Output array in which to place the result.
    dtype : dtype, optional
        Output dtype. Defaults to the dtype of ``x``.
    """
    x = a
    if a_min is not None:
        if min is not None:
            raise TypeError("clip() got multiple values for argument 'min'")
        min = a_min
    if amin is not None:
        if min is not None:
            raise TypeError("clip() got multiple values for argument 'min'")
        min = amin
    if a_max is not None:
        if max is not None:
            raise TypeError("clip() got multiple values for argument 'max'")
        max = a_max
    if amax is not None:
        if max is not None:
            raise TypeError("clip() got multiple values for argument 'max'")
        max = amax
    if "x" in kwargs:
        if x is not None:
            raise TypeError("clip() got multiple values for argument 'a'")
        x = kwargs.pop("x")

    where = kwargs.pop("where", True)
    if kwargs:
        key = next(iter(kwargs))
        raise TypeError(f"clip() got an unexpected keyword argument {key!r}")

    if not any(is_dask_collection(arg) for arg in (x, min, max)):
        np_kwargs = {}
        if out is not None:
            np_kwargs["out"] = out
        if dtype is not None:
            np_kwargs["dtype"] = dtype
        if where is not True:
            np_kwargs["where"] = where
        return np.clip(x, min, max, **np_kwargs)

    if not isinstance(x, Array):
        if hasattr(x, "_elemwise"):
            extra = {}
            if out is not None:
                extra["out"] = out
            if dtype is not None:
                extra["dtype"] = dtype
            if where is not True:
                extra["where"] = where
            return x._elemwise(np.clip, x, min, max, **extra)
        x = asarray(x)

    x_dtype = x.dtype
    min = _clip_bound(min, x_dtype)
    max = _clip_bound(max, x_dtype)
    result_dtype = x_dtype if dtype is None else np.dtype(dtype)
    return elemwise(
        np.clip,
        x,
        min,
        max,
        out=out,
        where=where,
        dtype=result_dtype,
    )


# non-ufunc elementwise functions
isreal = wrap_elemwise(np.isreal)
iscomplex = wrap_elemwise(np.iscomplex)
real = wrap_elemwise(np.real)
imag = wrap_elemwise(np.imag)
fix = wrap_elemwise(np.fix)
i0 = wrap_elemwise(np.i0)
sinc = wrap_elemwise(np.sinc)
nan_to_num = wrap_elemwise(np.nan_to_num)


@derived_from(np)
def angle(x, deg=0):
    deg = bool(deg)
    if hasattr(x, "_elemwise"):
        return x._elemwise(np.angle, x, deg)
    return np.angle(x, deg=deg)


class DoubleOutputs(ArrayExpr):
    _parameters: ClassVar[list[str]] = ["array", "index", "meta", "name", "func"]

    @functools.cached_property
    def _meta(self):
        meta = self.operand("meta")
        a = np.empty_like(meta, shape=(1,) * meta.ndim, dtype=meta.dtype)
        result = self.operand("func")(a)
        return result[self.operand("index")]

    @functools.cached_property
    def chunks(self):
        return self.array.chunks

    @functools.cached_property
    def _name(self):
        return self.operand("name") + _tokenize_deterministic(*self.operands)

    def _layer(self) -> dict:
        return {
            (self._name,) + key[1:]: (getitem, key, self.operand("index"))
            for key in core.flatten(self.array.__dask_keys__())
        }


@derived_from(np)
def frexp(x):
    # Not actually object dtype, just need to specify something
    tmp = elemwise(np.frexp, x, dtype=object)
    left = DoubleOutputs(tmp, 0, getattr(x, "_meta", x), "mantissa-", np.frexp)
    right = DoubleOutputs(tmp, 1, getattr(x, "_meta", x), "exponent-", np.frexp)
    return new_collection(left), new_collection(right)


@derived_from(np)
def modf(x):
    # Not actually object dtype, just need to specify something
    tmp = elemwise(np.modf, x, dtype=object)
    left = DoubleOutputs(tmp, 0, getattr(x, "_meta", x), "modf1-", np.modf)
    right = DoubleOutputs(tmp, 1, getattr(x, "_meta", x), "modf2-", np.modf)
    return new_collection(left), new_collection(right)


@derived_from(np)
def divmod(x, y):
    res1 = x // y
    res2 = x % y
    return res1, res2
