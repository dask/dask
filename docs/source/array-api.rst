API
---

.. currentmodule:: dask.array

Device support
~~~~~~~~~~~~~~

Dask arrays expose the Array API device interface by delegating to the
underlying array library. :attr:`Array.device` returns the ``device``
attribute of the array's meta object, :meth:`Array.to_device` maps the
underlying library's ``to_device`` method over the array's blocks, and
creation and casting functions accept a ``device=`` keyword argument that is
forwarded to the underlying library.

.. warning::

   Device objects are library-specific and are not validated or normalized by
   Dask. They may be unreliable or meaningless across processes or hosts (for
   example, a device object may identify a local GPU), and they may be
   outright unserializable. A device passed to a Dask operation is embedded in
   the task graph and may fail or target a different device when the graph is
   executed on another process or host.

Top level functions
~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   abs
   absolute
   acos
   acosh
   add
   all
   allclose
   angle
   any
   append
   apply_along_axis
   apply_over_axes
   arange
   arccos
   arccosh
   arcsin
   arcsinh
   arctan
   arctan2
   arctanh
   argmax
   argmin
   argtopk
   argwhere
   around
   array
   asanyarray
   asarray
   asin
   asinh
   astype
   atan
   atan2
   atanh
   atleast_1d
   atleast_2d
   atleast_3d
   average
   bincount
   bitwise_and
   bitwise_invert
   bitwise_left_shift
   bitwise_not
   bitwise_or
   bitwise_right_shift
   bitwise_xor
   block
   blockwise
   broadcast_arrays
   broadcast_shapes
   broadcast_to
   can_cast
   cbrt
   coarsen
   ceil
   choose
   clip
   compress
   concat
   concatenate
   conj
   copysign
   corrcoef
   cos
   cosh
   count_nonzero
   cov
   cumprod
   cumsum
   cumulative_prod
   cumulative_sum
   deg2rad
   degrees
   delete
   diag
   diagonal
   diff
   divide
   divmod
   digitize
   dot
   dstack
   ediff1d
   einsum
   empty
   empty_like
   equal
   exp
   exp2
   expand_dims
   expm1
   extract
   eye
   fabs
   finfo
   fix
   flatnonzero
   flip
   flipud
   fliplr
   float_power
   floor
   floor_divide
   fmax
   fmin
   fmod
   frexp
   fromfunction
   frompyfunc
   full
   full_like
   gradient
   greater
   greater_equal
   histogram
   histogram2d
   histogramdd
   hstack
   hypot
   i0
   iinfo
   imag
   indices
   insert
   invert
   isclose
   iscomplex
   isdtype
   isfinite
   isin
   isinf
   isneginf
   isnan
   isnull
   isposinf
   isreal
   ldexp
   left_shift
   less
   less_equal
   linspace
   log
   log10
   log1p
   log2
   logaddexp
   logaddexp2
   logical_and
   logical_not
   logical_or
   logical_xor
   map_overlap
   map_blocks
   matmul
   matrix_transpose
   max
   maximum
   mean
   median
   meshgrid
   min
   minimum
   mod
   modf
   moment
   moveaxis
   multiply
   nanargmax
   nanargmin
   nancumprod
   nancumsum
   nanmax
   nanmean
   nanmedian
   nanmin
   nanprod
   nanquantile
   nanpercentile
   nanstd
   nansum
   nanvar
   nan_to_num
   negative
   nextafter
   nonzero
   not_equal
   notnull
   ones
   ones_like
   outer
   pad
   percentile
   permute_dims
   push
   ~core.PerformanceWarning
   piecewise
   positive
   pow
   power
   prod
   ptp
   quantile
   rad2deg
   radians
   ravel
   ravel_multi_index
   real
   reciprocal
   rechunk
   reduction
   register_chunk_type
   remainder
   repeat
   reshape
   reshape_blockwise
   result_type
   right_shift
   rint
   roll
   rollaxis
   rot90
   round
   searchsorted
   select
   shape
   shuffle
   sign
   signbit
   sin
   sinc
   sinh
   spacing
   sqrt
   square
   squeeze
   stack
   std
   subtract
   sum
   swapaxes
   take
   tan
   tanh
   tensordot
   tile
   topk
   trace
   transpose
   tri
   tril
   tril_indices
   tril_indices_from
   triu
   triu_indices
   triu_indices_from
   true_divide
   trunc
   union1d
   unique
   unique_all
   unique_counts
   unique_inverse
   unique_values
   unravel_index
   unstack
   var
   vdot
   vstack
   where
   zeros
   zeros_like

Array
~~~~~

.. autosummary::
   :toctree: generated/

   Array
   Array.__array_namespace__
   Array.all
   Array.any
   Array.argmax
   Array.argmin
   Array.argtopk
   Array.astype
   Array.blocks
   Array.choose
   Array.chunks
   Array.chunksize
   Array.clip
   Array.compute
   Array.compute_chunk_sizes
   Array.conj
   Array.copy
   Array.cumprod
   Array.cumsum
   Array.dask
   Array.device
   Array.dot
   Array.dtype
   Array.flatten
   Array.imag
   Array.itemsize
   Array.mT
   Array.map_blocks
   Array.map_overlap
   Array.max
   Array.mean
   Array.min
   Array.moment
   Array.name
   Array.nbytes
   Array.ndim
   Array.nonzero
   Array.npartitions
   Array.numblocks
   Array.partitions
   Array.persist
   Array.prod
   Array.ravel
   Array.real
   Array.rechunk
   Array.repeat
   Array.reshape
   Array.round
   Array.shape
   Array.shuffle
   Array.size
   Array.squeeze
   Array.std
   Array.store
   Array.sum
   Array.swapaxes
   Array.T
   Array.to_backend
   Array.to_dask_dataframe
   Array.to_delayed
   Array.to_device
   Array.to_hdf5
   Array.to_svg
   Array.to_tiledb
   Array.to_zarr
   Array.topk
   Array.trace
   Array.transpose
   Array.var
   Array.view
   Array.vindex
   Array.visualize


Fast Fourier Transforms
~~~~~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   fft.fft_wrap
   fft.fft
   fft.fft2
   fft.fftn
   fft.ifft
   fft.ifft2
   fft.ifftn
   fft.rfft
   fft.rfft2
   fft.rfftn
   fft.irfft
   fft.irfft2
   fft.irfftn
   fft.hfft
   fft.ihfft
   fft.fftfreq
   fft.rfftfreq
   fft.fftshift
   fft.ifftshift

Linear Algebra
~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   linalg.cholesky
   linalg.diagonal
   linalg.inv
   linalg.lstsq
   linalg.lu
   linalg.matmul
   linalg.matrix_transpose
   linalg.norm
   linalg.outer
   linalg.qr
   linalg.solve
   linalg.solve_triangular
   linalg.svd
   linalg.svd_compressed
   linalg.sfqr
   linalg.tensordot
   linalg.trace
   linalg.tsqr

Masked Arrays
~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   ma.average
   ma.empty_like
   ma.filled
   ma.fix_invalid
   ma.getdata
   ma.getmaskarray
   ma.masked_array
   ma.masked_equal
   ma.masked_greater
   ma.masked_greater_equal
   ma.masked_inside
   ma.masked_invalid
   ma.masked_less
   ma.masked_less_equal
   ma.masked_not_equal
   ma.masked_outside
   ma.masked_values
   ma.masked_where
   ma.nonzero
   ma.ones_like
   ma.set_fill_value
   ma.where
   ma.zeros_like

Random
~~~~~~

.. autosummary::
   :toctree: generated/

   random.beta
   random.binomial
   random.chisquare
   random.choice
   random.default_rng
   random.exponential
   random.f
   random.gamma
   random.geometric
   random.gumbel
   random.hypergeometric
   random.laplace
   random.logistic
   random.lognormal
   random.logseries
   random.multinomial
   random.negative_binomial
   random.noncentral_chisquare
   random.noncentral_f
   random.normal
   random.pareto
   random.permutation
   random.poisson
   random.power
   random.randint
   random.random
   random.random_integers
   random.random_sample
   random.rayleigh
   random.standard_cauchy
   random.standard_exponential
   random.standard_gamma
   random.standard_normal
   random.standard_t
   random.triangular
   random.uniform
   random.vonmises
   random.wald
   random.weibull
   random.zipf

Stats
~~~~~

.. autosummary::
   :toctree: generated/

   stats.ttest_ind
   stats.ttest_1samp
   stats.ttest_rel
   stats.chisquare
   stats.power_divergence
   stats.skew
   stats.skewtest
   stats.kurtosis
   stats.kurtosistest
   stats.normaltest
   stats.f_oneway
   stats.moment

Image Support
~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   image.imread

Slightly Overlapping Computations
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   overlap.overlap
   overlap.map_overlap
   lib.stride_tricks.sliding_window_view
   overlap.trim_internal
   overlap.trim_overlap

Create and Store Arrays
~~~~~~~~~~~~~~~~~~~~~~~

.. autosummary::
   :toctree: generated/

   from_array
   from_delayed
   from_npy_stack
   from_zarr
   from_tiledb
   store
   to_hdf5
   to_zarr
   to_npy_stack
   to_tiledb

Generalized Ufuncs
~~~~~~~~~~~~~~~~~~

.. currentmodule:: dask.array.gufunc

.. autosummary::
   :toctree: generated/

   apply_gufunc
   as_gufunc
   gufunc

Downstream Libraries API
~~~~~~~~~~~~~~~~~~~~~~~~

.. currentmodule:: dask.array.api

.. autosummary::
   :toctree: generated/

   normalize_chunks_cached
   normalize_chunks

Internal functions
~~~~~~~~~~~~~~~~~~

.. currentmodule:: dask.array.core

.. autosummary::
   :toctree: generated/

   blockwise
   normalize_chunks
   unify_chunks

Dask Metadata
~~~~~~~~~~~~~

.. currentmodule:: dask.array.utils

.. autosummary::
   :toctree: generated/

   meta_from_array

Array API inspection
~~~~~~~~~~~~~~~~~~~~

.. currentmodule:: dask.array

.. py:data:: __array_api_version__

   Version of the `Array API <https://data-apis.org/array-api/>`_ standard
   implemented by ``dask.array``.

.. autosummary::
   :toctree: generated/

   __array_namespace_info__
   __array_namespace_info__.capabilities
   __array_namespace_info__.default_device
   __array_namespace_info__.default_dtypes
   __array_namespace_info__.devices
   __array_namespace_info__.dtypes
