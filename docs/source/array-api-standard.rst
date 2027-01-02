Compliance with the Array API standard
======================================

.. currentmodule:: dask.array

Dask Array provides partial support for the `Array API standard
<https://data-apis.org/array-api/latest/>`_. Support is currently incomplete: Dask Array
implements only a subset of the standard, and some operations follow NumPy semantics
where they differ from the standard.

For a more complete implementation of the standard, wrapping Dask arrays with
`array-api-compat <https://github.com/data-apis/array-api-compat>`_ may be an option;
refer to its documentation for details.

Device support
--------------

Dask arrays expose the Array API device interface by delegating to the underlying array
library. :attr:`Array.device` returns the ``device`` attribute of the array's meta
object. This can be bogus i.e. when the Dask client and workers are on different
processes or hosts. :meth:`Array.to_device` maps the underlying library's ``to_device``
method over the array's blocks, which again may be problematic if the device argument
passed to the wrapped library is not host-agnostic or not serializable.
