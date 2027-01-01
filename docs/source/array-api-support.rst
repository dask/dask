Array API support
=================

.. currentmodule:: dask.array

Dask Array provides partial support for the `Array API standard
<https://data-apis.org/array-api/latest/>`_. Support is currently incomplete:
Dask Array implements only a subset of the standard, and some operations follow
NumPy semantics where they differ from the standard.

For a more complete implementation of the standard, wrapping Dask arrays with
`array-api-compat <https://github.com/data-apis/array-api-compat>`_ may be an
option; refer to its documentation for details.

Device support
--------------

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
