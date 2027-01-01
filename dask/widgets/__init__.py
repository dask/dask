from __future__ import annotations

try:
    from dask.widgets.widgets import (
        FILTERS,
        TEMPLATE_PATHS,
        get_environment,
        get_template,
    )

except ImportError as e:
    msg = (
        "Dask diagnostics requirements are not installed.\n\n"
        "Please either conda or pip install as follows:\n\n"
        "  conda install dask                     # either conda install\n"
        '  python -m pip install "dask[diagnostics]" --upgrade  # or python -m pip install'
    )
    # Keep only the message, not the exception itself: its traceback (and any
    # context captured during import) would otherwise be retained for the
    # lifetime of the process.
    reason = str(e)
    FILTERS = {}
    TEMPLATE_PATHS = []

    def get_environment():
        raise ImportError(msg) from ImportError(reason)

    def get_template(name: str):
        raise ImportError(msg) from ImportError(reason)
