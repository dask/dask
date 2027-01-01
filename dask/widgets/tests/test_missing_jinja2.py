from __future__ import annotations

import subprocess
import sys
import textwrap


def run_python(code: str) -> None:
    subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)],
        check=True,
        capture_output=True,
        text=True,
    )


def test_import_does_not_retain_traceback():
    run_python("""
        import gc
        import sys
        import weakref

        sys.modules["jinja2"] = None

        class Payload:
            pass

        def load():
            payload = Payload()
            import dask  # noqa: F401
            return weakref.ref(payload)

        ref = load()
        gc.collect()
        assert ref() is None
        """)


def test_import_does_not_retain_exception_context():
    run_python("""
        import gc
        import sys
        import weakref

        sys.modules["jinja2"] = None

        class Payload:
            pass

        def load():
            payload = Payload()
            try:
                raise RuntimeError("outer")
            except RuntimeError:
                import dask  # noqa: F401
                return weakref.ref(payload)

        ref = load()
        gc.collect()
        assert ref() is None
        """)


def test_missing_diagnostics_error_chains_reason():
    run_python("""
        import sys

        sys.modules["jinja2"] = None

        import dask.widgets

        for name, args in [("get_environment", ()), ("get_template", ("example.html.j2",))]:
            try:
                getattr(dask.widgets, name)(*args)
            except ImportError as exc:
                assert "Dask diagnostics requirements are not installed" in str(exc)
                cause = exc.__cause__
                assert isinstance(cause, ImportError)
                assert "jinja2" in str(cause)
                assert cause.__traceback__ is None
            else:
                raise AssertionError(f"{name} did not raise ImportError")
        """)
