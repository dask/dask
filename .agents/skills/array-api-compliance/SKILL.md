---
name: array-api-compliance
description: Maintain dask.array's compliance with the Python Array API standard: fixing missing or non-compliant functions, signatures, dtypes, methods, and attributes, and updating the array-api-tests xfail list. Use for any task involving Array API compliance, `__array_api_version__`, `array-api-tests`, or `array-api-compat`.
---

# Array API compliance maintenance

## Spec version and authority

- The authoritative standard is https://data-apis.org/array-api/. Use the latest version unless the task explicitly targets another version.
- Dask declares its supported version in `dask/array/__init__.py` as `dask.array.__array_api_version__`.
- Before making changes, compare `da.__array_api_version__` with the latest spec version. If they differ and the requested work has different requirements between the implemented version and the latest version, stop, explain only the relevant deltas, and ask the user which version to target. Do not silently upgrade the version or pull in unrelated changes from newer spec versions.
- `array-api-tests` can itself be buggy. The spec is always authoritative. If a test disagrees with the spec, identify and explain the suspected upstream test bug, but do not open an issue or PR upstream (including in `data-apis/array-api-tests`) unless explicitly prompted.
- Before starting, check open issues and PRs on Dask's own board, both as prior art and to avoid duplicating ongoing work:
  - issues: https://github.com/dask/dask/issues
  - PRs: https://github.com/dask/dask/pulls
  - Use `gh` for GitHub reads (for example `gh issue list`, `gh pr list`, `gh search`).

## Tests and CI

- Dask runs `array-api-tests` directly against `dask.array` (`ARRAY_API_TESTS_MODULE=dask.array`), without `array-api-compat`.
- The CI job is in `.github/workflows/tests.yml` (`environment: array-api-tests`, `task: array-api-tests`).
- Run the full suite with `pixi run -e array-api-tests array-api-tests` (the `array-api-tests` task in `pixi.toml`; `pixi r` is the short alias).
- The pinned `array-api-tests` version lives in `continuous_integration/pixi-recipes/array-api-tests/recipe.yaml` and may be obsolete. When investigating a test failure or suspected test bug, check whether a newer release or the git tip fixes the issue, and check open issues and PRs in `array-api-tests`:
  - repository: https://github.com/data-apis/array-api-tests
  - latest release: https://github.com/data-apis/array-api-tests/releases/latest
  - open issues: https://github.com/data-apis/array-api-tests/issues
  - open PRs: https://github.com/data-apis/array-api-tests/pulls
- Known failures live in `continuous_integration/array-api-tests-xfails.txt`.
- For focused runs, reuse the pytest invocation from the `array-api-tests` task in `pixi.toml` with the relevant test file or node ID(s), keeping the same `ARRAY_API_TESTS_MODULE`, pytest config, and `--xfails-file` option.
- Implement tests in Dask's own test suite first (`dask/array/tests/`, typically `test_array_api.py` or the relevant module test). The exception is checks that exist purely for compliance, such as exact signature format, which belong exclusively in `array-api-tests`.
- After fixing Array API compliance for a function or feature, amend `continuous_integration/array-api-tests-xfails.txt` to match: remove the corresponding entries for that function/feature, including related signature and `has_names` entries.
- Before declaring an Array API task done, run the relevant specific tests in Dask's own test suite plus the relevant `array-api-tests` tests (the full task when practical).

## Check array-api-compat first

- Dask is tested naked, not through `array-api-compat`. `array-api-compat` is an older shim around `dask.array` from before Dask was Array API aware, and it may still be more complete than naked Dask. `array_api_compat.dask.array` has no backwards-compatibility obligations, so do not compromise naked Dask's compliance to preserve the shim's behavior.
- Before doing any Array API work in Dask, look in `array-api-compat` first to see whether and how it already implements the feature:
  - repository: https://github.com/data-apis/array-api-compat
  - implementation: https://github.com/data-apis/array-api-compat/tree/main/src/array_api_compat/dask/array
  - xfails: https://github.com/data-apis/array-api-compat/blob/main/dask-xfails.txt
  - skips: https://github.com/data-apis/array-api-compat/blob/main/dask-skips.txt
  - open issues: https://github.com/data-apis/array-api-compat/issues
  - open PRs: https://github.com/data-apis/array-api-compat/pulls
- When comparing compliance of `array-api-compat` against naked Dask, always start by comparing `continuous_integration/array-api-tests-xfails.txt` against `array-api-compat`'s matching files: `dask-xfails.txt` and `dask-skips.txt` (linked above).
- Also check open issues and PRs on `array-api-compat`'s board using `gh` before starting work.
