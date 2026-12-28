from __future__ import annotations

import os
import subprocess
import sys
import time

import fsspec
import pytest
from fsspec.core import open_files
from packaging.version import Version

import dask.bag as db
from dask.utils import tmpdir, tmpfile
from dask.utils_test import xdist_worker_port

aiohttp = pytest.importorskip("aiohttp")
requests = pytest.importorskip("requests")

# Each pytest-xdist worker serves the same files from its own tmpdir and its own port,
# so tests may run in parallel.
port = xdist_worker_port(8999)
root = f"http://localhost:{port}/"

files = ["a", "b"]

errs = (
    requests.exceptions.RequestException,
    FileNotFoundError,
    aiohttp.client_exceptions.ClientResponseError,
)


@pytest.fixture(scope="module")
def dir_server():
    with tmpdir() as d:
        for fn in files:
            with open(os.path.join(d, fn), "wb") as f:
                f.write(b"a" * 10000)

        cmd = [sys.executable, "-m", "http.server", str(port)]
        p = subprocess.Popen(cmd, cwd=d)
        timeout = 10
        while True:
            try:
                requests.get(root)
                break
            except requests.exceptions.ConnectionError as e:
                time.sleep(0.1)
                timeout -= 0.1
                if timeout < 0:
                    raise RuntimeError("Server did not appear") from e
        yield d
        p.terminate()
        try:
            # reap the child, lest it keep the port bound for the next run
            p.wait(timeout=3)
        except subprocess.TimeoutExpired:
            p.kill()


def test_simple(dir_server):
    fn = files[0]
    f = open_files(root + fn)[0]
    with f as f:
        data = f.read()
    with open(os.path.join(dir_server, fn), "rb") as expected:
        assert data == expected.read()


def test_loc(dir_server):
    fn = files[0]
    f = open_files(root + fn)[0]
    with open(os.path.join(dir_server, fn), "rb") as expected:
        expected = expected.read()
        with f as f:
            data = f.read(2)
            assert data == expected[:2]
            assert f.loc == 2
            f.seek(0)
            data = f.read(3)
            assert data == expected[:3]
            f.seek(1, 1)
            assert f.loc == 4


def test_fetch_range_with_headers(dir_server):
    # https://github.com/dask/dask/issues/4479
    fn = files[0]
    headers = {"Date": "Wed, 21 Oct 2015 07:28:00 GMT"}
    f = open_files(root + fn, headers=headers)[0]
    with f as f:
        data = f.read(length=1) + f.read(length=-1)
    with open(os.path.join(dir_server, fn), "rb") as expected:
        assert data == expected.read()


@pytest.mark.parametrize("block_size", [None, 99999])
def test_ops(dir_server, block_size):
    fn = files[0]
    f = open_files(root + fn)[0]
    with open(os.path.join(dir_server, fn), "rb") as expected:
        expected = expected.read()
        with f as f:
            # these pass because the default
            assert f.read(10) == expected[:10]
            f.seek(0)
            assert f.read(10) == expected[:10]
            assert f.read(10) == expected[10:20]
            f.seek(-10, 2)
            assert f.read() == expected[-10:]


def test_ops_blocksize(dir_server):
    fn = files[0]
    f = open_files(root + fn, block_size=2)[0]
    with open(os.path.join(dir_server, fn), "rb") as expected:
        expected = expected.read()
        with f as f:
            # it's OK to read the whole file
            assert f.read() == expected
            # and now the file magically has a size
            assert f.size == len(expected)

        # note that if we reuse f from above, because it is tokenized, we get
        # the same open file - where is this cached?
        fn = files[1]
        f = open_files(root + fn, block_size=2)[0]
        with f as f:
            if Version(fsspec.__version__) < Version("2021.11.1"):
                # fails because we want only 12 bytes
                with pytest.raises(ValueError):
                    assert f.read(10) == expected[:10]
            else:
                # fixed in https://github.com/fsspec/filesystem_spec/pull/830
                assert f.read(10) == expected[:10]


def test_errors(dir_server):
    f = open_files(root + "doesnotexist")[0]
    with pytest.raises(errs), f as f:
        f.read()
    f = open_files("http://nohost/")[0]

    expected = FileNotFoundError

    with pytest.raises(expected), f as f:
        f.read()
    fn = files[0]
    f = open_files(root + fn, mode="wb")[0]
    with pytest.raises(NotImplementedError), f:
        pass
    f = open_files(root + fn)[0]
    with pytest.raises(ValueError), f as f:
        f.seek(-1)


def test_files(dir_server):
    fs = open_files([f"{root}{f}" for f in files])
    for f, f2 in zip(fs, files):
        with open(os.path.join(dir_server, f2), "rb") as expected, f as f:
            assert f.read() == expected.read()


def test_open_glob(dir_server):
    fs = open_files(f"{root}*")
    assert fs[0].path == f"{root}a"
    assert fs[1].path == f"{root}b"


@pytest.mark.network
def test_parquet():
    pytest.importorskip("requests", minversion="2.21.0")
    pytest.importorskip(
        "pyarrow",
        minversion="23.0.0",
        reason="https://github.com/apache/arrow/issues/47981",
    )
    dd = pytest.importorskip("dask.dataframe")

    df = dd.read_parquet(
        [
            (
                "https://github.com/Parquet/parquet-compatibility/raw/"
                "master/parquet-testdata/impala/1.1.1-NONE/"
                "nation.impala.parquet"
            )
        ],
        engine="pyarrow",
    ).compute()
    assert df.n_nationkey.tolist() == list(range(25))
    assert df.columns.tolist() == ["n_nationkey", "n_name", "n_regionkey", "n_comment"]


@pytest.mark.flaky(
    reruns=10, reruns_delay=5, reason="https://github.com/dask/dask/issues/3696"
)
@pytest.mark.network
@pytest.mark.skip(reason="Flaky test.")
def test_bag():
    # This test pulls from different hosts
    urls = [
        (
            "https://raw.githubusercontent.com/weierophinney/pastebin/"
            "master/public/js-src/dojox/data/tests/stores/patterns.csv"
        ),
        "https://en.wikipedia.org",
    ]
    b = db.read_text(urls)
    assert b.npartitions == 2
    b.compute()


def test_read_csv(dir_server):
    dd = pytest.importorskip("dask.dataframe")
    with tmpfile("csv", dir=dir_server) as path:
        with open(path, "wb") as f:
            f.write(b"id,value\n1,10\n2,20\n")
        df = dd.read_csv(root + os.path.basename(path)).compute()

    assert df.to_dict("list") == {"id": [1, 2], "value": [10, 20]}
