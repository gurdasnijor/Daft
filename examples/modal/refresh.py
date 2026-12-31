"""Exercise a real SQL driver crash. See README.md for the private Function setup."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections import Counter
from contextlib import contextmanager
from pathlib import Path
from time import monotonic

import lance
import modal
import pyarrow as pa
from pyarrow.fs import FileSelector, S3FileSystem

import daft
from daft.io import IOConfig, S3Config


def _storage() -> S3FileSystem:
    return S3FileSystem(endpoint_override=os.environ["AWS_ENDPOINT"], region=os.environ["AWS_REGION"])


@contextmanager
def _session(root: str, attempt: str):
    calls = root.removeprefix("s3://") + "/calls"

    @daft.func(return_dtype=daft.DataType.binary())
    def score(i: int) -> bytes:
        # An independent marker counts executions even if the append never commits.
        import os
        from uuid import uuid4

        from pyarrow.fs import S3FileSystem

        fs = S3FileSystem(endpoint_override=os.environ["AWS_ENDPOINT"], region=os.environ["AWS_REGION"])
        path = f"{calls}/{attempt}_{i}_{os.environ['MODAL_TASK_ID']}_{uuid4().hex}"
        with fs.open_output_stream(path) as output:
            output.write(b"1")
        return bytes([i % 251]) * 262144

    with daft.Session() as session:
        session.attach(daft.Catalog.from_lance("dir", {"root": f"{root}/catalog"}), alias="store")
        session.use("store")
        session.attach(score, alias="score")
        yield session


def check(worker: modal.Function, root: str, io: IOConfig, count: int = 100) -> None:
    """Run in a fresh parent process with an active app and an empty, scoped S3 prefix."""
    daft.set_runner_native(num_threads=2)
    daft.set_planning_config(default_io_config=io)
    with _session(root, "setup") as s:
        s.sql("CREATE TABLE items AS SELECT CAST(0 AS BIGINT) AS id WHERE false")
        s.sql("CREATE MATERIALIZED VIEW saved WITH (incremental_key='id') AS SELECT id, score(id) AS result FROM items")
        source = s.get_table("items")._dataset()
        view_uri = s.get_table("saved")._dataset().uri
        lance.write_dataset(pa.table({"id": range(count)}), source, mode="append")

    # The parent owns the app and observes committed versions. Only the child
    # runs REFRESH. The second child has no access to the first one's memory.
    cmd = [sys.executable, str(Path(__file__).resolve()), worker.object_id, root]
    reader = lance.dataset(view_uri)
    start = monotonic()
    with subprocess.Popen([*cmd, "first"]) as driver:
        try:
            while driver.poll() is None:
                reader.checkout_latest()
                if reader.count_rows() >= count // 2:
                    driver.kill()
                    driver.wait()
                    break
                if monotonic() - start > 300:
                    raise TimeoutError("No halfway commit within five minutes")
                try:
                    driver.wait(timeout=0.2)
                except subprocess.TimeoutExpired:
                    pass
        finally:
            if driver.poll() is None:
                driver.kill()
        assert driver.returncode == -9

    with _session(root, "observer") as s:
        table = s.get_table("saved")
        committed = set(table._dataset().to_table(columns=["id"])["id"].to_pylist())
        assert count // 2 <= len(committed) < count
        assert json.loads(table.properties()["daft.mv.definition"])["sources"] == {"store.items": "1"}
        print(f"{len(committed)} keys visible after SIGKILL", flush=True)
    subprocess.run([*cmd, "resume"], check=True, timeout=300)

    with _session(root, "observer") as s:
        table = s.get_table("saved")
        assert json.loads(table.properties()["daft.mv.definition"])["sources"] == {"store.items": "2"}
        seen = []
        for batch in table._dataset().to_batches(columns=["id", "result"]):
            for i, value in zip(batch["id"].to_pylist(), batch["result"].to_pylist()):
                assert value == bytes([i % 251]) * 262144
                seen.append(i)
        assert sorted(seen) == list(range(count))

    paths = _storage().get_file_info(FileSelector(root.removeprefix("s3://") + "/calls"))
    calls = [path.base_name.split("_") for path in paths]
    assert {int(row[1]) for row in calls} == set(range(count))
    assert not committed.intersection(int(row[1]) for row in calls if row[0] == "resume")
    print(f"{count} verified, {len(calls) - count} extra attempts, calls by container {Counter(r[2] for r in calls)}")


if __name__ == "__main__":
    _, function_id, root, attempt = sys.argv
    config = S3Config(endpoint_url=os.environ["AWS_ENDPOINT"], region_name=os.environ["AWS_REGION"])
    daft.set_planning_config(default_io_config=IOConfig(s3=config))
    daft.set_runner_modal(modal.Function.from_id(function_id), max_concurrency=2)
    with _session(root, attempt) as session:
        session.sql("REFRESH MATERIALIZED VIEW store.saved")
        session.sql("REFRESH MATERIALIZED VIEW store.saved")
