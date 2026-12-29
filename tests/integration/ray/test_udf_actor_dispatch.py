"""Integration checks for demand-driven GPU UDF dispatch. Uses only local logical GPU resources."""

from __future__ import annotations

import os
import time

import pytest
import ray

import daft

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module", autouse=True)
def local_slots():
    if ray.is_initialized():
        pytest.skip("Run in a fresh process with an isolated local cluster")
    previous = os.environ.get("DAFT_GPU_SLOTS")
    os.environ["DAFT_GPU_SLOTS"] = '{"single":4,"parallel":4,"unavailable":4}'
    ray.init(
        address="local",
        num_cpus=6,
        num_gpus=4,
        resources={"single": 1, "parallel": 4},
        object_store_memory=140 * 1024**2,
        include_dashboard=False,
        log_to_driver=False,
    )
    try:
        daft.set_runner_ray(noop_if_initialized=True)
        yield
    finally:
        ray.shutdown()
        if previous is None:
            os.environ.pop("DAFT_GPU_SLOTS", None)
        else:
            os.environ["DAFT_GPU_SLOTS"] = previous


def check_release():
    from ray._private.state import actors
    from ray._raylet import GcsClient
    from ray.autoscaler.v2.sdk import get_cluster_resource_state

    client = GcsClient(address=ray.get_runtime_context().gcs_address)
    deadline = time.monotonic() + 8
    while True:
        pending = get_cluster_resource_state(client).pending_resource_requests
        live = [a["State"] for a in actors().values() if a["ActorClassName"] == "UDFActor" and a["State"] != "DEAD"]
        if not live and not pending:
            return
        assert time.monotonic() < deadline, (live, pending)
        time.sleep(0.1)


@pytest.mark.parametrize(
    "name,n,seconds,timeout,expected,maximum",
    [
        ("single", 4, 1.5, 4, 1, None),
        ("single", 4, 0.1, 30, 1, None),
        ("parallel", 1, 0.1, 10, 1, None),
        ("parallel", 4, 1.5, 10, 4, None),
        ("parallel", 4, 0.2, 10, 1, 1),
        ("parallel", 8, 1.5, 10, 4, None),
        ("unavailable", 1, 0, 2, 0, None),
    ],
)
def test_dispatch(name, n, seconds, timeout, expected, maximum):
    @daft.cls(
        max_concurrency=maximum,
        cpus=1,
        gpus=1,
        max_retries=0,
        ray_options={"resources": {name: 1}, "max_restarts": 0, "max_task_retries": 0},
    )
    class Timed:
        @daft.method.batch(
            batch_size=1,
            return_dtype=daft.DataType.struct(
                {
                    "i": daft.DataType.int64(),
                    "actor": daft.DataType.string(),
                    "start": daft.DataType.float64(),
                    "end": daft.DataType.float64(),
                }
            ),
        )
        def measure(self, ids):
            start = time.monotonic()
            time.sleep(seconds)
            return [
                {"i": i, "actor": ray.get_runtime_context().get_actor_id(), "start": start, "end": time.monotonic()}
                for i in ids.to_pylist()
            ]

    from daft.context import execution_config_ctx

    frame = daft.from_pydict({"i": list(range(n))})
    with execution_config_ctx(actor_udf_ready_timeout=timeout):
        alias = f"measure_{name}_{n}_{timeout}"
        daft.attach_function(Timed().measure, alias=alias)
        try:
            q = daft.sql(f"SELECT {alias}(i) AS result FROM frame", register_globals=False, frame=frame)
            if not expected:
                with pytest.raises(TimeoutError):
                    q.collect()
            else:
                rows = q.to_pydict()["result"]
                assert sorted(r["i"] for r in rows) == list(range(n))
                assert len({r["actor"] for r in rows}) == expected
                assert max(sum(y["start"] <= x["start"] < y["end"] for y in rows) for x in rows) == expected
        finally:
            daft.detach_function(alias)
            check_release()


def test_dynamic_pool_does_not_replay_after_actor_loss(tmp_path):
    """A dead UDF actor must not trigger a retry of its containing partition."""

    @daft.cls(
        cpus=1,
        gpus=1,
        max_retries=0,
        ray_options={"resources": {"parallel": 1}, "max_restarts": 0, "max_task_retries": 0},
    )
    class Interrupt:
        @daft.method.batch(batch_size=1, return_dtype=daft.DataType.int64())
        def run(self, batch):
            item = batch[0]
            with (tmp_path / str(item)).open("a") as record:
                record.write("started\n")
            if item == 0:
                ray.actor.exit_actor()
            return [item]

    frame = daft.from_pydict({"item": list(range(4))})
    with pytest.raises(RuntimeError, match="Lost GPU UDF actor"):
        frame.select(Interrupt().run(daft.col("item"))).collect()
    assert (tmp_path / "0").read_text() == "started\n"
    assert all(event.read_text() == "started\n" for event in tmp_path.iterdir())
    check_release()
