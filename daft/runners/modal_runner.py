"""Experimental CPU execution for independent file scans on Modal.

The application binds execute_task to its own private Modal Function. Both
sides must run the same wheel. Only accept plans from trusted callers.
"""

from __future__ import annotations

import asyncio
import logging
import os
import pickle
from typing import TYPE_CHECKING, Any

from daft.daft import (
    DistributedPhysicalPlan,
    DistributedPhysicalPlanRunner,
    NativeExecutor,
    PyDaftContext,
    RayPartitionRef,
    RayTaskResult,
)
from daft.event_loop import get_or_init_event_loop
from daft.recordbatch import MicroPartition
from daft.runners.native_runner import NativeRunner
from daft.runners.partitioning import LocalMaterializedResult

if TYPE_CHECKING:
    from collections.abc import Generator

    from daft.context import DaftContext
    from daft.daft import (
        Input,
        LocalPhysicalPlan,
        PyDaftExecutionConfig,
        PyExecutionStats,
        PyMicroPartition,
        RaySwordfishTask,
    )
    from daft.logical.builder import LogicalPlanBuilder

logger = logging.getLogger(__name__)
_MAX_OUTPUT_BYTES = 16 * 1024 * 1024


async def _execute(
    plan: LocalPhysicalPlan,
    inputs: dict[int, Input | list[PyMicroPartition]],
    config: PyDaftExecutionConfig,
    context: dict[str, str],
) -> tuple[list[MicroPartition], bytes]:
    ctx = PyDaftContext()
    ctx._daft_execution_config = config
    executor = NativeExecutor(False, "")
    stream = await executor.run(plan, ctx, int(context["task_id"]), inputs, context, True)
    parts = []
    size = 0
    try:
        async for batch in stream:
            if batch is None:
                break
            part = MicroPartition._from_pymicropartition(batch)
            size += part.size_bytes() or 0
            if size > _MAX_OUTPUT_BYTES:
                raise ValueError("Modal task result exceeds 16 MiB. Write to object storage instead.")
            parts.append(part)
    finally:
        # Release the native receiver even if the app cancels this input.
        stats = await stream.try_finish()
    return parts, stats.encode()


async def execute_task(version: str, payload: bytes) -> bytes:
    """Register this with app.function() on an image containing the driver's Daft build."""
    from daft import __version__

    if version != __version__:
        raise ValueError(f"Modal worker has Daft {__version__}, driver has {version}")
    parts, stats = await _execute(*pickle.loads(payload))
    reply = pickle.dumps((parts, stats, os.environ.get("MODAL_TASK_ID")))
    if len(reply) > _MAX_OUTPUT_BYTES:
        raise ValueError("Serialized Modal result exceeds 16 MiB. Write to object storage instead.")
    return reply


class _TaskHandle:
    def __init__(self, pool: _FunctionPool, task: RaySwordfishTask) -> None:
        self.pool = pool
        self.task = task
        self.cancelled = False
        self.call: Any = None

    async def get_result(self) -> RayTaskResult:
        # The scheduler may have queued more work by the time it sees
        # the first failed result. Do not start any more paid calls.
        if self.pool.failure is not None:
            raise self.pool.failure
        try:
            return await self._run()
        except Exception as error:
            if self.pool.failure is None:
                self.pool.failure = error
            raise

    async def _run(self) -> RayTaskResult:
        from daft import __version__

        if self.cancelled:
            raise asyncio.CancelledError
        task = self.task
        scans = task.inputs()
        # A checkpointed scan also consumes the broadcast set of completed
        # keys. Only a final file commit has partition inputs and no scan.
        partitions = {src: [part.object_ref._micropartition for part in refs] for src, refs in task.psets().items()}
        args = task.plan(), scans | partitions, task.config(), task.context()
        if partitions and not scans:
            parts, stats = await _execute(*args)
        else:
            payload = pickle.dumps(args)
            self.call = await self.pool.worker.spawn.aio(__version__, payload)
            if self.cancelled:
                await self.call.cancel.aio()
                raise asyncio.CancelledError
            response = await self.call.get.aio()
            parts, stats, container = pickle.loads(response)
            logger.info(
                "Modal task %s call=%s container=%s request_bytes=%d response_bytes=%d",
                task.id(),
                self.call.object_id,
                container,
                len(payload),
                len(response),
            )
        # These PyO3 wrappers hold an opaque Python object, row count and byte
        # count. Here the object is a local MicroPartition, never a Ray ObjectRef.
        refs = [RayPartitionRef(part, len(part), part.size_bytes() or 0) for part in parts]
        return RayTaskResult.success_ray(refs, stats)

    def cancel(self) -> None:
        self.cancelled = True
        if self.call is not None:
            from modal.exception import Error

            try:
                self.call.cancel()
            except Error as error:
                # The app can close while Flotilla is cancelling siblings.
                logger.warning("Could not cancel Modal call %s: %s", self.call.object_id, error)


class _FunctionPool:
    def __init__(self, worker: Any) -> None:
        self.worker = worker
        self.failure: Exception | None = None

    def submit_task(self, task: RaySwordfishTask) -> _TaskHandle:
        return _TaskHandle(self, task)


class ModalRunner(NativeRunner):
    """Run the Flotilla scheduler in the driver and native local plans on Modal."""

    name = "modal"
    display_name = "Modal (CPU)"

    def __init__(self, worker: Any, max_concurrency: int) -> None:
        super().__init__()
        if max_concurrency <= 0:
            raise ValueError("max_concurrency must be positive")
        self._worker = worker
        self._max_concurrency = max_concurrency

    def _execute_plan(
        self, builder: LogicalPlanBuilder, ctx: DaftContext, query_id: str
    ) -> Generator[LocalMaterializedResult, None, tuple[str, PyExecutionStats]]:
        plan = DistributedPhysicalPlan.from_logical_plan_builder(builder._builder, query_id, ctx.daft_execution_config)
        physical = plan.repr_json({}, broadcast_checkpoint_keys=True)
        loop = get_or_init_event_loop()

        async def start() -> Any:
            # An aborted dispatcher may never report all its tasks finished.
            # Bound outstanding tasks per query, and reuse only the Function.
            runner = DistributedPhysicalPlanRunner.from_modal(_FunctionPool(self._worker), self._max_concurrency)
            return runner.run_plan(plan, {})

        async def next_part() -> RayPartitionRef | None:
            return await anext(stream, None)

        ctx._notify_exec_start(query_id, physical)
        try:
            stream = loop.run(start())
            while (part := loop.run(next_part())) is not None:
                yield LocalMaterializedResult(part.object_ref)
            return physical, stream.finish()  # noqa: B901
        finally:
            ctx._notify_exec_end(query_id)
