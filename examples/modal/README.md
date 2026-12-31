# Testing Daft on two Modal CPUs

The driver accepts a private [Modal Function](https://modal.com/docs/guide/functions). It plans one query with Daft's distributed scheduler. The workers execute native scan, filter, scalar Python UDF and write operators. For a [Lance sink](https://github.com/gurdasnijor/daft-lance/blob/7e500f3372ac4bb5fc29090f65ba45c18ffb0820/daft_lance/lance_data_sink.py#L509), each worker writes data directly to shared storage. The [driver collects the fragment metadata and finalizes the write](../../daft/dataframe/dataframe.py#L2405-L2415). A terminal `collect()` sends result partitions to the driver.

```mermaid
sequenceDiagram
    participant D as Python driver
    participant W as Modal CPU functions
    participant R as Object store
    D->>D: Optimize once and split the scan into tasks
    D->>W: Spawn each local plan with its scan inputs
    W->>R: Read assigned files
    W->>W: Execute operators and UDF
    W->>R: Stage Lance fragments
    W-->>D: Fragment metadata and execution statistics
    D->>R: Publish a single version after all tasks succeed
```

The [checkpointed append](#checkpoint-an-append) adds recovery between attempts while keeping the same publication boundary.

## Run the append check

[verify.py](verify.py) writes four small Parquet inputs, creates a Lance dataset, fails one append deliberately and retries in the same process. It checks every row in three snapshots and compares the data file paths before and after a nullable column is added. The check requires a new disposable prefix. Remove that prefix afterwards, including any files left by the failed write.

Start a fresh Python 3.12 process from this directory with this fork's wheel installed, plus Modal 1.6.4, the [connector wheel](https://github.com/gurdasnijor/daft-lance/tree/7e500f3372ac4bb5fc29090f65ba45c18ffb0820), PyLance 15.0.0, PyArrow 25.0.1 and cloudpickle 3.1.2. Set `DAFT_WHEEL` and `CONNECTOR_WHEEL` to the paths of those same two wheels. Use temporary credentials scoped to `SCRATCH_URI`, a fresh `s3://bucket/prefix`. For R2 the region is `auto`. Running the example incurs Modal and storage charges.

```python
import os
from pathlib import Path

import daft
import modal
from daft.io import IOConfig, S3Config
from daft.runners.modal_runner import execute_task
from pyarrow.fs import S3FileSystem
from verify import verify

root = os.environ["SCRATCH_URI"].rstrip("/")
env = {k: os.environ[k] for k in (
    "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN",
    "AWS_ENDPOINT", "AWS_REGION",
)}
env["AWS_ENDPOINT_URL"] = env["AWS_ENDPOINT"]
io = IOConfig(s3=S3Config(endpoint_url=env["AWS_ENDPOINT"], region_name=env["AWS_REGION"]))
storage = S3FileSystem(endpoint_override=env["AWS_ENDPOINT"], region=env["AWS_REGION"])
image = modal.Image.from_registry("python:3.12-slim-trixie")
for key in ("DAFT_WHEEL", "CONNECTOR_WHEEL"):
    wheel = Path(os.environ[key])
    image = image.add_local_file(wheel, f"/opt/{wheel.name}", copy=True)
image = image.run_commands(
    "python -m pip install --no-cache-dir pyarrow==25.0.1 cloudpickle==3.1.2 pylance==15.0.0 /opt/*.whl"
).env({"DAFT_NUM_THREADS": "1", "RAYON_NUM_THREADS": "1", "TOKIO_WORKER_THREADS": "1"})

app = modal.App("daft-runner-cpu-probe", include_source=False)
worker = app.function(
    image=image, cpu=1, memory=2048, min_containers=2, max_containers=2,
    timeout=55, retries=0, secrets=[modal.Secret.from_dict(env)],
)(execute_task)
with app.run(environment_name="dev"):
    daft.set_runner_modal(worker, max_concurrency=2)
    verify(root, storage, io)
```

For the local comparison use another fresh prefix and process. Replace the image and app setup with `daft.set_runner_native(num_threads=2)` and `verify(root, storage, io)`.

## Checkpoint an append

This runner uses [Daft checkpointing](https://docs.daft.ai/en/stable/use-case/checkpointing/#how-checkpointing-works). A completed task records both its input keys and its staged file references. A reader sees the old Lance version until the whole append commits. A replacement driver can recover those files from the store even when the old workers have stopped.

```mermaid
sequenceDiagram
    participant D as Driver
    participant C as Daft checkpoint store
    participant W as Modal workers
    participant L as Lance
    D->>C: Read completed keys for this batch
    D->>W: Send scan tasks and completed keys
    W->>W: Filter keys before the UDF
    W->>L: Write fragments
    W->>C: Seal task keys and file references
    Note over D,L: After a crash, repeat the same batch from the top
    D->>C: Get completed files across attempts
    D->>L: One append with a stable commit ID
    D->>C: Mark checkpoints committed
```

**Keep progress and retries separate.** A batch is a fixed set of inputs, transformation and destination. Choose a fresh store path and commit ID per batch. Keep both unchanged on retry, including after a process restart. Pin the input version. A subsequent batch must read only its own inputs. Reusing a full source snapshot with an empty store reprocesses older rows. Use one writer per destination. A commit ID lets a retry recognize a successful append while its transaction is retained. It does not arbitrate simultaneous writers.

Using the setup above, in a fresh process substitute the following for the last `with app.run` block. The source and empty target must already exist. This example reads a complete first batch of unique integer IDs at version 1. The target has `id: int64` and `score: int64` columns.

```python
@daft.func(return_dtype=daft.DataType.int64())
def score(i: int) -> int:
    return i + 1

with app.run(environment_name="dev"):
    daft.set_runner_modal(worker, max_concurrency=2)
    batch = "scores-initial-v1"
    store = daft.CheckpointStore(f"{root}/checkpoints/{batch}", io_config=io)
    source = daft.read_lance(
        f"{root}/input.lance", version=1, io_config=io,
        checkpoint=daft.CheckpointConfig(store, on="id"),
    )
    source.with_column("score", score(source["id"])).write_lance(
        f"{root}/scores.lance", mode="append", io_config=io,
        checkpoint=daft.IdempotentCommit(store, batch),
    )
```

**Retention is explicit.** Daft marks the records committed and keeps their keys. After the writer has stopped, confirm the matching commit in the destination, reconcile any pending file references and retire only that batch's checkpoint prefix. Preserve the prefix while the outcome is unknown. Cleanup in the experiment was a separate operation. There is no automatic deletion in this runner.

### What the runner changes

[Daft's optimizer](../../src/daft-logical-plan/src/optimization/rules/rewrite_checkpoint_source.rs#L144-L221) already inserts the filter that skips completed keys and the operator that records new keys. On Ray, [actors hold the filter](../../daft/execution/key_filtering_join/bridge.py#L29-L63). For Modal, the [physical planner](../../src/daft-distributed/src/pipeline_node/join/translate_join.rs#L31-L40) uses Daft's broadcast anti join. Each scan task receives the completed keys for this batch alongside its scan inputs. Daft executes the filter, UDF and sink on the worker. [The existing Lance sink](https://github.com/gurdasnijor/daft-lance/blob/7e500f3372ac4bb5fc29090f65ba45c18ffb0820/daft_lance/lance_data_sink.py#L778-L845) recovers staged files and commits the append. [Integration checks](../../tests/integration/checkpoint/test_checkpoint_lance.py) cover retry after retirement and the two physical plans.

The completed key set must fit in driver and worker memory. It travels to every scan task. Use this path for bounded batches. A task interrupted before its checkpoint can repeat its UDF and leave an unreferenced file. There is no automatic replacement driver or guarantee of exactly one invocation.

**SQL boundary.** This is the DataFrame checkpoint API. The experimental SQL per-key writer and custom scan were removed. The SQL catalog keeps its [source-version and keyed merge behavior](../../daft/catalog/__lance.py#L409-L458). The append sink assumes a single writer and accepts duplicate keys across distinct input batches. Wiring it into SQL without addressing those differences would reintroduce the [concurrent refresh failure](../../docs/sql/lance-catalog-audit.md#1-two-refreshers-of-one-incremental-view-on-s3-duplicate-rows-silently). An integration must also resume the same pinned source interval after a crash, handle changes to the view definition, and preserve the current source progress on failed writes. No SQL recovery guarantee follows from this test.

### Checkpoint experiments, 31 December 2026 UTC

**Reference.** Ran the same checkpoint API in the fork on native and Ray 2.59.0. Both used local files, 100 integer IDs in ten fragments and a scalar UDF with a separate marker per call. I ran the writer stage and deliberately discarded the returned metadata before finalizing, following the [Lance recovery test](../../tests/integration/checkpoint/test_checkpoint_lance.py#L15-L55). Both targets remained at v1 with zero rows and ten staged files. Retrying and then repeating the append produced one new version with all 100 expected rows and zero new UDF calls. Native sealed one checkpoint at the end. Ray sealed ten. After recovery, the stores still listed two and twenty records respectively. This check isolates file recovery and bypasses a hard shutdown. Ray ran in a network-isolated two-CPU Modal container (`ap-1mDSXHPLCmYlGIe5p7jzag`). Launch including the build took 61.747 s and the app finished at 87.663 s. It logged local network discovery warnings, a Lance fork warning and a blocking Ray call warning.

**Modal on R2.** Created an empty target and one pinned source v1 on a disposable prefix. The driver on ms01 used two one-CPU workers and the existing Lance checkpointed append. The UDF wrote a uniquely named audit object for every invocation and returned 256 KiB of deterministic pseudorandom bytes. A separate observer watched `CheckpointStore.list_checkpoints()` and sent SIGKILL to the Python driver after observing at least half the tasks checkpointed. The whole app then stopped. I read IDs directly from the checkpointed Lance fragments and verified the destination was still empty. A fresh app and process retried the same append. A third process repeated it. I checked each output byte, every ID, the commit marker and the invocation log. Times below include audit writes and uncontrolled regional placement. The app launches include image builds when required.

- **12 inputs, four tasks.** Apps `ap-2vwf5yVe1eTjro5SUtgQR5` and `ap-xLeIMnmduUyUpYzug9ctwr`. Launches took 2.185 and 2.158 s. Killed at 11.747 s after observing two checkpoints. One more completed during shutdown. Afterward, nine inputs were recoverable and none ran again. Three unfinished calls repeated. The retry took 16.812 s and a further repeat 2.212 s. V2 contained all 12 rows. One unreferenced data file remained.
- **First 100 inputs, ten tasks.** Apps `ap-kvGYP3Ay88dod70s4vxJYE` and `ap-RMeb0HTNZ5fKgjh71hkqHd`. Launches took 2.102 and 2.120 s. Killed at 47.300 s with 50 inputs checkpointed. The retry took 53.145 s and a further repeat 2.620 s. All 50 checkpointed inputs were skipped. Ten calls from interrupted tasks repeated. All 100 rows matched, ten fragments became visible together at v2 and no unreferenced data files remained. **A cancelled worker logged a fatal `PyGILState_Release` error during Python shutdown.** The adapter subsequently moved native stream finalization into a `finally` block.
- **Retirement.** After verifying v2, the commit ID, no pending file references and all 15 checkpoint records marked committed, I removed the 42 objects (25,261 bytes) under just that batch's prefix. A new process repeated the append with an empty store and an unstarted Function. The [pre-check](../../daft/dataframe/dataframe.py#L2558-L2578) returned v2 in 1.761 s, with no dispatch, extra UDF calls or new checkpoint records.
- **Next source version.** Added five IDs and bound the connector's `read_lance_changes` for (v1, v2] to a new store with the fork's internal `attach_checkpoint` helper. Used a fresh commit ID and included the input version as a transaction property. App `ap-QBhIU5Doezn5tyNvMp2Lw6` launched in 1.989 s. The append took 16.497 s and the repeat 2.374 s. Only the five added inputs ran. The result was v3 with 105 rows and source v2 recorded. The [delta reader](https://github.com/gurdasnijor/daft-lance/blob/7e500f3372ac4bb5fc29090f65ba45c18ffb0820/daft_lance/lance_delta.py#L120-L136) emits one task for this whole interval. Checkpoint granularity follows tasks, so larger ranges still need partitioning for partial recovery.
- **Repeat after the stream cleanup change, 100 inputs.** Apps `ap-sBRWD4BQqTR2KzUiLYdJuA` and `ap-ilUA2gjQ8ZCPUQoI2SlN2r` launched in 32.759 s including the image build and 2.113 s cached. The observer saw six checkpoints and killed the driver at 43.578 s. Seven had completed by shutdown. The retry took 43.556 s and the subsequent no-work attempt 2.462 s. The audit counted 70 calls before shutdown and 30 afterward. All 100 IDs and 26,214,400 output bytes matched. The target went from empty v1 to v2 with ten fragments. The runner logs captured 49,467 reply bytes across the two apps. The destination stored 3,548 metadata bytes and the checkpoint prefix still held 44 objects (25,181 bytes) before cleanup. The client timed out waiting for final app logs. Fetching the saved logs separately showed one cancellation and no recurrence of the fatal Python error. One successful repeat does not establish reliable shutdown.

The first trials used [fc90fd044](https://github.com/gurdasnijor/Daft/commit/fc90fd044e14603344c75fc1c69eead869721c14). The repeat used [62701e988](https://github.com/gurdasnijor/Daft/commit/62701e988f001742bd58cd8fc088dd84769d4453), CI merge `f44e6d1f47d5558caa34591b7373bdf6df0c801d`. Both used the connector and library versions in the setup above. All eight checkpoint apps stopped with zero tasks. Their reported cost was $0.01335457. Cleanup removed 42 checkpoint objects during the test, then all 370 remaining objects. The final listing was empty. These are CPU component tests. They bypass SQL scheduling, the viewer and all GPU work. They do not establish a speedup over the [previous per-key experiment](https://github.com/gurdasnijor/Daft/blob/6d9a14cf7b9770323a917b820ef8753e251284d4/examples/modal/README.md#recovering-a-keyed-sql-refresh), which used one source fragment, different payloads and a different shutdown sequence.

## Scope

- Only trusted code may call the worker. The plans and results use Python pickle. The runner checks the version string, which can be shared by multiple PR wheels. Verify the exact wheel on both sides.
- The client owns the app, image, resource limits and credentials. The driver owns scheduling and finalization. Calls already in flight can still finish after another call fails. Only a checkpointed write tracks completed files across attempts.
- [The worker manager](../../src/daft-distributed/src/python/modal.rs) describes one pool with a per-query concurrency limit. [The Python adapter](../../daft/runners/modal_runner.py) reuses Daft's existing task and partition wrappers. Their Ray-prefixed names remain. Neither Ray nor an application-specific package is required.
- Independent CPU scans and the optimizer's checkpoint filter only. General joins, shuffles, limits, aggregates, actor UDFs and in-memory input plans are outside this spike. File paths must be accessible on the workers. Keep task replies small. The 16 MiB limit per reply leaves the total driver memory unbounded.

## Earlier ordinary writes on 31 December 2026 UTC

This was a CPU component test of commit [3a83a4386](https://github.com/gurdasnijor/Daft/commit/3a83a4386c58daf7e08e66af4fa095f465ae80c7). Both sides ran the Linux CI wheel built from merge commit `7a6ced0923852c716ad50c95dd8f8d62b15f4650`, SHA-256 `868bdf1b6abdecaba4c06bc83ab19cdbe3ee9936fc45e699bc94e879b5c16e6b`. Native ran with two threads on ms01. The distributed driver ran on ms01 with two one-CPU, 2,048 MiB Modal containers. We used a new disposable R2 prefix, ephemeral credentials and no Ray installation. We did not run models, a hosted client, a deployment or a driver restart.

### How much data returned

Eight 20,000-row Parquet files held consecutive integer IDs, a Boolean flag true for IDs not divisible by four and padded mixed-case labels. The query filtered on the flag, normalized the label with a scalar Python UDF and wrote Parquet. An independent PyArrow read sorted by ID and verified all 120,000 IDs, labels and the schema on every run. Timings run from constructing the scan to the blocking write returning. App launch and independent verification are separate. Cold here means a fresh app and driver. Object-store caches and region were uncontrolled.

| Query in execution order | Native | Modal | Modal calls | Bytes in task replies |
| --- | ---: | ---: | ---: | ---: |
| Fresh app, one file per task | 2.923 s | 12.885 s | 8 | 14,400 |
| Warm, four files per task | 2.792 s | 4.045 s | 2 | 3,620 |
| Warm, four files per task | 3.471 s | 3.846 s | 2 | 3,614 |
| Warm, one file per task again | 2.600 s | 9.476 s | 8 | 14,488 |

App `ap-tH0Jmg2V25An7udNgLTjvP` launched in 2.189 s with a cached image. All 20 calls succeeded. Each grouped write ran one call per container. The second grouped write produced two files totaling 1,524,988 bytes. Its serialized requests totaled 12,308 bytes. The reply count above includes execution statistics and file metadata and excludes transport headers, storage traffic and initial planning. The measured span from the first enqueue to the last worker finishing was 3.148 s grouped and 8.727 s on the final eight-call write. Individual cross-host timestamps showed up to 27 ms of clock skew on these trials.

The existing [scan optimizer](../../src/daft-distributed/src/pipeline_node/translate.rs#L150-L162) did the grouping. Changing size thresholds alone left all eight calls. This setting combines up to four small compatible files per task on this data.

```python
daft.set_execution_config(
    enable_scan_task_split_and_merge=True,
    scan_tasks_min_size_bytes=96 * 1024**2,
    scan_tasks_max_size_bytes=384 * 1024**2,
    max_sources_per_scan_task=4,
)
```

An earlier run of this wheel in `ap-ZTpqfaZJvN6slTEZOvPufr` took 45.624 s to launch including image construction. The ungrouped query took 11.058 s and 8.646 s against 3.056 s and 2.673 s native. The first visible client events after submission were the scan planning logs at 0.498 s and 0.336 s. The write call itself returns when complete. Independent checks brought the elapsed times to 15.388 s and 13.454 s on Modal. The warm query returned 14,392 bytes across eight calls. The cold query lost one diagnostic log line so its full payload total is unavailable.

### Lance visibility and retry

The same app wrote two input files into a new Lance dataset, then appended two more. Each write ran on both workers. The create took 5.338 s against 2.956 s native. The append took 3.367 s against 3.349 s native. The two append replies totaled 4,800 bytes. The driver added a nullable list column with PyLance in 0.745 s against 0.852 s on the native dataset. Each table kept all four data file paths. A separate native process read the three versions via `daft_lance.read_lance(..., version=v)` and checked every value. V1 had 30,000 rows and two columns, v2 had 60,000 and two, and v3 had 60,000 and three with all nulls in the new column.

In a separate run of [verify.py](verify.py), app `ap-deQgZkJAA9uKffuRf38blN` launched in 2.249 s and finished at 22.714 s. Six calls produced four successes, one intentional failure and one cancellation. The failed append left v1 intact. Retrying the whole append gave 80,000 unique expected IDs in v2. A new nullable field created v3 without replacing data. **One 87,050-byte file was left unreferenced** by all three snapshots on R2. Four of five data files were referenced. The native comparison had four files and all four were referenced. A cancelled call can still stage data. Clean up with appropriate retention and coordination with active writers.

[Versioned reads](https://lance.org/quickstart/versioning/) and [column evolution](https://lance.org/guide/data_evolution/) work independently of the runner. A separate local native SQL check on both the base and PR wheels created a view keyed by ID. Adding an unrelated nullable source column and refreshing made zero UDF calls. Appending C evaluated only C. An explicit full refresh evaluated A, B and C. Reissuing a different definition with [`IF NOT EXISTS`](../../src/daft-sql/src/materialized_view.rs#L175-L186) left the original definition in place. Changing a view's computation still needs an explicit decision about which previous results remain valid.

### Error handling and earlier attempts

The final eight-task failure test made two calls in the first pair. A deliberate row error reached the caller in 3.252 s. The remaining six tasks made no calls. A subsequent two-row query succeeded in 0.934 s on the same driver. Locally, a real unstarted Function sufficed to confirm rejection of zero capacity and of sort, aggregate, join, limit and in-memory source plans before dispatch.

| Earlier trial | Outcome and change |
| --- | --- |
| Setup | An initial Rust build needed qualified Python types. A client setup attempt used `region` where Daft expects `region_name` and failed before launching an app. |
| `ap-VOZrBrep9adunpPPylpgUQ` | 35.317 s launch. Distributed progress reporting tried to import Ray. Switched to the local progress bar for Modal. Native took 3.032 and 2.678 s. |
| `ap-MNHI0n3oofkEzQqQQcCGIt` | 24.031 s launch. The default slim image lacked glibc 2.38 for the PR wheel. Stopped the app during startup failures. Cancelling after client shutdown also panicked in the scheduler. The adapter now catches Modal cancellation errors. That shutdown race has no dedicated retest. |
| `ap-J5jMUjUex8CspeU1VOo2r3` | Trixie image, 34.135 s launch. Writes took 13.283 and 9.493 s against 3.025 and 2.876 s native. |
| `ap-FQeVGiSJaJKbFixQ2NuHOj` | 1.824 s launch. Injected failure surfaced in 8.569 s. The next query stalled. Interrupted at 59.903 s. Made the scheduler's task accounting local to each plan. |
| `ap-rpWNlZKcEdtSl1fLKckaA0` | 45.612 s launch. Parquet writes took 11.111 and 7.853 s against 2.682 and 3.264 s native. Lance took 5.822 and 3.218 s against 3.006 and 3.349 s. The caller saw the failure in 3.159 s and recovered in 4.706 s. Seven calls had been enqueued for the failed plan, including four terminated calls. Stopped submission on the first observed error. |
| `ap-V0QiSQFbnzQutV20Nv1uXc` | 2.209 s launch. Changing only size thresholds kept eight calls in each of four writes. Modal took 11.773, 8.357, 8.030 and 8.676 s against 2.743, 2.596, 2.831 and 2.783 s native. A diagnostic timer printed the stack at 45 s. The four writes and checks completed at 60.102 s. |

All nine apps stopped with zero tasks. The Modal billing report showed $0.01201558 in total. All 193 objects in the scratch prefix were removed and an independent listing returned zero. These trials establish feasibility and failure behavior for the exercised CPU paths. They leave worker preemption, loss of the driver during finalization, GPU utilization, large outputs, interactive latency and production readiness unverified.
