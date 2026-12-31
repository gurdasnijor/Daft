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

For incremental SQL, see [recovering a keyed SQL refresh](#recovering-a-keyed-sql-refresh).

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

## Scope

- Only trusted code may call the worker. The plans and results use Python pickle. The runner checks the version string, which can be shared by multiple PR wheels. Verify the exact wheel on both sides.
- The client owns the app, image, resource limits and credentials. The driver owns scheduling and finalization. Losing it can leave uncommitted files. There is no durable job record, automatic reconciliation or guarantee against duplicate work. Calls already in flight can still finish after another call fails.
- [The worker manager](../../src/daft-distributed/src/python/modal.rs) describes one pool with a per-query concurrency limit. [The Python adapter](../../daft/runners/modal_runner.py) reuses Daft's existing task and partition wrappers. Their Ray-prefixed names remain. Neither Ray nor an application-specific package is required.
- Independent CPU scans only. Joins, shuffles, limits, aggregates, actor UDFs, checkpoints and in-memory input plans are outside this spike. File paths must be accessible on the workers. Keep task replies small. The 16 MiB limit per reply leaves the total driver memory unbounded.

## Recovering a keyed SQL refresh

A separate experiment in this branch extends [`REFRESH MATERIALIZED VIEW`](../../src/daft-sql/src/materialized_view.rs#L313-L385). A reader can see completed keys before the statement finishes. This is a change in visibility for supported incremental refreshes on the Modal runner. Ordinary writes and native refreshes retain their existing publication boundaries.

```mermaid
sequenceDiagram
    participant D as SQL driver
    participant W as Modal CPUs
    participant L as Lance on R2
    D->>L: Pin source v2 and target v1
    D->>L: Read added keys and row IDs, subtract saved keys
    D->>W: Schedule a task for each missing key
    W->>L: Read input from v2, execute UDF, stage data
    W-->>D: Uncommitted Lance transaction
    D->>L: Commit key, retain source position v1
    Note over D,L: SIGKILL after 50 keys become visible
    D->>L: New SQL session reads target v51 and source position v1
    D->>W: Schedule the 50 missing keys
    D->>L: Publish each completion, reaching v101
    D->>L: Empty merge records source position v2 at target v102
```

1. The SQL planner [traces the view key back to a source column](../../src/daft-sql/src/materialized_view.rs#L656-L678). The catalog checks the existing source history and view generation. [PendingKeys](../../daft/catalog/_lance_refresh.py#L42-L88) reads keys and stable row IDs at the pinned snapshot, filtering by row creation version. It excludes committed keys **before** any UDF runs. In the earlier plan, [one delta scan task](https://github.com/gurdasnijor/daft-lance/blob/7e500f3372ac4bb5fc29090f65ba45c18ffb0820/daft_lance/lance_delta.py#L120-L136) handled the entire change range.
2. Each worker reads its row from that snapshot and runs the existing Daft operators. [The worker sink](../../daft/catalog/_lance_refresh.py#L89-L126) uses Lance's insert-only `merge_insert(...).execute_uncommitted(...)`. The reply carries the original transaction and task statistics.
3. [The driver](../../daft/catalog/__lance.py#L429-L488) consumes the write results as they arrive and commits each transaction with the **previous** source position. Only successful exhaustion of the stream permits the final progress commit. An interrupted refresh can therefore show new data and still report the previous source position. The next caller issues the same SQL. The system does not automatically start a replacement driver.

### Reproduce the interruption

Use a fresh prefix and the image, credentials and bound Function from [the append setup](#run-the-append-check). Substitute this for the final `with app.run(...)` block in a fresh driver environment. The parent controls the app and runs setup on native. [refresh.py](refresh.py) starts separate SQL processes with the same installed wheel, kills the first child after the halfway commit, and validates results with an independent reader. It requires temporary AWS credentials in both environments and leaves the disposable prefix for inspection and removal. The audit writes one object per UDF invocation, including calls that never commit.

```python
from refresh import check

with app.run(environment_name="dev"):
    check(worker, root, io, count=100)
```

### Interruption results on 31 December 2026 UTC

Two one-CPU Modal containers, one ms01 SQL driver at a time, Daft [4093d0d82](https://github.com/gurdasnijor/Daft/commit/4093d0d8278e652dc5deb989b76244dfa1843a96) including the [merged view-query change](https://github.com/gurdasnijor/Daft/pull/50), the same connector as above and isolated R2 tables. Both ends used the PR wheel built at `05f4408765266e400609a519156cbcfcd5639266`, SHA-256 `1485d11b8a02d191b43207ebeb18c49a3f7e0474dcbb9f5d26813b2667571ee0`. An empty keyed view started at v1. One append added 100 input IDs in **one fragment**. Each UDF returned 256 KiB of deterministic bytes.

| Observation in app `ap-tzw2uvvNwBDlrdJUlmnyuU` | Result |
| --- | --- |
| Cached app launch, separate from driver startup | 2.139 s |
| First visible result after starting the driver | 8.750 s |
| 50th result visible / driver killed | 76.437 s / 76.481 s |
| Fresh reader after SIGKILL | 50 rows, target v51, source position v1 |
| Second SQL refresh / subsequent no-work refresh | 82.380 s / 1.046 s |
| First process start through recovery and no-work check | 162.525 s |
| Final snapshot | 100 distinct IDs, all 26,214,400 bytes verified |
| Audit markers | 53 first, 50 on retry, zero repeated committed keys |
| Extra calls | IDs 50, 51 and 52 had run without committing |
| Worker replies observed by drivers | 101 replies, 3,589,477 bytes including transactions and statistics |

Independent checks of v1, v2, v51, v52 and v101 all found source position v1. V102 was the first to record v2. All 103 Modal calls succeeded, including the work whose caller died. Two workers handled 53 and 50 inputs respectively. Worker concurrency does not bound the number of uncommitted results. A completed call can be waiting for the driver to publish it.

**Cost of visibility.** R2 held 100 referenced fragments, three unreferenced files totaling 789,000 bytes and 7,392,787 bytes of view metadata across 102 versions. An uninterrupted two-thread native refresh on another fresh target took 78.488 s plus 1.026 s with no work. It made 100 calls, produced one fragment and stored 68,302 bytes of metadata. Its single 6,210-byte file compressed the repeated byte patterns far better than the 100 individual files totaling 26,300,000 bytes. These are synthetic payloads. Neither this compression ratio nor a speedup on real media can be inferred. The per-call audit, different commit boundaries and forced restart also affect timing.

The six-key preflight (`ap-SnpURDiWBEdNfVJ6gmFXCO`) launched in 35.702 s including the image build. It reached the first visible row in 9.184 s, was killed at 12.166 s and finished recovery and the no-work check at 26.149 s. All six rows matched, two uncommitted calls repeated and no committed key repeated. The reusable example was separately run with eight inputs (`ap-oiax9yRGAvpkAatesTIaih`). It launched in 2.149 s and finished at 52.683 s including setup. Four keys survived the kill, four uncommitted calls repeated and all eight outputs matched.

### Limits of the experiment

- One active writer, one append-only source in a Lance directory catalog with stable row IDs, a directly projected scalar key and one input row per missing key. Computed keys and duplicate pending keys are rejected. The alternate refresh plan that excludes keys through a join is unsupported. A joined view failed before dispatch in local validation.
- The planner holds the pending row IDs and saved keys in driver memory. One invocation and one commit per output add cost. Retention-aware cleanup, compaction and limiting how far workers can get ahead of publication need measurement.
- Only the SQL driver was killed. The app and workers stayed alive. No automatic restart, exclusive admission, stale-writer fencing across rebuilds, recovery of uncommitted transactions, GPU inference or hosted client was tested. Repeated work before commit is observable. A model change under an existing key still needs an explicit invalidation policy.

The three refresh apps stopped with zero tasks. They cost $0.01040040 according to the Modal billing report. All 643 scratch objects were removed and a new listing was empty.

## Measurements on 31 December 2026 UTC

The following earlier tests cover ordinary writes. This was a CPU component test of commit [3a83a4386](https://github.com/gurdasnijor/Daft/commit/3a83a4386c58daf7e08e66af4fa095f465ae80c7). Both sides ran the Linux CI wheel built from merge commit `7a6ced0923852c716ad50c95dd8f8d62b15f4650`, SHA-256 `868bdf1b6abdecaba4c06bc83ab19cdbe3ee9936fc45e699bc94e879b5c16e6b`. Native ran with two threads on ms01. The distributed driver ran on ms01 with two one-CPU, 2,048 MiB Modal containers. We used a new disposable R2 prefix, ephemeral credentials and no Ray installation. We did not run models, a hosted client, a deployment or a driver restart.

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
