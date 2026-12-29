# Checkpointing

Checkpointing helps Daft pipelines avoid re-processing rows that have already been processed in the event of a failure.

Daft pipelines that do expensive per-row work like LLM calls, embeddings, model inference, FFMPEG transforms, or third-party API calls can run for hours and incur significant cost. When they fail partway through, or get rerun for non-crash reasons (a bad UDF, bad config, bad input data), a restart from scratch is wasteful. Checkpointing tracks which inputs have been processed and skips them on rerun.

## Checkpointing Guarantees

Checkpointing offers two guarantees:

1. Upon rerunning a pipeline, inputs that were processed in a previous run are filtered out.

2. Idempotent commits: For Iceberg, Delta Lake and Lance appends, destination tables will resolve to the same state regardless if the job ran once or 15 times.

The first guarantee applies to all write methods that support checkpointing, but the second guarantee is necessarily limited to transactional table formats like Iceberg and Delta Lake since it takes advantage of the underlying catalogs. No duplicate snapshots, no double-committed rows. The connector pages cover which sinks support this and the per-sink details.

## How Checkpointing Works

![Diagram: scheduler dispatches tasks to two workers; each runs Source → Anti-Join Filtering → Transform → Sink, staging keys and file references into the Checkpoint Store](../img/checkpointing.png)

On Ray, the scheduler distributes the run across workers. Each worker runs the same pipeline shape: data flows from the Source through an Anti-Join Filtering step, then through the user's Transform operations, and finally into the Sink. The Checkpoint Store sits alongside, collecting records as the pipeline runs.

- **Anti-Join Filtering** — the skip mechanism. Consults the Checkpoint Store and drops source rows whose keys are already recorded there. New rows pass through, and their keys get staged into the store.
- **Sink** — writes the actual data files to the destination (S3 or the table's warehouse path). The bytes themselves don't go through the Checkpoint Store; only file references do.
- **Checkpoint Store** — at task completion, atomically records two things: which inputs were processed (keys, picked up at the anti-join) and which files were produced (file references, picked up at the sink). Records persist between runs, so the next run sees them.

### Example

Imagine you are running a distributed pipeline that embeds millions of markdown files:

=== "🐍 Python"

    ```python
    import daft
    from daft.functions.ai import embed_text

    store = daft.CheckpointStore("s3://my-bucket/ckpt/")

    df = daft.read_parquet(
        "s3://my-bucket/markdown/",
        checkpoint=daft.CheckpointConfig(store, on="file_id"),
    )

    df = df.with_column("embedding", embed_text(daft.col("text")))

    df.write_iceberg(
        table,
        checkpoint=daft.IdempotentCommit(store, idempotence_key="markdown-embeddings-2026-05-21"),
    )
    ```

On a rerun with the same checkpoint store and idempotence key, Daft skips inputs already recorded in the store and avoids landing a duplicate Iceberg snapshot.

### Native Lance appends

Use a dedicated store for the destination. Read a pinned source version with a stable, unique key. Reuse the commit key for a retry of that batch and choose a new one for the next batch. The destination must already exist.

```python
import daft

store = daft.CheckpointStore("file:///data/checkpoints/results")
source = daft.read_lance("/data/source.lance", version=7, checkpoint=daft.CheckpointConfig(store, on="id"))
source.write_lance(
    "/data/results.lance", mode="append", checkpoint=daft.IdempotentCommit(store, "source-v7")
)
```

Run the write directly on the checkpointed plan. A separate action such as `collect()` can seal keys without staging destination files. A subsequent read with the same store skips those keys. SQL inserts do not automatically attach a checkpoint.

## Scope of the Guarantees

**Exactly-once is about the commit, not the pipeline.** The guarantee applies to the committed output, not to every operation that ran on the way there. If a UDF in the middle of a pipeline calls an external API and the run crashes before commit, the next run will call it again — Daft can't unwind an HTTP request that's already gone out. Cost models that assume the pipeline is exactly-once will be wrong.

**The skip is transform-agnostic.** What the pipeline does with a row doesn't affect whether the source filter skips it on rerun. Once a source row is marked processed, it's processed — whether the pipeline filtered it out, exploded it into 1000 pages, or dropped it entirely. This comes from keying off the source row's identity, not what shows up at the sink.

## Limitations

- **Map-only pipelines.** Operators between source and sink must be row-in → row-out (filter, projection, UDFs, `explode`, `unpivot`, `into_batches`). Rejected at plan build time:
    - **Shuffles:** `sort`, `top_k`, `repartition`, `distinct`, `groupby` / aggregation, `pivot`, window functions, `join`, `asof_join`.
    - **Multi-source:** `concat`, `union_all`, `intersect`.
    - **Row-selectors:** `limit`, `offset`, `sample`.

- **Source needs an `on=` key column.** A column that uniquely identifies a source input. Must exist in the source schema.

- **Native memory and recovery.** The native runner uses a local hash anti-join against sealed keys. Budget memory for those keys on one machine. Ray actor settings have no effect on native execution. Native seals a checkpoint for the whole input when it finishes. A failure before that point can repeat all work in the run, even across multiple source files.

- **Single-writer concurrency.** At most one Python process per logical commit. The retry loop is defensive against transient catalog errors, not against two processes racing the same commit.

- **Orphan files on crash.** A worker that crashes mid-task may leave data files at the warehouse path that the checkpoint store doesn't track. Minor — completed tasks' files are tracked and recovered. Daft doesn't auto-clean orphans; use engine-specific vacuum tooling.

- **Filters and projections can't push past the source.** Every row must be read and the key column has to be retained until the anti-join, even if a downstream filter would drop most of them. Scan-time cost paid in exchange for the "filtered-out keys still get checkpointed" guarantee.

## Recovery

Each crash point in a run has a different recovery story. The cases below run chronologically through one execution.

**Crash during pipeline execution (completed tasks).** Workers that completed their tasks have their keys + file references atomically visible in the store. On rerun, the source filter sees those keys and skips them — no redo of expensive work.

**Crash mid-task (keys staged, files not yet).** A task stages keys early (after the source filter) and file references late (after the sink writes files); the transform runs in between. A crash in this window leaves the task's staged work invisible — staging only becomes visible to the store at task completion. The whole task redoes on rerun, including the transform. This is the chronological view of what [Scope of the Guarantees](#scope-of-the-guarantees) calls "exactly-once is about the commit, not the pipeline." Any partial data files written by the crashed task become orphans (see [Limitations](#limitations)).

**Crash between pipeline completion and catalog commit.** All workers finished and staged; the driver hadn't committed yet. On rerun, the source filter sees all keys, so the pipeline executes as a no-op. The driver then commits the staged file references to the catalog.

**Crash between catalog commit and bookkeeping, or any re-run after success.** The catalog has the commit tagged with `daft.idempotence-key`. On rerun, Daft walks the catalog, finds the marker, marks the store as committed, and exits without committing again. This is also why a deliberate re-run with the same idempotence key is a no-op.

## See Also

- **Idempotent Iceberg writes** — [Checkpointing section in the Iceberg connector page](../connectors/iceberg.md#checkpointing).
- **Idempotent Delta Lake writes** — [Checkpointing section in the Delta Lake connector page](../connectors/delta_lake.md#checkpointing).
- **API reference** — `daft.CheckpointStore`, `daft.CheckpointConfig`, `daft.IdempotentCommit`.
