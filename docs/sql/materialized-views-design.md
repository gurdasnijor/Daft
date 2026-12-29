# Design: materialized views in Daft SQL

Status: proposal. Nothing here is implemented.

## Goal

A materialized view is a catalog table whose rows are the result of a stored
query and are maintained by refresh, not by writes. Daft runs the query with
its own engine, so the definition can use Daft UDFs and any attached catalog.

The surface follows LanceDB's
[materialized views](https://github.com/lancedb/lancedb/blob/main/docs/web/feature-engineering/materialized-views.mdx)
and
[auto refresh](https://github.com/lancedb/lancedb/blob/main/docs/web/enterprise/auto-refresh.mdx):
the same statements, the same two refresh settings and the same Python handle.
It does not call LanceDB. A Daft view stored in Lance is a plain table to
LanceDB.

```sql
CREATE MATERIALIZED VIEW frames_captioned
WITH (auto_refresh_enabled = true, auto_refresh_interval_seconds = 300)
AS SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected;

SELECT * FROM frames_captioned;
REFRESH MATERIALIZED VIEW frames_captioned;
ALTER MATERIALIZED VIEW frames_captioned SET auto_refresh_enabled = false;
DROP MATERIALIZED VIEW frames_captioned;
```

## Out of scope

- Incremental refresh of aggregates, windows, updated rows and deleted rows.
  Those views rebuild in full. See [Beyond map-only plans](#beyond-map-only-plans).
- A scheduler process. Daft is a library; see [Auto refresh](#auto-refresh).
- Changing a definition in place. Create a view under a new name and move
  readers, as LanceDB advises.
- Interoperating with LanceDB's own views. LanceDB views stay readable and
  closed to `INSERT`, as they are today.
- LanceDB's resource options (`gpu_class`, `total_cpu_millis`). Daft UDFs
  declare their own resources.

## Statements

| Statement | Parser today (sqlparser 0.59) | Work |
| --- | --- | --- |
| `CREATE MATERIALIZED VIEW [IF NOT EXISTS] name [WITH (...)] AS query` | Parses | Plan and execute |
| `DROP MATERIALIZED VIEW [IF EXISTS] name` | Parses | Plan and execute. Daft SQL has no `DROP` yet |
| `SHOW MATERIALIZED VIEWS` | Parses | Plan and execute |
| `REFRESH MATERIALIZED VIEW name [FULL]` | Does not parse | Recognize in our statement splitter |
| `ALTER MATERIALIZED VIEW name SET option = value` | Does not parse | Recognize in our statement splitter |

`SQLPlanner::parse_statements` already tokenizes a script and splits it before
calling sqlparser. The two statements sqlparser lacks are matched there, on
their leading keywords, and never reach it. `OR REPLACE` and `WITH NO DATA`
are rejected in the first version.

`DROP MATERIALIZED VIEW` refuses a table that is not a materialized view.
`DROP TABLE`, `INSERT` and `CREATE TABLE` refuse a name that is one.

## What is stored

One JSON value, kept with the table under the key `daft.mv.definition`:

```json
{
  "format": 1,
  "query": "SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected",
  "catalog": "home",
  "namespace": ["video"],
  "auto_refresh_enabled": true,
  "auto_refresh_interval_seconds": 300,
  "refreshed_at": "2026-12-29T21:04:11Z",
  "sources": {"home.video.frames": "17"}
}
```

- `query` is the parsed query printed back by sqlparser, so it is stable and
  free of comments. Names stay as written.
- `catalog` and `namespace` are the session's current catalog and namespace at
  creation. Refresh plans the query under them, so unqualified names keep
  their meaning whatever `USE` is in effect later.
- `sources` maps each table the query read to the version it had at the last
  refresh. A source with no version is recorded as `null`.
- `refreshed_at` and `sources` are written in the same commit as the rows.

A reader refuses a `format` newer than it knows.

## Catalog hooks

Three small additions to `daft.catalog.Table`, each with a default so existing
catalogs keep working:

| Hook | Default | Lance | Memory | Iceberg (later) |
| --- | --- | --- | --- | --- |
| `properties() -> dict[str, str]` | `{}` | Schema metadata | Field on the table | Table properties |
| `version() -> str \| None` | `None` | Dataset version | `None` | Snapshot id |
| `properties=` on create and overwrite; `set_properties()` | Raises | Schema metadata | Field on the table | Table properties |

`CREATE MATERIALIZED VIEW` fails in a catalog that cannot store properties.
The existing `Catalog._create_table_as` hook gains the `properties` argument.
The Lance adapter also gains `overwrite` and `_drop_table`, which it refuses
today.

Probes against daft-lance 0.6.0 and pylance 15.0.0, on a directory namespace
on local disk, show the Lance column is workable:

| Question | Result |
| --- | --- |
| Does a plain overwrite keep schema metadata? | No. The metadata was gone after the overwrite. |
| Does an overwrite given a schema with metadata keep it, in one commit? | Yes. One new version, metadata present. |
| Does a failed overwrite (UDF raises mid-query) change the table? | No. Same version, same rows, still readable. |
| Does the dataset expose a version? | Yes, an integer that grows with each commit. |
| Can the directory namespace drop a table? | Yes. |

So a Lance refresh streams straight into an overwrite that carries the
definition, with no need to hold the result in memory. Creation still uses the
existing evaluate-then-create path, because a failed Lance create leaves a
reserved name.

## Create

1. Resolve the target with `Session::create_table_target`, as `CREATE TABLE`
   does. An existing table fails, or is skipped with `IF NOT EXISTS`.
2. Plan the query. The planner records each catalog table it resolves. A
   reference to a temporary table or session view is an error, because it will
   not exist at the next refresh.
3. Read each source's version, then run the query and create the table through
   `create_table_as` with the definition attached.

Versions are read before the scan. A source write that lands during the scan
then causes one extra refresh later, never a missed one.

## Refresh

1. Load the definition. Plan `query` in a planner whose current catalog and
   namespace are the stored ones.
2. Compare the planned schema with the table's schema. A difference is an
   error that names the columns; the view keeps its rows.
3. Read the source versions, run the query, and overwrite the table with the
   updated definition in one commit.

A failure at any step leaves the previous rows and definition in place. Readers
see the previous version until the commit.

The refreshing session must have the same catalog aliases and functions
attached as the creating one. A missing one fails planning with the usual "not
found" error. Functions are not stored; only their names are.

Two refreshes of one view at the same time each commit a full result. The
second commit wins. This is not yet probed; see [Open questions](#open-questions).

## Incremental refresh

A full rebuild re-runs every UDF over every source row. For a view that
captions or embeds rows with a model, that cost is the reason to have the view
at all. Daft's checkpoint support (`daft.CheckpointStore`, already in this
branch) removes it for the common case: the refresh skips source rows whose key
was processed before, and appends only the new rows' results.

```sql
CREATE MATERIALIZED VIEW frames_captioned
WITH (incremental_key = 'frame_id')
AS SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected;
```

`incremental_key` names a source column that identifies a row. It is a Daft
option; LanceDB has no equivalent because its server chooses the refresh mode.
With it set, a refresh:

1. Reads the one source table with `checkpoint=CheckpointConfig(store, on=key)`.
   The store lives under a session setting for the checkpoint root, in a path
   derived from the view's name and its rebuild count.
2. Appends the result to the view with an `IdempotentCommit`. The idempotence
   key is the view name plus the source version, so a retried refresh does not
   append twice.
3. Updates `refreshed_at` and `sources` in the definition.

`REFRESH MATERIALIZED VIEW name FULL` rebuilds by overwrite and starts a new
store, as LanceDB's `full` option does.

The checkpoint code sets the limits. They are checked at `CREATE`, and a view
that does not qualify is rejected with the reason, not silently rebuilt:

| Limit | Consequence |
| --- | --- |
| Ray runner only today. The native runner rejects `checkpoint=`. | Lifted in this work; see [Native runner](#native-runner). |
| Map-only plans: project, filter, explode, UDF. Aggregate, sort, distinct, join, window, limit and sample are rejected. | See [Beyond map-only plans](#beyond-map-only-plans). |
| One source table, with a key column. | The definition reads exactly one table. |
| Keys are recorded before the `WHERE` clause runs. | A row filtered out once is never revisited. Accepted: write the view without a predicate on a column that changes, and filter in a view above it or at read time. |
| First write wins. It is not an upsert. | A source row that changes keeps its old result. A deleted source row stays in the view. |
| The store needs read-after-write consistency and one path per view. | The checkpoint root is required configuration. |
| Lance checkpoint writes support append only. | Fits: an incremental refresh is an append. |

So incremental refresh suits append-only sources, which is the usual shape for
model outputs over new rows. A source with updates or deletes needs a periodic
`FULL` refresh, or no `incremental_key`.

The table reader needs one addition: the planner must pass the checkpoint to
the source's scan. `LanceTable.read` already forwards options to `read_lance`,
which accepts `checkpoint=`.

Existing evidence, from the earlier SQL pull request: Lance appends with a
checkpoint store recovered staged fragments and stayed idempotent on retry, on
local CPU Ray 2.62, through the Python API. Nothing has run it through SQL or
a view.

### Native runner

The gate is ours to remove. Most of the mechanism already runs in the local
engine, because Ray workers execute it: the operator that stages keys, the
node that seals them per input, and the sink integration all live in
`daft-local-execution`. Two things are Ray-only:

- `daft.io._checkpoint.attach_checkpoint` raises on the native runner.
- The key filter is an anti-join strategy backed by Ray actors.
  `daft-local-plan` returns "only supported on the Ray runner" for it.

On the native runner the key filter becomes an ordinary hash anti-join with
null-equals-null matching, against the stored keys. The size is small to
medium. The risk is in the commit path, which has only ever run under Ray, so
the estimate holds only once a native refresh has appended and sealed for
real.

### Beyond map-only plans

Checkpoints track which source rows were read. That gives a correct result
only when each output row comes from one source row. For other operators
"process the new rows and append" is the wrong answer, so each needs its own
refresh plan. Estimates come from reading the code, not from trying it.

The local engine (`daft-local-execution`) already supplies much of what those
plans need:

- **Per-input sealing through every operator.** Aggregate, grouped aggregate,
  sort, top-N, dedup, window and both sides of a join keep their state per
  input, finish that input when it is flushed, and pass the flush on. The write
  sink seals a checkpoint per input after staging its output. The map-only
  rule is one optimizer rule, `rewrite_checkpoint_source.rs`. It exists for the
  distributed case, where a shuffle moves rows between tasks.
- **A native refresh is a single input.** Keys are therefore sealed once, after
  the whole result is written. That is the end-of-run sealing the larger
  operators need, with no change to the checkpoint lifecycle.
- **The operators themselves.** Hash join, anti join, dedup and grouped
  aggregate are there to build a refresh plan from.
- **Mergeable aggregates.** `daft-local-plan/src/agg.rs` splits an aggregation
  into a partial stage, a merge stage and a final projection. It covers sum,
  count, min, max, mean, stddev, count distinct and approximate sketches.

It does not supply state between runs. Operator state lives in memory for one
input. A refresh has to read the previous result back in as a second input.
It also has no retraction, so updated and deleted source rows stay out of
reach. And checkpointed commits are append-only in the Lance sink, which lives
in the separate daft-lance package.

| Operator | Refresh plan | Native runner | Ray runner |
| --- | --- | --- | --- |
| Top-level `ORDER BY` | Drop the sort. A stored table has no order. | Small | Small |
| Join, other side small enough to broadcast | New rows joined to the whole other table, appended. | Small: relax the rule | Medium |
| Join between two large tables | The same. | Small to medium | Large: a shuffle breaks per-input sealing |
| `DISTINCT` | Dedup the new rows, anti-join against the view, append. | Medium | Large |
| `GROUP BY`, mergeable aggregates | Partial-aggregate the new rows, merge with stored partial state, overwrite. Needs a state table and a checkpointed overwrite commit in the Lance sink. | Large | Very large |
| `GROUP BY`, other aggregates (median, exact percentiles) | Full rebuild. | Not planned | Not planned |
| Window functions | Recompute the partitions the new rows touch and replace them. Nothing in the engine splits a window into mergeable parts. | Very large | Very large |
| `LIMIT`, top-N | Merge new rows with stored rows and overwrite. Needs the checkpointed overwrite commit. | Medium, little use | Medium, little use |

The Ray column was not re-examined against `daft-distributed`.

A join is also insert-only on both sides: a row that finds no match is marked
read and is not retried when its match arrives later.

Stacking views covers most of this without new machinery. Put the model in a
map-only incremental view. Put the join or aggregate in a second view that
rebuilds in full. The full rebuild is cheap because it calls no model:

```sql
CREATE MATERIALIZED VIEW frame_captions WITH (incremental_key = 'frame_id')
AS SELECT frame_id, video_id, caption(jpeg) AS caption FROM frames;

CREATE MATERIALIZED VIEW captions_per_video
AS SELECT video_id, count(*) AS n FROM frame_captions GROUP BY video_id;
```

It works in the other order too. When the model needs the joined row, the
lower view is the join, rebuilt in full, and the upper view is incremental
over it.

So the first cut supports map-only incremental views and stacking, with views
refreshed in dependency order. Joins on the native runner are the first
extension, since they are one rule relaxed. `DISTINCT` follows. Incremental
`GROUP BY` waits on the checkpointed overwrite commit.

## Auto refresh

The settings match LanceDB's. `auto_refresh_enabled` turns scheduled refresh
on. `auto_refresh_interval_seconds` is the minimum delay between refreshes.
Initial population always happens. `ALTER MATERIALIZED VIEW ... SET` changes a
setting immediately and does not itself refresh.

A view is due when all of these hold:

- auto refresh is enabled,
- the interval has passed since `refreshed_at`,
- a source's version differs from the recorded one, or a source has no version.

A view over memory tables or plain files therefore refreshes every interval,
because nothing says whether its input changed. Lance and Iceberg sources skip
refreshes that would produce the same rows.

Daft has no server to run the check. The proposal is one call that refreshes
whatever is due:

```python
results = session.refresh_materialized_views(due_only=True)
```

Run it from a scheduler that already exists, such as a Dagster schedule or
cron. The call lists the views in the current catalog, applies the rule above
and refreshes the due ones in dependency order, a view after the views it
reads. It returns one result per view: refreshed,
skipped with the reason, or failed with the error. One failure does not stop
the others.

A check that skips writes nothing, so checking often is cheap: it reads one
definition and one version per source.

Alternatives considered:

- A background thread in the session. It stops when the process does and
  competes with the user's queries. It can be added later as a loop around the
  same call.
- Refresh on read. A query against a stale view would stall for the length of
  a refresh, without warning.

## Python API

Thin wrappers over the statements, named after LanceDB's:

```python
view = session.create_materialized_view(
    "frames_captioned",
    query="SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected",
    auto_refresh_enabled=True,
    auto_refresh_interval_seconds=300,
)
view.table          # the daft.Table
view.definition     # query and settings
view.refresh()

session.open_materialized_view("frames_captioned")
session.list_materialized_views()
session.drop_materialized_view("frames_captioned")
```

## Where the code goes

| Area | Change |
| --- | --- |
| `src/daft-sql` (`planner.rs`, `statement.rs`, `exec.rs`) | New statements, source recording, create and refresh execution |
| `src/daft-session` | Planning under a stored catalog and namespace; drop |
| `src/daft-catalog` | `properties` and `version` on `Table`; memory catalog support |
| `daft/catalog/__init__.py`, `daft/catalog/__lance.py` | The hooks; Lance overwrite and drop |
| `daft/session.py` | Python API and `refresh_materialized_views` |
| `docs/sql/statements/` | User documentation |

`daft/sql` in Python is the `read_sql` connector and is not touched.

## Delivery

1. **Manual views.** Create, refresh, drop, show, the Python handle, memory
   and Lance. Writes to a view are refused.
2. **Incremental refresh.** `incremental_key`, the checkpoint root setting,
   `REFRESH ... FULL`, the native runner, and views over views refreshed in
   dependency order. Lance first.
3. **Auto refresh.** Source versions, the two settings, `ALTER`, and
   `refresh_materialized_views`.

Incremental refresh comes before auto refresh. Without it, every pipeline that
needs model outputs kept current builds its own partial version of it.

Each step is one pull request against `ray-udf-dispatch`.

## Verification

Tests use real components: the memory catalog, and a Lance directory namespace
on local disk read back through PyLance. Each step is checked on the native
runner and on local Ray. The cases that matter most:

- a refresh whose UDF fails leaves the rows, definition and version unchanged;
- a refresh in a session with a different `USE` reads the same sources;
- an unchanged Lance source is skipped, and a changed one is refreshed;
- `INSERT`, `DROP TABLE` and `CREATE TABLE` refuse a view's name;
- an incremental refresh calls the UDF only for new source rows, and a retry
  after a failure appends nothing twice.

These are local component checks. Hosted execution, remote object storage and
GPU UDFs in a view stay unverified until they are run there.

## Open questions

1. **Who triggers auto refresh.** The proposal is an external scheduler
   calling one function. Needing it to run with no scheduler changes step 2.
2. **Native commit path.** Checkpointed appends have only run under Ray.
   Step 2 starts with a native refresh that appends and seals.
3. **Concurrent refreshes.** Whether two Lance overwrites conflict or the
   last one wins needs a probe before step 1 ships.
4. **Catalog aliases.** A definition written under alias `home` cannot be
   refreshed by a session that attached the same catalog as `store`.

## Later

- Broadcast joins in incremental views, then the larger operators in
  [Beyond map-only plans](#beyond-map-only-plans).
- Incremental refresh that handles updated and deleted source rows.
- Iceberg, using table properties and snapshot ids.
- `WITH NO DATA` and `OR REPLACE`.
