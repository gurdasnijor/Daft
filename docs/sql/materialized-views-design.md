# Design: materialized views in Daft SQL

[Materialized Views](statements/materialized_view.md) documents the SQL and Python API.
This design covers manual rebuilds, native incremental refresh on local and S3-backed Lance
directories and externally triggered scheduled refresh.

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

- Incremental refresh of aggregates, windows, updated rows and deleted
  rows. Those views rebuild in full. See
  [Views that are not map-only](#views-that-are-not-map-only).
- The Ray runner. The target is the native runner.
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
| `DROP MATERIALIZED VIEW [IF EXISTS] name` | Parses | Drop only tables marked as materialized views |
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
  "sources": {"home.video.frames": "17"},
  "generation": "0b6f0e7c"
}
```

- `query` is the parsed query printed back by sqlparser, so it is stable and
  free of comments. Names stay as written.
- `catalog` and `namespace` are the session's current catalog and namespace at
  creation. Refresh plans the query under them, so unqualified names keep
  their meaning whatever `USE` is in effect later.
- `sources` maps each table the query read to the version it had at the last
  refresh. A source with no version is recorded as `null`.
- A rebuild stores the definition with the rows in schema metadata. An
  incremental append commits its definition as a transaction property.
  `ALTER` changes settings in the schema and leaves the row position in
  the last data transaction. The catalog reads the two together.
- Incremental definitions use format 2. In addition to `incremental_key`,
  `source_snapshot` identifies the source transaction at the pinned version.
- `generation` is a random id that changes on create and on every rebuild. A
  rebuild replaces every row, so a reader that follows the view's changes must
  start over. Incremental appends and settings changes keep the generation.

A reader refuses a `format` newer than it knows.

## Catalog hooks

Three small additions to `daft.catalog.Table`, each with a default so existing
catalogs keep working:

| Hook | Default | Lance | Memory | Iceberg (later) |
| --- | --- | --- | --- | --- |
| `properties() -> dict[str, str]` | `{}` | Schema metadata plus transaction progress | Field on the table | Table properties |
| `version() -> str \| None` | `None` | Dataset version | `None` | Snapshot id |
| `_replace(df, properties)`: rows and properties in one commit | Raises | Overwrite with schema metadata | Field on the table | Table properties |

`CREATE MATERIALIZED VIEW` fails in a catalog that cannot store properties.
The existing `Catalog._create_table_as` hook gains the `properties` argument.
The Lance adapter also gains `_drop_table`. A plain `overwrite` of a Lance
table stays refused; it would drop the metadata.

Probes against daft-lance 0.6.0 and pylance 15.0.0, on a directory namespace
on local disk, show the Lance column is workable:

| Question | Result |
| --- | --- |
| Does a plain overwrite keep schema metadata? | No. The metadata was gone after the overwrite. |
| Does an overwrite given a schema with metadata keep it, in one commit? | Yes. One new version, metadata present. |
| Does a failed overwrite (UDF raises mid-query) change the table? | No. Same version, same rows, still readable. |
| Does the dataset expose a version? | Yes, an integer that grows with each commit. |
| What happens to two overlapping overwrites? | The first to commit wins. The other fails with a retryable `CommitConflictError`. Six of six rounds; the table always held one complete result with its own metadata. |
| Is any schema safe to pass to the overwrite? | Not on PyPI 0.6.0. A schema that changes a string column from `large_string` to `string` wrote empty strings, with no error. The DataFrame's own Arrow schema plus metadata wrote the right values. On the daft-lance fork branch that [gurdasnijor/Daft#4](https://github.com/gurdasnijor/Daft/pull/4) follows, both wrote the right values. |
| Can the directory namespace drop a table? | Yes. |

A regular Lance refresh streams straight into an overwrite that carries the
definition, with no need to hold the result in memory. The schema passed to
that overwrite is always the result's own Arrow schema with the definition
added as metadata, never one built by hand. Creation still uses the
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

The version of every source is read before its scan is planned, so a write
that lands in between causes one extra refresh later, never a missed one.
Incremental views pin the scan to the recorded version with `read_lance(version=)` or a version range.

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

Two rebuilds of one Lance view at the same time cannot both commit. The first
wins and the other fails with a retryable conflict, leaving one complete
result. The loser reports the conflict; it does not retry, because the view
was just refreshed.

A definition names catalogs by their session alias. A view written under alias
`home` cannot be refreshed by a session that attached the same catalog as
`store`.

## Incremental refresh

> **Superseded in part.** This section describes the first design, which kept
> the keys a view had processed in a Daft checkpoint store under
> `.daft-checkpoints/<generation>`. That store is no longer used. A refresh now
> reads the rows Lance reports as added since the source version the view last
> read (the source must have stable row IDs), and adds them to the view with
> `merge_insert` on the view's Lance primary key, in one commit that also
> records the new source version. See
> [the statement reference](statements/materialized_view.md#incremental-refresh-on-lance-tables)
> for the behaviour and [the audit](https://github.com/gurdasnijor/Daft/pull/18) for the
> measurements behind the change. The text below is kept for its reasoning.
>
> **Added since.** A refresh has a second route for when no table can report
> the rows added to it: a join, a table of another catalog or without stable
> row IDs, or a source that was rebuilt, deleted from or created again. The
> query reads its sources in full, and an anti-join on the key, placed directly
> above the scan of the table the key is read from, leaves out the keys the
> view holds before any function runs. Daft's checkpoints skip processed keys
> at the source the same way (`rewrite_checkpoint_source.rs`). The key has to
> be a column of a table, selected unchanged, and through an outer join it has
> to come from the side whose rows the join keeps. A view on this route only
> adds rows: a row deleted or changed in a source stays as it was computed.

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

`incremental_key` identifies inputs to a single map-only query. The planner
binds the source to the recorded version. Create and FULL collect a baseline
and seal the keys in a private store under `.daft-checkpoints/<generation>`
under the Lance catalog root. They publish that generation only with a
successful write. A failed rebuild leaves the old generation usable.

Only append-only sources qualify. The key must uniquely identify an immutable
input. Keys are staged before predicates run. A filter that removes all new
rows still advances the source position, with no new data fragments.
Aggregates, windows, joins and limits are rejected at creation.

### Baseline and commit identity

An [upstream review](https://github.com/gurdasnijor/paseo-stack/blob/21f92291c84011b8a2738ef59fc88b9e5a0984c6/docs/reviews/daft-upstream-2026-12-29/README.md) ran the pieces this section depends on and found two
ways to duplicate rows. Both are design errors in an earlier draft of this
document, and the rules below replace it.

| What the review ran | Result |
| --- | --- |
| A table held outputs 1 and 2. A checkpointed read of the whole source 1, 2, 3 with a new store appended to it. | 1, 1, 2, 2, 3. A retry kept the duplicates. |
| A version-range read of new rows was appended, then the same range was replayed. | The row was appended twice. |

Four rules follow.

1. **Generation.** Every `CREATE` and every `FULL` rebuild gives the view a new
   random generation id, stored in the definition. The checkpoint store path
   and the commit key use the generation, never the view's name. A view dropped
   and created again under the same name shares nothing with the old one.
2. **Baseline.** The first population and a `FULL` rebuild must leave the
   generation's store holding the key of every source row they read. Filling
   the view with a plain `CREATE TABLE AS` and checkpointing afterwards is the
   first failure above.
3. **Commit identity.** The generation and pinned source transaction UUID
   identify a logical append. The commit includes the definition and sealed
   checkpoint IDs. Recovery reconciles those IDs before publishing a later
   range. The store must survive with the view.
4. **History.** An update, delete, rebuild or changed source identity stops
   the refresh. The caller must choose whether to rebuild with `FULL`.
   A scheduling change, index creation or compaction can pass through without re-evaluating existing rows. Lance [defines a rewrite as preserving row data](https://github.com/lance-format/lance/blob/v15.0.0/protos/transaction/transaction.proto#L96-L110). PyLance 15 [can return a generic operation for a fragment reservation](https://github.com/lance-format/lance/blob/v15.0.0/python/src/transaction.rs#L1220-L1226). Accept a reservation only if the following operation is a rewrite and both the schema and ordered fragment metadata remain identical across the reservation. A concurrent append can advance the table after the compaction plan reads its input.

### Version-range reads

[daft-lance#1](https://github.com/gurdasnijor/daft-lance/pull/1) reads net
changes between pinned versions. The view checks transaction history before
using it. A net delta alone can hide a delete or report retained rows as new
after a rebuild. A source without stable row IDs uses the pinned snapshot
instead. Both paths use the native checkpoint key filter.
[daft-lance#2](https://github.com/gurdasnijor/daft-lance/pull/2) honors
stable IDs at view creation and carries progress with the append.

### Native runner

[Daft#6](https://github.com/gurdasnijor/Daft/pull/6) filters keys by local
hash anti-join. [Daft#9](https://github.com/gurdasnijor/Daft/pull/9) waits
for all tasks to succeed before sealing a checkpoint. Previously, a late
UDF failure could seal partial results when its channel closed.
A failure can still repeat an external call made before sealing.

### Views that are not map-only

They rebuild in full. A view has one of two refresh modes:

| Mode | When | Refresh |
| --- | --- | --- |
| Incremental | `incremental_key` is set, and the query maps the rows of its tables, joined or not | Add results for the keys the view does not hold |
| Rebuild | Everything else Daft can plan, including `GROUP BY` and windows | Run the whole query and overwrite |

LanceDB's open-source module draws the same line, more tightly. Read at commit
`6f56438`, `rust/lancedb/src/materialized_view`:

- A view reads one table. The accepted shape is `SELECT ... FROM table
  [, function() | UNNEST()] [WHERE] [GROUP BY] [LIMIT]`. Anything else, joins
  included, is refused when the definition is parsed.
- Every refresh is a full rebuild. `RefreshMode` has one variant, `Rebuild`.
  `GROUP BY` views are "recomputed in full whenever the source changes".
- A refresh reads the source at one version and replaces every fragment of the
  view in one commit. A concurrent refresh fails.
- Where two shapes do not combine, its error tells the user to "group in one
  view and expand in a view over it".

Joins and server-chosen refresh modes belong to LanceDB Enterprise and are not
in the repository. The module itself cannot be reused here: it is Rust on
DataFusion and the Lance crate, sits behind a feature flag that published
packages leave off, and cannot call a Daft UDF. What this design takes from it
is the scope and three behaviours: refuse what cannot be maintained, read the
source at one version, and stack views in place of combining shapes.

Stacking is how a join or aggregate gets cheap refreshes. Put the model in a
map-only incremental view. Put the join or aggregate in a second view that
rebuilds in full. The rebuild is cheap because it calls no model:

```sql
CREATE MATERIALIZED VIEW frame_captions WITH (incremental_key = 'frame_id')
AS SELECT frame_id, video_id, caption(jpeg) AS caption FROM frames;

CREATE MATERIALIZED VIEW captions_per_video
AS SELECT video_id, count(*) AS n FROM frame_captions GROUP BY video_id;
```

It works in the other order too. When the model needs a row that a window or
aggregate produced, the lower view computes it, rebuilt in full, and the upper
view is incremental over it. A rebuild is not an append, so the upper view
finds its rows by the keys it does not hold. A join needs no lower view: it
can be written in the incremental view itself. `refresh_materialized_views`
refreshes a view after the views it reads.

Incremental refresh for the other operators is not planned. If stacking
proves too costly for a real workload, the local engine makes some of them
cheaper than they look. It already seals checkpoints per input through joins,
aggregates and dedup, a native run is a single input, and
`daft-local-plan/src/agg.rs` splits aggregations into mergeable stages. Sizes,
from reading the code:

| Operator | Size on the native runner |
| --- | --- |
| Join | Built: the keys the view holds are left out at the table the key is read from |
| `DISTINCT` | Medium |
| `GROUP BY` with mergeable aggregates | Large: a state table and a checkpointed overwrite in daft-lance |
| Window functions | Very large |

## Auto refresh

The settings match LanceDB's. `auto_refresh_enabled` turns scheduled refresh
on. `auto_refresh_interval_seconds` is the minimum delay between refreshes.
Initial population always happens. `ALTER MATERIALIZED VIEW ... SET` changes a
setting immediately and does not itself refresh.

A view is due when all of these hold:

- auto refresh is enabled,
- the interval has passed since `refreshed_at`,
- a source's version differs from the recorded one, or a source has no version.

A view over a memory table refreshes every interval. A Lance source at the
same version can be skipped. An incremental view also compares the source
transaction it recorded, with one read of the source's history.

Call this from your scheduler to refresh the views that are due.

```python
results = session.refresh_materialized_views(due_only=True)
```

Run it from a scheduler that already exists, such as a Dagster schedule or
cron. The call lists the views in the current catalog, applies the rule above
and refreshes the due ones in dependency order, a view after the views it
reads. It returns a status for each view. Failed dependencies block their
descendants, independent views continue and cycles are reported. A skipped
check writes nothing. A view is planned only when a source has moved, so a
pass validates a view only then: a function missing from the scheduler's
session, a temporary table shadowing a source or missing checkpoints is
reported as `failed` at the first pass after new data, and as `skipped` before.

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

## Implementation history

[Daft#7](https://github.com/gurdasnijor/Daft/pull/7) introduced manual
materialized views for Lance and memory. [Daft#8](https://github.com/gurdasnijor/Daft/pull/8)
added native incremental refresh. Both changes are on the fork’s [main branch](https://github.com/gurdasnijor/Daft/tree/main).

## Scheduled refresh as built

Implements [Auto refresh](#auto-refresh) with an external scheduler calling
`session.refresh_materialized_views()`. Differences from that section:

- `ALTER MATERIALIZED VIEW ... SET` goes through a new table hook,
  `_set_properties(properties, expected_version)`, which writes properties
  without touching rows. `ALTER` passes the version it read the definition at.
  The Lance adapter refuses the write if the dataset has moved on from it, and
  commits with `update_schema_metadata`, one new version with the same
  fragments.
- `ALTER` edits the stored JSON and changes only the two settings, so fields
  written by a newer build are kept.
- A pass loads each table in the catalog once. The due check compares the
  versions those tables hold with the versions the view recorded, and plans
  the view's query only when a source has moved, is not in the current
  catalog, or has no version. Planning needs the view's functions attached,
  as a refresh does. A Lance table keeps the dataset it opened, as Daft's
  other catalog tables keep the table they loaded, and moves it forward after
  its own writes.
- With no `auto_refresh_interval_seconds`, the interval is zero.
- Results carry the wall time of each view's check and refresh.
- `refresh_materialized_views(due_only=False)` refreshes every view.

Probes on pylance 15.0.0, local disk:

| Question | Result |
| --- | --- |
| What does a metadata-only commit change? | One new version, same fragment, same rows. |
| A refresh commits between `ALTER` opening the dataset and its commit | The commit fails: "UpdateConfig transaction is incompatible with concurrent transaction Overwrite". The refresh's rows and definition stay. |
| An append commits in that window | Lance can rebase a metadata commit over an append. Incremental refresh and ALTER share an advisory lock on local filesystems. S3 requires one writer per view. |

The memory catalog has no versions, so `ALTER` racing a refresh in another
thread is not detected there.

Wall time of a refresh against a remote object store (Cloudflare R2, one
machine, native runner, a function that sleeps one second per row; `va` reads a
table and `vc` reads `va`). The script and its output are in
[`benchmarking/lance_refresh_requests`](../../benchmarking/lance_refresh_requests/README.md).

| Step | Each method opened the table | One open per table, versions compared before planning |
| --- | ---: | ---: |
| `REFRESH va`, nothing new | 5.3 s | 1.7 s |
| `REFRESH va; REFRESH vc`, nothing new | 10.8 s | 3.5 s |
| Scheduled pass over both, nothing new | 11.7 s | 2.7 s |
| `REFRESH va`, three new rows | 12.1 s | 9.0 s |
| Scheduled pass over both, three new rows each | 24.7 s | 17.6 s |

A refresh that adds rows still spends about six seconds on storage requests
beyond its function calls. Most of the remaining requests are the Lance
connector opening the source more than once. That is not addressed here.

## Verification

Tests use real components on the native runner: the memory catalog, and a
Lance directory namespace on local disk read back through PyLance. The cases
that matter most:

- a refresh whose UDF fails leaves the rows, definition and version unchanged;
- a refresh in a session with a different `USE` reads the same sources;
- an unchanged Lance source is skipped, and a changed one is refreshed;
- string columns read back with their values after a refresh;
- of two overlapping rebuilds, one commits and one reports a conflict;
- `INSERT`, `DROP TABLE` and `CREATE TABLE` refuse a view's name;
- an incremental refresh calls the UDF only for new source rows, and a retry
  after a failure appends nothing twice;
- the first incremental refresh after `CREATE`, and after `FULL`, appends no
  row the view already holds;
- a second process retrying the same version range appends nothing;
- a refresh interrupted after publication can reconcile the committed checkpoint IDs without appending the rows twice;
- a view dropped and created again under the same name starts from nothing;
- a source row updated or deleted since the last refresh fails the refresh.

These are local component checks. Hosted execution, remote object storage and
GPU UDFs in a view stay unverified until they are run there.

## Operational limits

Use one Lance directory catalog. Local POSIX writers share an advisory
lock. On S3-compatible storage, serialize every writer to a view externally. Keep the checkpoint root and transaction history. Clean up abandoned
generations only after confirming no readers or writers reference them.
Concurrent object-store writers are unsupported.
The [SQL and UDF fixes](https://github.com/gurdasnijor/Daft/pull/5) and
[connector fixes](https://github.com/gurdasnijor/daft-lance/pull/2) are
required for the combined implementation.

## Later

- Incremental joins, if stacking proves too costly. See
  [Views that are not map-only](#views-that-are-not-map-only).
- Incremental refresh that handles updated and deleted source rows.
- Iceberg, using table properties and snapshot ids.
- `WITH NO DATA` and `OR REPLACE`.
