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
- Changing a view's columns or key in place. Create a view under a new name
  and move readers, as LanceDB advises. The query alone can be replaced: see
  [Replacing a view's query](#replacing-a-views-query).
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
| `ALTER MATERIALIZED VIEW name AS query` | Does not parse | Recognize in our statement splitter |

`SQLPlanner::parse_statements` already tokenizes a script and splits it before
calling sqlparser. The statements sqlparser lacks are matched there, on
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

A full rebuild re-runs every UDF over every source row. For a view that
captions or embeds rows with a model, that cost is the reason to have the view
at all. An incremental view computes each key once: a refresh evaluates the
query for the keys the view does not hold and adds their results to the view.

```sql
CREATE MATERIALIZED VIEW frames_captioned
WITH (incremental_key = 'frame_id')
AS SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected;
```

The query maps the rows of its tables, joined or not. Aggregates, windows,
ordering, limits and subqueries are rejected at creation. The view is in a
Lance catalog.

A refresh finds the rows to add by one of two routes, chosen each time it
runs:

| Route | When | Reads |
| --- | --- | --- |
| Rows added to one table | The view maps one table of its own catalog, that table has stable row IDs, and only appends have happened to it since the last refresh | The rows Lance reports as added since the version the view last read |
| Keys the view does not hold | Everything else: a join, a table of another catalog or without stable row IDs, or a source that was rebuilt, updated, deleted from or created again | The sources in full, without the keys the view holds |

The first route costs a read of the new rows only. The second reads every
source row and the view's key column, and calls functions only for the new
keys.

### Where the progress lives

The view is the only state. Three Lance features carry it, and Daft adds no
store of its own:

| Need | Lance feature | Used how |
| --- | --- | --- |
| Which source rows are new | [Stable row IDs](https://lance.org/format/table/row_id_lineage/) and the changes between two versions | The view records the source version it last read. A refresh reads the rows added between that version and the pinned one with daft-lance's `read_lance_changes`. |
| One row per key, and one winner when two refreshes overlap | The [unenforced primary key](https://lance.org/format/table/#unenforced-primary-key) and `merge_insert` | `incremental_key` is declared as the view table's primary key. A refresh inserts rows whose key the view does not hold. Lance refuses the commit when another writer inserted one of those keys first. |
| Rows and progress change together | Transaction properties | The `merge_insert` commit carries the new definition, with the new source version, as a transaction property. There is no second write. |

Every table the catalog creates has stable row IDs, because Lance enables them
only when a table is created. A source without them is read by the second
route, which needs none of this from the source: the keys in the view are the
progress.

### What a refresh does

1. Compare each source's version with the one the view recorded. If none has
   moved, stop. Nothing is planned or written.
2. For a view over one table of its own catalog, pin the source version and
   read the source's transaction at that version. Check each source commit
   since the recorded version. An append, or the insert-only commit another
   incremental view publishes, adds rows. An index, a compaction or a settings
   change keeps them. Anything else (an update, a delete, a rebuild, or a
   table created again under the same name) means the table cannot say which
   rows were added. A net change between two versions can hide a delete or
   report a rebuild as inserts, so the history is read commit by commit.
3. Choose the rows. When the table can say which rows were added, the query
   reads those. Otherwise the query reads its sources in full, with the keys
   the view holds left out. See [Keys the view does not hold](#keys-the-view-does-not-hold).
4. Evaluate the query.
5. Stage the results with `merge_insert` on the key and commit them with the
   new definition. A conflict is reported as "Concurrent refresh changed the
   view" and nothing is added. When the source's version moved without adding
   rows, after a compaction, an index or a settings change, this commit has
   no rows and only records the new source version, so that later refreshes
   do not read the same history again.

Creating the view and `REFRESH ... FULL` evaluate the whole source and replace
the view in one overwrite, as a regular view does. Each starts a new
`generation`. An incremental commit must carry the generation of the rebuild it
follows, which is how the catalog tells a refresh's commit from a write made
by something else.

### Keys the view does not hold

The second route puts an anti-join on the key directly above the scan of the
table the key is read from, with the view's key column on the other side.
Everything above the scan, the join and the functions included, then sees only
rows whose key the view does not hold. Daft's checkpoints skip processed keys
at the source the same way (`rewrite_checkpoint_source.rs`).

The planner finds that table by following the key column down through the
query. It passes through a projection that selects or renames the column, a
filter, an alias and a join. Through a join it follows the side the column
comes from, and through an outer join that has to be the side whose rows the
join keeps, since the other side's keys can be null. A materialized view read
by the query counts as a table, so a key that the view below computes is a
column of a table for the view above.

A key that is computed, such as `hash(path) AS id`, cannot be followed to a
scan. A view with one is limited to the first route. Creating it over a join
is refused, and when its source is no longer append-only its refresh fails
and asks for `REFRESH ... FULL`.

The optimizer could not be left to place the anti-join. Written at the top of
the query it stays above the functions: `PushDownAntiSemiJoin` moves an
anti-join through plain projections, filters and one side of an inner join,
and stops at a projection that calls a function.

### Consequences

- **A refresh is all or nothing.** A UDF that raises, or a process that stops
  before the commit, leaves the view and its progress unchanged. The next
  refresh evaluates the same rows again, including the ones whose calls had
  succeeded. Measured on local disk: three new rows, one call raising, and the
  retry made three calls. LanceDB documents the same behaviour for its views.
  A function whose failures should not cost the others uses Daft's
  `on_error="ignore"`, and its failed rows are stored as nulls.
- **A key is a unit of work.** The rows of a new key are added together, and
  none are added for a key the view holds. A join that matches a new key
  twice, or a function that returns several rows for it, stores all of them.
  Creation and `FULL` store every row the query yields. On the first route a
  later source row whose key the view holds is evaluated and then left out,
  so it costs a call; on the second it is left out before any call.
- **The view only adds.** A source row that is deleted or changed stays in
  the view as it was computed, on either route. `FULL` recomputes everything.
- **A result the query drops is retried on one route only.** With `WHERE
  result IS NOT NULL` over a function that returns null when it fails, the
  key has no row in the view. The second route calls the function for it
  again at the next refresh after a source changes. The first does not,
  because the source row is no longer new.
- **Views stack.** An incremental view can read another incremental view by
  the first route, because the lower view's refresh commit only adds rows.
  After `FULL` on the lower view, or over a regular view that rebuilds, the
  upper view takes the second route and calls its functions for new keys
  only.
- **Compaction is the connector's.** A refresh adds a fragment, and
  `merge_insert` reads the view's key column. `daft_lance.compact_files`
  compacts a source or a view, and a refresh carries across it. Measured on
  local disk: six fragments became one on a source, a view with a blob column
  and a view stacked on it; the next refresh evaluated only the new row.
  Nothing calls it automatically.
- **A refresh with nothing to add does not conflict with another.** Lance
  refuses the second commit only when both add the same key. When both commit
  and the one that read the older source version commits last, the next
  refresh evaluates the rows between the two versions again and adds none
  twice. Measured with PyLance alone, not under two Daft processes.

### What was measured

On a local S3 server and local disk, with tables of a few rows. The scripts
and outputs are in [the audit](https://github.com/gurdasnijor/Daft/pull/18).

| Question | First design | This design |
| --- | --- | --- |
| Two processes refresh one view on S3, ten trials | Rows duplicated in ten | Duplicated in none; one refresh loses with the conflict error |
| Storage requests for a one-row refresh, round 1 and round 40 | 148 and 2,643 | 91 and 130 |
| Storage requests for a pass with nothing new, round 1 and round 40 | 68 and 185 | 61 and 61 |
| Objects kept outside the view after 40 refreshes | 942 | 0 |

The request count of a refresh still rises by about one per refresh, because
`merge_insert` reads the key column of one more fragment; compaction bounds
it.

One run on Cloudflare R2 on build `8dd684b2b`, from one machine, one process
at a time, with 1 MB blobs and tables of at most eight rows, gave the right
rows at every step:
a source LanceDB created, a view with a blob column, a view stacked on it, a
failing call, the retry, a second process, `ALTER`, the scheduled pass and
compaction. It was slow. A request took 80 to 100 ms there, and a refresh
makes its requests one after another. On that build a refresh of one view
with nothing new made 53 of them, and two thirds were namespace lookups
rather than reads of table data. Later builds open each table once and
compare versions before planning; their times are under
[Scheduled refresh as built](#scheduled-refresh-as-built).

| Statement on R2, build `8dd684b2b` | Wall time |
| --- | ---: |
| `CREATE MATERIALIZED VIEW` over an empty source | 7 s |
| `REFRESH` of one view with nothing new | 5 s, and 10 s right after compaction |
| `REFRESH` of one view with two new rows | 9 s |

Two processes at once, large tables and real model functions have not run on
an object store.

LanceDB's own refresh keeps two refreshers apart with the same Lance conflict
check, using a constant in the commit's inserted-rows filter instead of a key
on the data, so its views need no key column. PyLance 15 documents that filter
as read-only, which is why this design uses the primary key. Its binding does
accept one built by hand, and that path is being weighed as the way to drop
`incremental_key`.

### The first design

The first design kept the keys a view had processed in a Daft checkpoint store
under `.daft-checkpoints/<generation>` and appended with an idempotent commit.
It was replaced for three reasons, all measured in the audit. Two processes on
S3 could both append the same rows, because nothing outside a local file lock
kept them apart. The cost of a refresh grew with the number of refreshes. And
the store was a second place for progress to live, which had to survive and be
reconciled with the view. Daft's checkpoint documentation says as much: at
most one process may commit to a store. A view from that design has no primary
key, and its next refresh asks for `FULL` once.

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

Stacking is how an aggregate gets cheap refreshes. Put the model in an
incremental view. Put the aggregate in a second view that rebuilds in full.
The rebuild is cheap because it calls no model:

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
cheaper than they look: a native run is a single input, and
`daft-local-plan/src/agg.rs` splits aggregations into mergeable stages. Sizes,
from reading the code, estimated before the first design was replaced:

| Operator | Size on the native runner |
| --- | --- |
| Join | Built: the keys the view holds are left out at the table the key is read from |
| `DISTINCT` | Medium |
| `GROUP BY` with mergeable aggregates | Large: a state table and an overwrite that commits with the progress |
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
added native incremental refresh on a checkpoint store.
[Daft#19](https://github.com/gurdasnijor/Daft/pull/19) replaced the store with
Lance row changes and a primary key. [Daft#24](https://github.com/gurdasnijor/Daft/pull/24)
made the scheduled pass refresh views that do not read each other at the
same time.
[Daft#30](https://github.com/gurdasnijor/Daft/pull/30) added refresh by the
keys a view does not hold. All are on the fork’s [main branch](https://github.com/gurdasnijor/Daft/tree/main).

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
- a second process refreshing the same version range adds nothing;
- a refresh interrupted before its commit changes nothing, and the next one
  adds the rows;
- a view over a source without stable row IDs refreshes by its keys;
- a view dropped and created again under the same name starts from nothing;
- a view over a join, and a view over a rebuilt view, call their function
  for new keys only, and which route a refresh took is asserted;
- the rows of one new key are added together and once;
- a view whose key is computed fails its refresh, asking for `FULL`, after a
  source row is updated or deleted, and is refused over a join.

These are local component checks. Hosted execution, remote object storage and
GPU UDFs in a view stay unverified until they are run there.

## Operational limits

Use one Lance directory catalog. Two refreshes of one view are kept apart by
Lance: one commits and the other reports a conflict. A settings change
(`ALTER`) racing a refresh is kept apart by an advisory lock on local POSIX
directories. On S3-compatible storage that race is untested, so serialize the
two in the caller.
Keep each source's versions and transaction history from the view's recorded
position until its next refresh succeeds.
The [SQL and UDF fixes](https://github.com/gurdasnijor/Daft/pull/5) and
[connector fixes](https://github.com/gurdasnijor/daft-lance/pull/2) are
required for the combined implementation.

## Replacing a view's query

A view's rows can cost a model call each, and the only way to change its query
was to drop it, which deletes them. `ALTER MATERIALIZED VIEW name AS query`
stores a new query and keeps the rows.

- It evaluates nothing. The caller declares that the stored rows are what the
  new query returns for what the view has read, and nothing checks that.
  LanceDB's `ALTER TABLE ... ALTER COLUMN ... AS` makes the same trade for a
  computed column: it keeps the stored values and does not run the function.
- The new query must return the view's columns. A keyed view's query goes
  through the checks `CREATE` runs, on copies, so the statement reads no rows
  and records no new place in a source.
- It writes through `_set_properties` at the version it read, as `ALTER ...
  SET` does, and edits the stored JSON so unknown fields are kept. It replaces
  `query`, `catalog` and `namespace`.
- `sources` becomes the new query's sources. One the view already read keeps
  its recorded version, so an incremental refresh still asks it for the rows
  added since. One that is new has no version, which every refresh treats as
  changed: a keyed view then reads it in full and leaves out the keys it
  holds, or asks for `FULL` when its key is not selected from a table
  unchanged. `source_snapshot` is removed when the set of sources changes.
- A Lance view's last refresh keeps its row position in its own transaction,
  which this statement does not rewrite. The catalog reads that position only
  while it names the sources the schema names. After a change of sources the
  schema's entry stands until the next refresh records the new ones.
- `generation` and `refreshed_at` stay, because the rows were not replaced.

Not built: changing the columns or the key, and a check that the stored rows
match the new query.

## Later

- Incremental refresh that handles updated and deleted source rows.
- Iceberg, using table properties and snapshot ids.
- `WITH NO DATA` and `OR REPLACE`.
