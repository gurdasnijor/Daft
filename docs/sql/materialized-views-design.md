# Design: materialized views in Daft SQL

Status: manual views and scheduled refresh are implemented and documented for
users in [Materialized Views](statements/materialized_view.md). Incremental
refresh is a proposal. [Step 1 as built](#step-1-as-built) and
[Scheduled refresh as built](#scheduled-refresh-as-built) list where the code
differs from the text below.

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

- Incremental refresh of joins, aggregates, windows, updated rows and deleted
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
- `refreshed_at` and `sources` are written in the same commit as the rows on
  a rebuild. An incremental refresh appends first and writes them after; see
  [Baseline and commit identity](#baseline-and-commit-identity).
- `generation` is a random id that changes on create and on every rebuild. A
  rebuild replaces every row, so a reader that follows the view's changes must
  start over. Only an incremental append keeps the generation.

A reader refuses a `format` newer than it knows.

## Catalog hooks

Three small additions to `daft.catalog.Table`, each with a default so existing
catalogs keep working:

| Hook | Default | Lance | Memory | Iceberg (later) |
| --- | --- | --- | --- | --- |
| `properties() -> dict[str, str]` | `{}` | Schema metadata | Field on the table | Table properties |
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

So a Lance refresh streams straight into an overwrite that carries the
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
Reading a Lance source at exactly the recorded version, as LanceDB does and
`read_lance(version=)` allows, is left to step 2.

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
   derived from the view's generation.
2. Appends the result to the view with an `IdempotentCommit`, so a retried
   refresh does not append twice.
3. Updates `refreshed_at` and `sources` in the definition.

`REFRESH MATERIALIZED VIEW name FULL` rebuilds the view and starts a new
generation, as LanceDB's `full` option does.
[Baseline and commit identity](#baseline-and-commit-identity) says what a
generation is and what the commit is keyed on.

The checkpoint code sets the limits. They are checked at `CREATE`, and a view
that does not qualify is rejected with the reason, not silently rebuilt:

| Limit | Consequence |
| --- | --- |
| The native runner rejects `checkpoint=` today. | Lifted first; see [Native runner](#native-runner). |
| Map-only plans: project, filter, explode, UDF. Aggregate, sort, distinct, join, window, limit and sample are rejected. | `incremental_key` on any other query is an error at `CREATE`. See [Views that are not map-only](#views-that-are-not-map-only). |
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
3. **Commit key.** The idempotence key is the generation, the source table's
   identity and the pinned version range `(from, to]`. A refresh that crashed
   after the append and before the definition update finds its commit already
   made, appends nothing and writes the definition.
4. **Stop, do not rerun.** A missing starting version, or an update or delete
   inside the range, fails the refresh and names `REFRESH ... FULL` as the way
   out. A refresh never falls back to running the model over the whole source.

Rule 2 is not settled for `FULL`, because a rebuild overwrites and the
checkpointed Lance writer only appends. `CheckpointStore` has no call that
records keys without a write. The candidates are a store call that stages and
seals the keys of the source version just read, or an overwrite mode for the
checkpointed writer. Step 2 picks one with a test before building anything
else.

### Version-range reads

The same review tried
[daft-engine/daft-lance#89](https://github.com/daft-engine/daft-lance/pull/89),
which reads the rows a Lance table gained between two versions. A read planned
for `(v1, v2]` returned only the row added in that range, and left out a row
appended later. That selects a refresh's input without storing or filtering
keys, so it needs neither the checkpoint store nor the native key filter.

It is a candidate for step 2, next to the keyed path, with these limits from
the review:

- The source must have stable row ids at both versions. A table made by SQL
  `CREATE TABLE AS` has them disabled, and the reader rejects it. The Lance
  adapter asks for them on view tables, but daft-lance 0.6.0 does not pass the
  flag to the commit that creates the dataset, so views have them disabled
  too. See [Step 1 as built](#step-1-as-built).
- It plans one source task, so it is shown for small deltas only.
- It reports net changes. An update or delete in the range is rule 4's error.
- It does not make a retry safe. Rule 3 still applies.
- It is open upstream and not on the fork's daft-lance branch.

The keyed path stays for sources without stable row ids.

### Native runner

Checkpoints run only on the Ray runner today. Incremental refresh needs them on
the native runner, so step 2 starts here.

Most of the mechanism already runs in the local engine, because Ray workers
execute it: the operator that stages keys, the node that seals them per input,
and the sink integration all live in `daft-local-execution`. Two things are
missing:

- `daft.io._checkpoint.attach_checkpoint` raises on the native runner.
- The key filter is an anti-join strategy backed by Ray actors.
  `daft-local-plan` returns "only supported on the Ray runner" for it.

On the native runner the key filter becomes an ordinary hash anti-join with
null-equals-null matching, against the stored keys. The size is small to
medium. The risk is in the commit path, which has never run natively, so the
estimate holds only once a native refresh has appended and sealed for real.

### Views that are not map-only

They rebuild in full. A view has one of two refresh modes:

| Mode | When | Refresh |
| --- | --- | --- |
| Incremental | `incremental_key` is set, and the query is map-only over one table | Append results for new source rows |
| Rebuild | Everything else Daft can plan, including joins, `GROUP BY` and windows | Run the whole query and overwrite |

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

It works in the other order too. When the model needs the joined row, the
lower view is the join, rebuilt in full, and the upper view is incremental
over it. `refresh_materialized_views` refreshes a view after the views it
reads.

Incremental refresh for the other operators is not planned. If stacking
proves too costly for a real workload, the local engine makes some of them
cheaper than they look. It already seals checkpoints per input through joins,
aggregates and dedup, a native run is a single input, and
`daft-local-plan/src/agg.rs` splits aggregations into mergeable stages. Sizes,
from reading the code:

| Operator | Size on the native runner |
| --- | --- |
| Join, new rows against the whole other table | Small: relax one optimizer rule |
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

Each step is one pull request that applies to `sql-lance`, the branch the
published release is built from. Its SQL, session and catalog code is the same
as `ray-udf-dispatch` today.

## Step 1 as built

[gurdasnijor/Daft#7](https://github.com/gurdasnijor/Daft/pull/7) implements
manual views. Differences from the sections above:

- Every refresh is a rebuild and starts a new generation. `FULL` parses and
  means the same.
- `WITH (...)` options are rejected, so `auto_refresh_enabled`,
  `auto_refresh_interval_seconds` and `incremental_key` cannot be set yet. The
  two auto refresh fields are stored with their defaults.
- The definition is written with the result's own Arrow schema plus metadata
  on create as well as on refresh.
- A Lance source is not pinned to the recorded version during the scan.
- `SHOW MATERIALIZED VIEWS` reports the catalog's session alias, the name that
  resolves in SQL. `SHOW TABLES` reports the catalog's own name.

Local checks on the native runner, memory catalog and a Lance directory
namespace on local disk. Nothing hosted, remote or on a GPU was run.

| Check | Result |
| --- | --- |
| `tests/sql/test_sql_materialized_views.py`, with the daft-lance fork branch and with PyPI 0.6.0 | 52 passed with each |
| Failed refresh (UDF raises) | Rows, definition and Lance version unchanged; a later refresh succeeds |
| Two overlapping `REFRESH` statements on one Lance view, through SQL | 4 of 4 rounds: one committed, one failed with `CommitConflictError`; the view held one complete result |
| Stable row ids on a Lance view | Disabled after create and after refresh, although the adapter passes `enable_stable_row_ids`. With a local copy of daft-lance changed to pass the flag to `LanceDataset.commit`, enabled after create and still enabled after a refresh; plain tables stayed disabled |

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
- The due check plans the view's query to read its sources' current versions,
  instead of resolving the recorded names. It therefore needs the view's
  functions attached, as a refresh does.
- With no `auto_refresh_interval_seconds`, the interval is zero.
- Results carry the wall time of each view's check and refresh.
- `refresh_materialized_views(due_only=False)` refreshes every view.

Probes on pylance 15.0.0, local disk:

| Question | Result |
| --- | --- |
| What does a metadata-only commit change? | One new version, same fragment, same rows. |
| A refresh commits between `ALTER` opening the dataset and its commit | The commit fails: "UpdateConfig transaction is incompatible with concurrent transaction Overwrite". The refresh's rows and definition stay. |
| An append commits in that window | The metadata commit succeeds on top of it. Appends to a view are refused today; an incremental refresh that appends needs its own guard against a concurrent `ALTER`. |

The memory catalog has no versions, so `ALTER` racing a refresh in another
thread is not detected there.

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
- a refresh stopped after the append and before the definition update
  completes on retry with no new rows;
- a view dropped and created again under the same name starts from nothing;
- a source row updated or deleted since the last refresh fails the refresh.

These are local component checks. Hosted execution, remote object storage and
GPU UDFs in a view stay unverified until they are run there.

## Open question

**Who triggers auto refresh.** Built as proposed: an external scheduler calls
one function. If views must refresh with no scheduler running, that needs a
background loop around the same call, which is not built.

## Risks

- **Native commit path.** Checkpointed appends have never run on the native
  runner. Step 2 starts with a native refresh that appends and seals.
- **Wrong UDF results in the current build.** A view persists what a UDF
  returns, so these reach stored rows. On this branch's build,
  `SELECT ident(x) AS y, x + 100 AS x FROM t` over 1, 2, 3 passed 101, 102,
  103 to the UDF, through SQL and through the DataFrame API.
  [Eventual-Inc/Daft#7797](https://github.com/Eventual-Inc/Daft/pull/7797)
  fixes it. The [upstream review](https://github.com/gurdasnijor/paseo-stack/blob/21f92291c84011b8a2738ef59fc88b9e5a0984c6/docs/reviews/daft-upstream-2026-12-29/README.md) also reports a segfault grouping by a
  boolean in SQL
  ([Eventual-Inc/Daft#7620](https://github.com/Eventual-Inc/Daft/pull/7620)),
  an async batch limit that is exceeded
  ([Eventual-Inc/Daft#7588](https://github.com/Eventual-Inc/Daft/pull/7588))
  and successful async rows lost when one fails
  ([Eventual-Inc/Daft#7685](https://github.com/Eventual-Inc/Daft/pull/7685)).
  Those three were not rerun here. All four belong in the build before step 2.
- **String types in Lance overwrites.** PyPI daft-lance 0.6.0 silently writes
  empty strings when the schema passed to an overwrite narrows a string column.
  [daft-engine/daft-lance#106](https://github.com/daft-engine/daft-lance/pull/106)
  fixes it and is open upstream.
  [gurdasnijor/Daft#4](https://github.com/gurdasnijor/Daft/pull/4) points this
  fork at the daft-lance fork branch that carries the fix; the same probe wrote
  correct values on that build. An environment that installs daft-lance from
  PyPI instead still has the bug. The design avoids the case either way, and
  the refresh schema check rejects a changed column type. A test pins both.

## Later

- Incremental joins, if stacking proves too costly. See
  [Views that are not map-only](#views-that-are-not-map-only).
- Incremental refresh that handles updated and deleted source rows.
- Iceberg, using table properties and snapshot ids.
- `WITH NO DATA` and `OR REPLACE`.
