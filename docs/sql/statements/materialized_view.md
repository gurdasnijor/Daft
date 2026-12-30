# Materialized Views

A materialized view is a catalog table that stores the result of a query. Reading it returns the stored rows without running the query. The rows change only when the view is refreshed.

Use one to keep the output of an expensive query, such as a model called through a UDF, where later queries and other sessions can read it.

## Syntax

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<setting> = <value> [, ...])] AS <query>

REFRESH MATERIALIZED VIEW <name> [FULL]

ALTER MATERIALIZED VIEW <name> SET <setting> = <value> [, ...]

DROP MATERIALIZED VIEW [IF EXISTS] <name> [, ...]

SHOW MATERIALIZED VIEWS [ {FROM|IN} <catalog>[.<namespace>] ] [ LIKE <pattern> ]
```

| Parameter | Description |
| --------- | ----------- |
| `<name>`  | The view's name. It is resolved like a table name in `CREATE TABLE`, so an unqualified name goes to the current catalog and namespace. |
| `<query>` | A `SELECT` over catalog tables. It can call functions attached to the session. |
| `<setting>` | `incremental_key` on creation, plus `auto_refresh_enabled` (default `false`) and `auto_refresh_interval_seconds` (a nonnegative whole number). |

## Examples

Create a view. The query runs now, and the view is created only if it succeeds.

```sql
CREATE MATERIALIZED VIEW frame_captions AS
SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected;
```

Read it like any table.

```sql
SELECT * FROM frame_captions WHERE caption LIKE '%dog%';
```

Rows added to `frames` do not appear until the view is refreshed.

```sql
REFRESH MATERIALIZED VIEW frame_captions;
```

List the views in the current catalog and namespace, then drop one.

```sql
SHOW MATERIALIZED VIEWS;
DROP MATERIALIZED VIEW frame_captions;
```

The same operations from Python:

```python
view = session.create_materialized_view(
    "frame_captions",
    "SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected",
)
view.refresh()
view.definition["refreshed_at"]
view.read().show()

session.open_materialized_view("frame_captions")
session.list_materialized_views()
session.drop_materialized_view("frame_captions")
```

## Incremental refresh on Lance tables

Use `incremental_key` to process new keys from one append-only source. Both the source and the view must belong to the same Lance directory catalog. Use a local POSIX directory or an S3-compatible root. This option requires the native runner and a [connector that supports transaction properties](https://github.com/gurdasnijor/daft-lance/pull/2).

```sql
CREATE MATERIALIZED VIEW labelled WITH (incremental_key = 'id') AS
    SELECT id, upper(label) AS label FROM events WHERE selected;
REFRESH MATERIALIZED VIEW labelled;
REFRESH MATERIALIZED VIEW labelled FULL;
```

Choose a stable, unique source key. Every input key counts as processed even when the filter drops its row. A repeated key in a later batch is skipped. Repeated keys within one batch can both be evaluated. Changing the UDF implementation or filter inputs may require an explicit rebuild.

Daft pins the source version and records its transaction identity. On tables with stable row IDs it reads only the new version range. Otherwise it scans the pinned snapshot. Both paths filter previously processed keys in memory before evaluating the query. An unchanged source skips the write. When the source advances but the filter yields no rows, Daft commits the new source position with no new data fragments.

The first population and `FULL` collect the result before publication, using a new generation of keys. An incremental append keeps the generation and stores the current definition in its Lance transaction. Use `view.definition` or `table.properties()` to read the current progress. The Arrow schema metadata alone may lag behind the latest append.

Refresh dependencies in order. An upstream scheduling change preserves the rows. Between refreshes, index creation and ordinary compaction preserve the processed keys. A rebuild, update or delete stops downstream incremental refresh, even when followed by compaction. Use `FULL` deliberately after checking the source. Joins, aggregation, ordering, limits and windows require a regular view.

### S3-compatible catalogs

Set Daft's [default IO configuration](https://github.com/Eventual-Inc/Daft/blob/865feff8cc479360afa5deed1645cd1338c07e29/daft/context.py#L161-L196) when constructing the catalog. The catalog keeps that configuration for table access and checkpointing. Daft converts it to Lance storage options. Pass only the root for the directory namespace and keep connection settings out of SQL.

```python
import daft
from daft.io import IOConfig, S3Config

# Supply the endpoint, region and credentials at runtime.
io = IOConfig(s3=S3Config(
    endpoint_url=endpoint, region_name=region, key_id=key_id, access_key=secret_access_key
))
with daft.planning_config_ctx(default_io_config=io):
    catalog = daft.Catalog.from_lance("dir", {"root": "s3://example-bucket/warehouse"}, ["analytics"])

with daft.Session() as session:
    session.attach_catalog(catalog, alias="store")
    session.use("store")
    results = session.refresh_materialized_views()
```

Existing Lance-only `storage.*` options can diverge from Daft's checkpoint configuration. For incremental views, configure storage through the same `IOConfig` each time the catalog is attached.

**Use one writer per view on object storage.** Serialize manual refreshes, scheduled refreshes and settings changes in the caller. S3 has no file lock. Two concurrent appends can both succeed, producing duplicate output or stale progress. The version checks alone cannot exclude a competing writer. A retry after a completed write uses the stored progress. Keep permission to list, read and write the checkpoint prefix under the catalog root.

### Recovery and storage

- Keep `.daft-checkpoints/<generation>` at the catalog root with the table. Losing this state can lose the history of processed keys. Old and abandoned generations currently require manual cleanup once no live view or operation references them.
- Keep every source version from the last recorded source position until the next refresh succeeds. Pruning a required version stops the refresh before any UDF runs. Restore access or deliberately rebuild with `FULL`, which evaluates the whole input.
- Preserve Lance transaction history between refreshes. Stop and inspect the table if its latest transaction cannot supply progress. External writers, concurrent DDL and table maintenance during a refresh are unsupported.
- On local POSIX directories an advisory lock also coordinates refresh and ALTER. All writers must respect the lock.
- A failed UDF can run again on retry. Checkpointing cannot guarantee exactly-once execution of external services.
## Scheduled refresh

You can enable both options together. Here the first run computes labels for all qualifying rows. On later scheduled runs, only new source keys reach the query.

```python
view = session.create_materialized_view(
    "scheduled_labels",
    "SELECT id, upper(label) AS label FROM events WHERE selected",
    incremental_key="id",
    auto_refresh_enabled=True,
    auto_refresh_interval_seconds=300,
)
view.alter(auto_refresh_interval_seconds=600)
```

Changing settings keeps the generation, source position, and rows. Run `view.refresh(full=True)` only when you intend to rebuild every row. The rebuild starts a new generation.

Daft runs no scheduler. One call refreshes the views that are due, and you run it from a scheduler you already have, such as cron or an orchestrator's schedule:

```python
for result in session.refresh_materialized_views():
    print(result.name, result.status, result.detail, result.seconds)
```

Turn it on per view, at creation or later:

```sql
CREATE MATERIALIZED VIEW captions_per_video
WITH (auto_refresh_enabled = true, auto_refresh_interval_seconds = 300)
AS SELECT video_id, count(*) AS n FROM frame_captions GROUP BY video_id;

ALTER MATERIALIZED VIEW captions_per_video SET auto_refresh_interval_seconds = 900;
ALTER MATERIALIZED VIEW captions_per_video SET auto_refresh_enabled = false;
```

```python
view = session.create_materialized_view(
    "captions_per_video",
    "SELECT video_id, count(*) AS n FROM frame_captions GROUP BY video_id",
    auto_refresh_enabled=True,
    auto_refresh_interval_seconds=300,
)
view.alter(auto_refresh_interval_seconds=900)
```

`refresh_materialized_views` looks at every materialized view in the session's current catalog. It refreshes a view when all of these hold:

- `auto_refresh_enabled` is true,
- `auto_refresh_interval_seconds` have passed since the view's `refreshed_at`. With no interval set, this always holds,
- a source table's version differs from the one recorded at the last refresh.

A source with no versions, such as a memory table, always counts as changed, so a view over one refreshes every interval. A view that is skipped is not written to. The check opens each table in the catalog once, compares source versions, and plans a query only when a source has changed. An incremental view also confirms that its source is still the table it read, with one read of that table's history. A view whose sources have not moved is not planned, so a problem that only planning finds, such as a function missing from the session or missing checkpoints, is reported at the first pass after a source changes.

Each view returns a status, elapsed time and a reason for a skip or failure. Daft processes views in dependency order. If a view fails, its dependents are skipped and independent views continue. A dependency cycle produces failures for the blocked views. Inspect every result, since individual failures do not raise from the batch call.

Use `refresh_materialized_views(due_only=False)` to ignore schedule settings for one pass. Incremental views keep their normal refresh mode. The caller must select the same catalog alias and attach the functions used by the views.

## Behavior

**A regular refresh runs the whole query again** and replaces every row of the view. A query that calls a model calls it for every source row on each rebuild.

**A failed refresh changes nothing.** If the query fails, the view keeps the rows and definition it had. In Lance, the rows and the definition are replaced in one commit, so a reader sees the old result or the new one.

**The view is read-only.** `INSERT INTO`, `Table.append` and `Table.overwrite` refuse a materialized view. `DROP MATERIALIZED VIEW` refuses a table that is not one.

**The query reads catalog tables.** A temporary table, a session view or a DataFrame bound from Python is rejected, because another session could not find it at the next refresh. A `WITH` clause inside the query is fine. A view can read another materialized view; refresh the one it reads first.

**Names keep their meaning.** The view stores the query text along with the current catalog and namespace at creation. A refresh resolves unqualified names against those, whatever `USE` is in effect. The refreshing session must attach the same catalogs under the same names, and the same functions. Only function names are stored, so a refresh uses whatever function the session has attached under each name.

**The columns are fixed.** If the query would now produce different columns or types, for example because a source table changed, the refresh fails and names the columns. Create a view under a new name to change them.

**Each rebuild is a new generation.** The definition holds a `generation` id that changes on create and on every rebuild. It also records `refreshed_at` and the version each source table had when it was read, for catalogs that have versions.

## Catalog support

| Catalog | Supported | Notes |
| ------- | --------- | ----- |
| Memory (`Catalog.from_pydict`) | Yes | Lives as long as the catalog object. |
| Lance (`Catalog.from_lance`) | Yes | Rebuilds store the definition in schema metadata. Incremental appends store it in transaction properties. LanceDB sees a plain table. |
| Others | No | `CREATE MATERIALIZED VIEW` fails, because the catalog cannot store the definition. |

A catalog adds support by implementing `Table.properties`, `Table._replace`, `Table._set_properties` (for `ALTER`) and the `properties` argument of `Catalog._create_table_as`. Scheduled refresh skips unchanged sources only for tables that implement `Table.version`.

## Limitations

- No background scheduler. Something must call `refresh_materialized_views`.
- `OR REPLACE`, a column list, `WITH NO DATA` and unknown options are rejected. `ALTER MATERIALIZED VIEW` changes scheduling settings only. To change the query or key, create a view under a new name.
- A Lance settings update checks the version it read. Keep settings writes separate from refreshes on S3. A memory catalog has no version check.
- A view that reads another view through a second alias of the same catalog is not recognized as depending on it, so one call may refresh them in either order.
- The result of `CREATE MATERIALIZED VIEW` is held in memory before it is written, as with `CREATE TABLE AS SELECT`. Regular Lance refreshes stream. A full rebuild of an incremental view collects its result.
- `SHOW MATERIALIZED VIEWS` reads the properties of every table it lists.
- Competing full replacements in Lance conflict. Incremental appends on S3 require the single-writer rule above.
