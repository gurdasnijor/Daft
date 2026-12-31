# Materialized Views

A materialized view is a catalog table that stores the result of a query. Reading it returns the stored rows without running the query. The rows change only when the view is refreshed.

Use one to keep the output of an expensive query, such as a model called through a UDF, where later queries and other sessions can read it.

## Syntax

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (<setting> = <value> [, ...])] AS <query>

REFRESH MATERIALIZED VIEW <name> [FULL]

ALTER MATERIALIZED VIEW <name> SET <setting> = <value> [, ...]

ALTER MATERIALIZED VIEW <name> AS <query>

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

Use `incremental_key` for a view that computes each row once. A refresh adds the rows whose key the view does not hold yet and leaves the others as they were computed. The view must be in a Lance directory catalog, on a local POSIX directory or an S3-compatible root. This option requires the native runner and a connector with `read_lance_changes`.

```sql
CREATE MATERIALIZED VIEW labelled WITH (incremental_key = 'id') AS
    SELECT id, upper(label) AS label FROM events WHERE selected;
REFRESH MATERIALIZED VIEW labelled;
REFRESH MATERIALIZED VIEW labelled FULL;
```

`incremental_key` names a column of the view. It is the view's primary key: Daft declares it as the view table's [Lance primary key](https://lance.org/format/table/#unenforced-primary-key), so it cannot be null. A refresh never adds a row whose key the view already holds.

The key names a unit of work, which can be more than one row. When the query returns several rows for a key, such as one for each item of a list a function returned, they are stored together when the key is new, and none is added for a key the view holds. Nothing enforces that the key is unique, in Lance or in Daft: a join that matches a key twice stores two rows for it. Creating the view and `REFRESH ... FULL` store every row the query yields.

A refresh only adds rows. A row deleted from a source, or changed there under the same key, stays in the view as it was computed, and so does every row when a function or filter in the query changes. `REFRESH ... FULL` evaluates the whole query again and replaces the rows.

### How a refresh finds the rows to add

A refresh takes the cheapest of two routes each time it runs.

**Rows added to one table.** The view maps the rows of one table of its own catalog, and only appends have happened to that table since the last refresh. Daft pins the source version and records its transaction identity, asks Lance for the rows added between the version the view last read and the pinned one, and evaluates the query on those rows only. The source needs Lance [stable row IDs](https://lance.org/format/table/row_id_lineage/#enabling-stable-row-ids) for this. Every table this catalog creates has them. A table created elsewhere needs `enable_stable_row_ids=True` when it is created: a later write does not enable them. Index creation and ordinary compaction of the source keep this route open, and so does a change to the settings of a view it reads.

**Keys the view does not hold.** Everything else: the query joins tables, reads a table of another catalog, reads a table without stable row IDs, or its source was rebuilt, updated, deleted from or created again. Daft reads the sources in full and leaves out the keys the view holds at the table the key comes from, before the rest of the query runs. A function in the query is called only for keys the view does not hold.

```sql
CREATE MATERIALIZED VIEW prompts WITH (incremental_key = 'scene') AS
    SELECT s.scene, write_prompt(s.script, a.style) AS prompt
    FROM scenes s JOIN args a ON s.project = a.project;
```

The second route needs the key to be a column of a table, selected unchanged: `s.scene`, or `s.scene AS id`. A view whose key is computed, such as `hash(path) AS id`, can only use the first route. Creating one over a join is refused, and when its source is no longer append-only its refresh fails and asks for `REFRESH ... FULL`. Through an outer join, the key must come from the side whose rows the join keeps.

A key whose rows the query leaves out after calling a function has no row in the view. This happens with `WHERE result IS NOT NULL` over a function that returns null when it fails. The second route calls the function for that key again on its next refresh. The first route does not, because the source row is no longer new.

Aggregation, ordering, limits, windows and subqueries in an incremental view are refused, because their values change as rows arrive. Put them in a regular view or table that the incremental view reads.

`REFRESH MATERIALIZED VIEW` by name always plans the query. A view on the first route skips the write when its source is the table it last read, at the version it read. Daft compares the table's transaction identity as well as its version number, because a table dropped and created again counts its versions from one. A view on the second route records no identity for its tables, so it compares keys on every refresh by name. When a source advances but the refresh has no rows to add, Daft commits the new source position with no new data fragments.

A refresh adds its rows and its progress to the view in one Lance commit. The first population and `FULL` collect the result before publication and start a new generation. An incremental refresh keeps the generation and stores the current definition in its Lance transaction. Use `view.definition` or `table.properties()` to read the current progress. The Arrow schema metadata alone may lag behind the latest refresh.

### S3-compatible catalogs

Set Daft's [default IO configuration](https://github.com/Eventual-Inc/Daft/blob/865feff8cc479360afa5deed1645cd1338c07e29/daft/context.py#L161-L196) when constructing the catalog. The catalog keeps that configuration for table access. Daft converts it to Lance storage options. Pass only the root for the directory namespace and keep connection settings out of SQL.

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

**Two refreshes of one view at the same time.** Lance accepts the rows of one. The other fails with "Concurrent refresh changed the view" and adds nothing, whether it lost before evaluating its rows or at its commit. Two rebuilds are kept apart the same way: the one that commits second fails with that message and the view keeps the rows of the first. Run it again, or leave it to the next scheduled pass. A refresh that has no rows to add does not conflict with another: both succeed, and if the one that read the older source version commits last, the next refresh evaluates the source rows between the two versions again and adds none of them twice. A settings change (`ALTER`) racing a refresh on object storage is not covered by this: serialize those in the caller.

### Recovery and storage

- A refresh keeps no state outside the view. A refresh that stops before its commit leaves the view and its progress unchanged, and the next refresh evaluates the same rows again. The data files it had written stay unreferenced until Lance's own cleanup of old versions removes them.
- A view created by an earlier build has no primary key and kept its progress in `.daft-checkpoints/<generation>` at the catalog root. Its next refresh asks for `REFRESH MATERIALIZED VIEW ... FULL` once. After that the `.daft-checkpoints` directory is unused and can be deleted.
- Keep every source version from the last recorded source position until the next refresh succeeds. Pruning a required version stops the refresh before any UDF runs. Restore access or deliberately rebuild with `FULL`, which evaluates the whole input.
- Preserve Lance transaction history between refreshes. Stop and inspect the table if its latest transaction cannot supply progress. External writers, concurrent DDL and table maintenance during a refresh are unsupported.
- On local POSIX directories an advisory lock also coordinates refresh and ALTER. All writers must respect the lock.
- A failed UDF can run again on retry, and so can one whose refresh lost a race. Nothing guarantees exactly-once execution of external services.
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

A view written without refresh settings defaults to manual refresh. Named `REFRESH MATERIALIZED VIEW` still works. To opt an existing view into scheduled refresh, run `ALTER MATERIALIZED VIEW captions_per_video SET auto_refresh_enabled = true` with the appropriate view name. `CREATE MATERIALIZED VIEW IF NOT EXISTS` leaves existing settings unchanged.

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

A source with no versions, such as a memory table, always counts as changed, so a view over one refreshes every interval. A view that is skipped is not written to. The check opens each table in the catalog once, compares source versions, and plans a query only when a source has changed. An incremental view on the first route also confirms that its source is still the table it read, with one read of that table's history. Any other view is compared by version number alone, so the pass does not see a source that was dropped and created again at the version the view recorded. Refresh that view by name. A view whose sources have not moved is not planned, so a problem that only planning finds, such as a function missing from the session or missing checkpoints, is reported at the first pass after a source changes.

Each view returns a status, elapsed time and a reason for a skip or failure. Daft refreshes a view as soon as the views it reads have finished, and views that do not read each other at the same time. If a view fails, its dependents are skipped and independent views continue. A dependency cycle produces failures for the blocked views. Inspect every result, since individual failures do not raise from the batch call.

Use `refresh_materialized_views(due_only=False)` to ignore schedule settings for one pass. Incremental views keep their normal refresh mode. The caller must select the same catalog alias and attach the functions used by the views.

## Behavior

**A regular refresh runs the whole query again** and replaces every row of the view. A query that calls a model calls it for every source row on each rebuild.

**A failed refresh changes nothing.** If the query fails, the view keeps the rows and definition it had. In Lance, the rows and the definition are replaced in one commit, so a reader sees the old result or the new one.

**The view is read-only.** `INSERT INTO`, `Table.append` and `Table.overwrite` refuse a materialized view. `DROP MATERIALIZED VIEW` refuses a table that is not one.

**The query reads catalog tables.** A temporary table, a session view or a DataFrame bound from Python is rejected, because another session could not find it at the next refresh. A `WITH` clause inside the query is fine. A view can read another materialized view; refresh the one it reads first.

**A script's `REFRESH` statements are one set of views.** Daft collects the views a script names until its next statement of another kind, then refreshes them by what they read: a view starts as soon as the views of the set it reads have finished, and views that do not read each other refresh at the same time, so two views that call models over the same table take as long as the slower one. The order of the statements does not matter, and a view named twice is refreshed once (rebuilt if either statement says `FULL`). A statement of another kind, such as an `INSERT`, ends the set, because it can change what a later refresh reads. The script continues when every view of the set has finished. If a refresh fails, the views of the set that read it are not refreshed, the others still finish and keep their results, and then the script stops with the first error. A name that is not a materialized view stops the script before any refresh starts. Views of the set that read each other in a cycle, which dropping and recreating a view can produce, fail without being evaluated. The scheduled pass orders the views of the catalog the same way.

**Names keep their meaning.** The view stores the query text along with the current catalog and namespace at creation. A refresh resolves unqualified names against those, whatever `USE` is in effect. The refreshing session must attach the same catalogs under the same names, and the same functions. Only function names are stored, so a refresh uses whatever function the session has attached under each name.

**The columns are fixed.** If the query would now produce different columns or types, for example because a source table changed, the refresh fails and names the columns. `ALTER ... AS` refuses such a query too. Create a view under a new name to change them.

**The query can be replaced, and the rows stay.** `ALTER MATERIALIZED VIEW <name> AS <query>` stores a new query and runs nothing: no function is called and no row is read or written. Use it when a change to the query would not change the rows the view already holds, for example a renamed function, a rewritten join or a filter that only affects new rows, and dropping the view would mean paying for every row again.

```sql
ALTER MATERIALIZED VIEW frame_captions
AS SELECT frame_id, caption_v2(image) AS caption FROM frames;
```

- **You declare the stored rows are right.** The view keeps the rows the old query computed, and Daft does not check them against the new one. To compute them again, run `REFRESH MATERIALIZED VIEW <name> FULL` for a view with `incremental_key`, or `REFRESH MATERIALIZED VIEW <name>` for one without.
- **The columns and the key stay.** The new query must return the view's columns, with the same names, types and order. A view with `incremental_key` keeps its key, and its new query must pass what `CREATE` asks of one. A statement that fails either check changes nothing.
- **A refresh goes on from where the view was.** A source the view already read keeps its recorded version, so the next refresh handles what was added after it. A source new to the view has no recorded version, so the next refresh reads it in full. A view with `incremental_key` then adds only the keys it does not hold, which needs the key selected from a table unchanged; otherwise that refresh fails and asks for `FULL`.
- **Names mean what they mean now.** The view stores the current catalog and namespace of the session that ran the `ALTER`, as `CREATE` does.
- The settings, `generation` and `refreshed_at` are unchanged. In Lance it is one metadata commit that checks the version it read, like a settings change.

**Each rebuild is a new generation.** The definition holds a `generation` id that changes on create and on every rebuild. It also records `refreshed_at` and the version each source table had when it was read, for catalogs that have versions.

## Catalog support

| Catalog | Supported | Notes |
| ------- | --------- | ----- |
| Memory (`Catalog.from_pydict`) | Yes | Lives as long as the catalog object. |
| Lance (`Catalog.from_lance`) | Yes | Rebuilds store the definition in schema metadata. Incremental appends store it in transaction properties. LanceDB sees a plain table. |
| Others | No | `CREATE MATERIALIZED VIEW` fails, because the catalog cannot store the definition. |

A catalog adds support by implementing `Table.properties`, `Table._replace`, `Table._set_properties` (for both forms of `ALTER`) and the `properties` argument of `Catalog._create_table_as`. Scheduled refresh skips unchanged sources only for tables that implement `Table.version`.

## Limitations

- No background scheduler. Something must call `refresh_materialized_views`.
- `OR REPLACE`, a column list, `WITH NO DATA` and unknown options are rejected. `ALTER MATERIALIZED VIEW ... SET` changes scheduling settings only, and `ALTER MATERIALIZED VIEW ... AS` replaces the query without evaluating it. To change the columns or the key, create a view under a new name.
- A Lance settings update checks the version it read. Keep settings writes separate from refreshes on S3. A memory catalog has no version check.
- A view that reads another view through a second alias of the same catalog is not recognized as depending on it, so one call may refresh them in either order.
- The result of `CREATE MATERIALIZED VIEW` is held in memory before it is written, as with `CREATE TABLE AS SELECT`. Regular Lance refreshes stream. A full rebuild of an incremental view collects its result.
- `SHOW MATERIALIZED VIEWS` reads the properties of every table it lists.
- Competing full replacements in Lance conflict, and so do two incremental refreshes that add the same key.
