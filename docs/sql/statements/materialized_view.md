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
| `<setting>` | `auto_refresh_enabled` (`true` or `false`, default `false`) or `auto_refresh_interval_seconds` (a whole number, zero or more). See [Scheduled refresh](#scheduled-refresh). |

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

## Scheduled refresh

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

A source with no versions, such as a memory table, always counts as changed, so a view over one refreshes every interval. A view that is skipped is not written to. With versioned sources, a check costs one read of each table's properties in the catalog plus planning each enabled view's query, so it can run often.

A view is handled after the views it reads, so one call brings a stack of views up to date. Each view gets one result: `refreshed`, `skipped` with the reason, or `failed` with the error. A failure does not stop the other views and does not raise, so check the results. `refresh_materialized_views(due_only=False)` refreshes every view whatever its settings.

The calling session must attach the catalog under the name the views were created with, set it as the current catalog, and attach the functions the views call. `ALTER MATERIALIZED VIEW` changes settings only: it does not refresh the view, and the rows, `refreshed_at` and `generation` stay as they are.

## Behavior

**A refresh runs the whole query again** and replaces every row of the view. A query that calls a model calls it for every source row on each refresh. `FULL` is accepted and means the same thing.

**A failed refresh changes nothing.** If the query fails, the view keeps the rows and definition it had. In Lance, the rows and the definition are replaced in one commit, so a reader sees the old result or the new one.

**The view is read-only.** `INSERT INTO`, `Table.append` and `Table.overwrite` refuse a materialized view. `DROP MATERIALIZED VIEW` refuses a table that is not one.

**The query reads catalog tables.** A temporary table, a session view or a DataFrame bound from Python is rejected, because another session could not find it at the next refresh. A `WITH` clause inside the query is fine. A view can read another materialized view; refresh the one it reads first.

**Names keep their meaning.** The view stores the query text along with the current catalog and namespace at creation. A refresh resolves unqualified names against those, whatever `USE` is in effect. The refreshing session must attach the same catalogs under the same names, and the same functions. Only function names are stored, so a refresh uses whatever function the session has attached under each name.

**The columns are fixed.** If the query would now produce different columns or types, for example because a source table changed, the refresh fails and names the columns. Create a view under a new name to change them.

**Each rebuild is a new generation.** The definition holds a `generation` id that changes on create and on every refresh. It also records `refreshed_at` and the version each source table had when it was read, for catalogs that have versions.

## Catalog support

| Catalog | Supported | Notes |
| ------- | --------- | ----- |
| Memory (`Catalog.from_pydict`) | Yes | Lives as long as the catalog object. |
| Lance (`Catalog.from_lance`) | Yes | The definition is stored in the dataset's schema metadata. LanceDB sees a plain table. |
| Others | No | `CREATE MATERIALIZED VIEW` fails, because the catalog cannot store the definition. |

A catalog adds support by implementing `Table.properties`, `Table._replace`, `Table._set_properties` (for `ALTER`) and the `properties` argument of `Catalog._create_table_as`. Scheduled refresh skips unchanged sources only for tables that implement `Table.version`.

## Limitations

- No incremental refresh. Every refresh is a full rebuild.
- No background scheduler. Something must call `refresh_materialized_views`.
- `OR REPLACE`, a column list, `WITH NO DATA` and options other than the two refresh settings are rejected. `ALTER MATERIALIZED VIEW` changes settings only; to change the query, create a view under a new name.
- In a Lance catalog, `ALTER MATERIALIZED VIEW` is refused if the view was refreshed while it ran. Run it again. A memory catalog cannot detect that, and the later write wins.
- A view that reads another view through a second alias of the same catalog is not recognized as depending on it, so one call may refresh them in either order.
- The result of `CREATE MATERIALIZED VIEW` is held in memory before it is written, as with `CREATE TABLE AS SELECT`. A refresh in Lance streams.
- `SHOW MATERIALIZED VIEWS` reads the properties of every table it lists.
- Two refreshes of one Lance view at the same time cannot both commit. One fails with a conflict and the view holds the other's result.
