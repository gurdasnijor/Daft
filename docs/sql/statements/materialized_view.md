# Materialized Views

A materialized view is a catalog table that stores the result of a query. Reading it returns the stored rows without running the query. The rows change only when the view is refreshed.

Use one to keep the output of an expensive query, such as a model called through a UDF, where later queries and other sessions can read it.

## Syntax

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name> [WITH (incremental_key = '<column>')] AS <query>

REFRESH MATERIALIZED VIEW <name> [FULL]

DROP MATERIALIZED VIEW [IF EXISTS] <name> [, ...]
```

| Parameter | Description |
| --------- | ----------- |
| `<name>`  | The view's name. It is resolved like a table name in `CREATE TABLE`, so an unqualified name goes to the current catalog and namespace. |
| `<query>` | A `SELECT` over catalog tables. It can call functions attached to the session. |
| `<column>` | A nonempty, single-quoted output column name for incremental refresh on Lance. |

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

Drop the view and its stored rows when you no longer need them.

```sql
DROP MATERIALIZED VIEW frame_captions;
```

In Python, use `Session.sql` for the same statements. This example refreshes two views together and reads the result.

```python
session.sql("""
    CREATE MATERIALIZED VIEW frame_captions AS
        SELECT frame_id, caption(jpeg) AS caption FROM frames WHERE selected;
    CREATE MATERIALIZED VIEW caption_count AS
        SELECT count(*) AS n FROM frame_captions
""")

# After adding frames, name both views in one script.
counts = session.sql("""
    REFRESH MATERIALIZED VIEW frame_captions;
    REFRESH MATERIALIZED VIEW caption_count;
    SELECT * FROM caption_count
""")
counts.show()
```

When migrating an existing job, remove scheduling options from `CREATE` and have the caller submit the named refresh statements together. Daft ignores legacy scheduling fields in stored definitions. Existing views keep their rows and progress.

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

**Rows added to one table.** The view maps the rows of one table of its own catalog, and only appends have happened to that table since the last refresh. Daft pins the source version and records its transaction identity, asks Lance for the rows added between the version the view last read and the pinned one, and evaluates the query on those rows only. The source needs Lance [stable row IDs](https://lance.org/format/table/row_id_lineage/#enabling-stable-row-ids) for this. Every table this catalog creates has them. A table created elsewhere needs `enable_stable_row_ids=True` when it is created: a later write does not enable them. Index creation and ordinary compaction of the source keep this route open.

**Keys the view does not hold.** Everything else: the query joins tables, reads a table of another catalog, reads a table without stable row IDs, or its source was rebuilt, updated, deleted from or created again. Daft reads the sources in full and leaves out the keys the view holds at the table the key comes from, before the rest of the query runs. A function in the query is called only for keys the view does not hold.

```sql
CREATE MATERIALIZED VIEW prompts WITH (incremental_key = 'scene') AS
    SELECT s.scene, write_prompt(s.script, a.style) AS prompt
    FROM scenes s JOIN args a ON s.project = a.project;
```

The second route needs the key to be a column of a table, selected unchanged: `s.scene`, or `s.scene AS id`. A view whose key is computed, such as `hash(path) AS id`, can only use the first route. Creating one over a join is refused, and when its source is no longer append-only its refresh fails and asks for `REFRESH ... FULL`. Through an outer join, the key must come from the side whose rows the join keeps.

A key whose rows the query leaves out after calling a function has no row in the view. This happens with `WHERE result IS NOT NULL` over a function that returns null when it fails. The second route calls the function for that key again on its next refresh. The first route does not, because the source row is no longer new. On either route a refresh is skipped while no source has changed.

Aggregation, ordering, limits, windows and subqueries in an incremental view are refused, because their values change as rows arrive. Put them in a regular view or table that the incremental view reads.

An unchanged source skips the write: the refresh compares each source's version with the one the view recorded before it plans the query, so it calls no function and does not check the query against the session. When a source advances but the refresh has no rows to add, Daft commits the new source position with no new data fragments.

A refresh adds its rows and its progress to the view in one Lance commit. The first population and `FULL` collect the result before publication and start a new generation. An incremental refresh keeps the generation and stores the current definition in its Lance transaction. Read the current progress as JSON from `session.get_table("labelled").properties()["daft.mv.definition"]`. The Arrow schema metadata alone may lag behind the latest refresh.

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
    session.sql("REFRESH MATERIALIZED VIEW labelled")
```

**Two refreshes of one view at the same time.** Lance accepts the rows of one. The other fails with "Concurrent refresh changed the view" and adds nothing, whether it lost before evaluating its rows or at its commit. Two rebuilds are kept apart the same way: the one that commits second fails with that message and the view keeps the rows of the first. Retry the failed refresh. A refresh that has no rows to add does not conflict with another: both succeed, and if the one that read the older source version commits last, the next refresh evaluates the source rows between the two versions again and adds none of them twice.

### Recovery and storage

- A refresh keeps no state outside the view. A refresh that stops before its commit leaves the view and its progress unchanged, and the next refresh evaluates the same rows again. The data files it had written stay unreferenced until Lance's own cleanup of old versions removes them.
- A view created by an earlier build has no primary key and kept its progress in `.daft-checkpoints/<generation>` at the catalog root. Its next refresh asks for `REFRESH MATERIALIZED VIEW ... FULL` once. After that the `.daft-checkpoints` directory is unused and can be deleted.
- Keep every source version from the last recorded source position until the next refresh succeeds. Pruning a required version stops the refresh before any UDF runs. Restore access or deliberately rebuild with `FULL`, which evaluates the whole input.
- Preserve Lance transaction history between refreshes. Stop and inspect the table if its latest transaction cannot supply progress. External writers, concurrent DDL and table maintenance during a refresh are unsupported.
- On local POSIX directories an advisory lock serializes incremental refreshes of the same view. All writers must respect the lock.
- A failed UDF can run again on retry, and so can one whose refresh lost a race. Nothing guarantees exactly-once execution of external services.

## Behavior

**A regular refresh runs the whole query again** and replaces every row of the view. A query that calls a model calls it for every source row on each rebuild.

**A failed refresh changes nothing.** If the query fails, the view keeps the rows and definition it had. In Lance, the rows and the definition are replaced in one commit, so a reader sees the old result or the new one.

**The view is read-only.** `INSERT INTO`, `Table.append` and `Table.overwrite` refuse a materialized view. `DROP MATERIALIZED VIEW` refuses a table that is not one.

**The query reads catalog tables.** A temporary table, a session view or a DataFrame bound from Python is rejected, because another session could not find it at the next refresh. A `WITH` clause inside the query is fine. A view can read another materialized view. Include both in one refresh group to update the source first.

**Consecutive `REFRESH` statements form a group.** Daft resolves every name before it starts work. A missing or invalid name stops the group. A different kind of statement ends the group.

- Only the named views refresh. Other views supply their stored rows.
- Each view waits for the views in the group it reads, regardless of statement order. Independent views can refresh concurrently.
- A view named twice refreshes once. Either statement can request `FULL`.
- If a refresh fails, its dependents keep their previous rows. Independent refreshes finish and keep their results. The script then stops with the first error. Views in a dependency cycle and their dependents do not run.

**Names keep their meaning.** The view stores the query text along with the current catalog and namespace at creation. A refresh resolves unqualified names against those, whatever `USE` is in effect. The refreshing session must attach the same catalogs under the same names, and the same functions. Only function names are stored, so a refresh uses whatever function the session has attached under each name.

**The columns are fixed.** If the query would now produce different columns or types, for example because a source table changed, the refresh fails and names the columns. Create a view under a new name to change them.

**Each rebuild is a new generation.** The definition holds a `generation` id that changes on create and on every rebuild. It also records `refreshed_at` and the version each source table had when it was read, for catalogs that have versions.

## Catalog support

| Catalog | Supported | Notes |
| ------- | --------- | ----- |
| Memory (`Catalog.from_pydict`) | Yes | Lives as long as the catalog object. |
| Lance (`Catalog.from_lance`) | Yes | Rebuilds store the definition in schema metadata. Incremental appends store it in transaction properties. LanceDB sees a plain table. |
| Others | No | `CREATE MATERIALIZED VIEW` fails, because the catalog cannot store the definition. |

For regular views, a catalog implements `Table.properties`, `Table._replace` and the `properties` argument of `Catalog._create_table_as`. Keyed views also use source versions, snapshots, incremental scans and atomic publication.

## Limitations

- `OR REPLACE`, a column list, `WITH NO DATA` and unknown options are rejected. To change the query or key, create a view under a new name.
- A view that reads another view through a second alias of the same catalog is not recognized as depending on it, so one call may refresh them in either order.
- The result of `CREATE MATERIALIZED VIEW` is held in memory before it is written, as with `CREATE TABLE AS SELECT`. Regular Lance refreshes stream. A full rebuild of an incremental view collects its result.
- Competing full replacements in Lance conflict, and so do two incremental refreshes that add the same key.
