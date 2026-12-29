# Daft SQL

# SQL Reference

Welcome to Daft SQL Reference.

Daft's [SQL](https://en.wikipedia.org/wiki/SQL) dialect closely follows both DuckDB and PostgreSQL.



## Example

Please see [Sessions and Catalogs](../configuration/sessions-usage.md) for a detailed look at connecting data sources to Daft SQL.

```python
import daft

from daft import Session

# create a session
sess = Session()

# create temp tables
sess.create_temp_table("T", daft.from_pydict({ "a": [ 0, 1 ] }))
sess.create_temp_table("S", daft.from_pydict({ "b": [ 1, 0 ] }))

# execute sql
sess.sql("SELECT * FROM T, S").show()
"""
╭───────┬───────╮
│ a     ┆ b     │
│ ---   ┆ ---   │
│ Int64 ┆ Int64 │
╞═══════╪═══════╡
│ 0     ┆ 1     │
├╌╌╌╌╌╌╌┼╌╌╌╌╌╌╌┤
│ 1     ┆ 1     │
├╌╌╌╌╌╌╌┼╌╌╌╌╌╌╌┤
│ 0     ┆ 0     │
├╌╌╌╌╌╌╌┼╌╌╌╌╌╌╌┤
│ 1     ┆ 0     │
╰───────┴───────╯
"""
```

## Usage

### Scripts, views and writes

Use a session to run several statements in order. This example computes the
filtered rows once, writes a new table and appends another batch.

```python
import daft

with daft.Session() as session:
    session.attach_catalog(daft.Catalog.from_pydict({}, name="demo"))
    session.attach_view(daft.from_pydict({"id": [1, 2, 3]}), "events")
    result = session.sql("""
        USE demo;
        CREATE TEMP VIEW eligible AS SELECT id FROM events WHERE id > 1;
        CREATE TEMP TABLE batch AS SELECT id, id * 10 AS value FROM eligible;
        CREATE TABLE totals AS SELECT * FROM batch WHERE id = 2;
        INSERT INTO totals (value, id) SELECT value, id FROM batch WHERE id = 3;
        SELECT * FROM totals ORDER BY id;
    """)
    assert result.to_pydict() == {"id": [2, 3], "value": [20, 30]}
```

- `CREATE VIEW` and `CREATE TEMP VIEW` bind a lazy plan under an unqualified
  name for this session. `OR REPLACE` rebinds another view. It fails if the
  name belongs to a temporary or attached table. A view keeps its original
  plan, including any versioned scans. Reading it twice may repeat computation.
- `CREATE TEMP TABLE AS SELECT` evaluates the query into memory before
  publishing the session table. It works without a catalog. Materialize a small
  intermediate here if evaluating it again would repeat expensive work.
- `CREATE TABLE [IF NOT EXISTS] ... AS SELECT` infers the schema and uses
  the attached catalog. The query runs to completion before the table is
  created. A query that fails creates nothing, so a retry starts clean. The
  result is held in memory until it is written. For a result too large to hold,
  create the table with a column list and load it with `INSERT INTO ... SELECT`.
  A storage failure while writing the finished rows can still leave an empty
  table, or in Lance a reserved name that cannot be read.
- `INSERT INTO ... SELECT` appends by position. An optional target list must
  name every target column once. Use explicit casts to match the target types.
  VALUES, overwrite, RETURNING and persistent catalog views are unsupported.
- `CREATE MATERIALIZED VIEW ... AS SELECT` stores a query's result as a
  read-only catalog table, and `REFRESH MATERIALIZED VIEW` runs the query again
  and replaces the rows. See [Materialized Views](statements/materialized_view.md).

A table name refers to the same table in SELECT, INSERT and CREATE TABLE.
[`USE`](statements/use.md) sets the current catalog and namespace. An
unqualified name matches a temporary table first, then the current catalog and
namespace. A qualified name is searched in the current catalog, then in the
catalog that its first part names. With catalogs `home` and `sink` attached and
`home` current, `sink.results` is the table `results` in `home`'s namespace
`sink` when that table exists, and otherwise the table `results` in the catalog
`sink`. `home.sink.results` and `USE sink` select one of them explicitly.
CREATE TABLE fails if the name already resolves to a table, and IF NOT EXISTS
skips it.

The parser checks the whole script for syntax errors before executing it.
Planning and execution then proceed one statement at a time. An error stops
the script. Completed writes remain committed, so replaying a script may
duplicate rows. Session.sql returns the last query's lazy DataFrame or
`None` for a final write. Earlier standalone SELECTs are planned and discarded.
Only run trusted scripts on connections that can write data.

#### Lance namespace

With `daft-lance==0.6.0`, attach an existing Lance namespace as one catalog.
The following example uses the local directory implementation. The namespace
must exist before the session starts.

```python
with daft.Session() as session:
    catalog = daft.Catalog.from_lance("dir", {"root": "./warehouse"}, ["analytics"])
    session.attach_catalog(catalog, alias="store")
    session.sql("""
        CREATE TABLE store.events AS SELECT 1 AS id;
        INSERT INTO store.events SELECT 2 AS id;
    """)
    print(session.sql("SELECT * FROM store.events ORDER BY id").to_pylist())
```

The catalog delegates scans and appends to daft-lance. It supports plain
table listing, schema creation, reads and appends within the selected namespace.
Use the Lance SDK to manage namespaces, table deletion and storage settings.
For versioned inputs, attach a separate view over a pinned `read_lance` scan
and write to the catalog-qualified destination.

### SQL with DataFrames

Daft's [`daft.sql`][daft.sql.sql.sql] function automatically detects any [`daft.DataFrame`][daft.DataFrame] objects in your current Python environment to let you query them easily by name.

=== "⚙️ SQL"
    ```python
    # Note the variable name `my_special_df`
    my_special_df = daft.from_pydict({"A": [1, 2, 3], "B": [1, 2, 3]})

    # Use the SQL table name "my_special_df" to refer to the above DataFrame!
    sql_df = daft.sql("SELECT A, B FROM my_special_df")

    sql_df.show()
    ```

``` {title="Output"}

╭───────┬───────╮
│ A     ┆ B     │
│ ---   ┆ ---   │
│ Int64 ┆ Int64 │
╞═══════╪═══════╡
│ 1     ┆ 1     │
├╌╌╌╌╌╌╌┼╌╌╌╌╌╌╌┤
│ 2     ┆ 2     │
├╌╌╌╌╌╌╌┼╌╌╌╌╌╌╌┤
│ 3     ┆ 3     │
╰───────┴───────╯

(Showing first 3 of 3 rows)
```

In the above example, we query the DataFrame called `"my_special_df"` by simply referring to it in the SQL command. This produces a new DataFrame `sql_df` which can natively integrate with the rest of your Daft query. You can also use table functions to query sources directly.

=== "🐍 Python"
    ```python
    daft.sql("SELECT * FROM read_parquet('s3://...')")
    daft.sql("SELECT * FROM read_iceberg('s3://.../metadata.json')")
    ```

### Table Function Options

Table functions take the path as the first positional argument, plus any of the options
below. Named arguments use either `=>` or `:=`:

=== "🐍 Python"
    ```python
    daft.sql("SELECT * FROM read_csv('data.csv', has_headers => false)")
    daft.sql("SELECT * FROM read_csv('data.csv', has_headers := false)")
    ```

`read_parquet`, `read_csv`, `read_json`, and `read_deltalake` also accept the path itself
as a named `path` argument:

=== "🐍 Python"
    ```python
    daft.sql("SELECT * FROM read_csv(path => 'data.csv')")
    ```

A list of paths is written as a SQL array:

=== "🐍 Python"
    ```python
    daft.sql("SELECT * FROM read_parquet(['a.parquet', 'b.parquet'])")
    ```

| Function | Options |
|---|---|
| `read_parquet` | `infer_schema`, `schema`, `coerce_int96_timestamp_unit`, `chunk_size`, `multithreaded`, `io_config`, `file_path_column`, `hive_partitioning`, `ignore_corrupt_files` |
| `read_csv` | `infer_schema`, `schema`, `has_headers`, `delimiter`, `double_quote`, `quote`, `escape_char`, `comment`, `allow_variable_columns`, `io_config`, `file_path_column`, `hive_partitioning`, `buffer_size`, `chunk_size`, `ignore_corrupt_files` |
| `read_json` | `infer_schema`, `schema`, `io_config`, `file_path_column`, `hive_partitioning`, `buffer_size`, `chunk_size`, `skip_empty_files` |
| `read_iceberg` | `snapshot_id`, `branch`, `tag`, `io_config`, `ignore_corrupt_files` |
| `read_deltalake` | `io_config` |

These mirror the corresponding Python reader arguments — see
[`read_parquet`][daft.read_parquet], [`read_csv`][daft.read_csv],
[`read_json`][daft.read_json], [`read_iceberg`][daft.read_iceberg], and
[`read_deltalake`][daft.read_deltalake] for what each one does, and
[Generic File Source Options](../connectors/generic-file-source-options.md)
for `ignore_corrupt_files` in depth.

A `schema` is given as a struct literal mapping column names to type names:

=== "🐍 Python"
    ```python
    daft.sql("""
        SELECT * FROM read_csv('data.csv', schema := {'a': 'int64', 'b': 'string'})
    """)
    ```

For Iceberg, `snapshot_id`, `branch`, and `tag` select which version to read and are
mutually exclusive:

=== "🐍 Python"
    ```python
    daft.sql("SELECT * FROM read_iceberg('/warehouse/db/t/metadata/v3.metadata.json', branch => 'audit')")
    ```

`ignore_corrupt_files` skips unreadable files instead of failing the query, and
`df.skipped_corrupt_files` reports what was skipped once the DataFrame is materialized:

=== "🐍 Python"
    ```python
    df = daft.sql("SELECT * FROM read_csv('s3://my-bucket/data/**/*.csv', ignore_corrupt_files => true)")
    df.collect()
    print(df.skipped_corrupt_files)
    ```

### SQL Expressions

SQL has the concept of expressions as well. Here is an example of a simple addition expression, adding columns `A` and `B` in SQL to produce a new column `C`.

We also present here the equivalent query for SQL and DataFrame. Notice how similar the concepts are!

=== "⚙️ SQL"
    ```python
    df = daft.from_pydict({"A": [1, 2, 3], "B": [1, 2, 3]})
    df = daft.sql("SELECT A + B as C FROM df")
    df.show()
    ```

=== "🐍 Python"
    ``` python
    expr = (daft.col("A") + daft.col("B")).alias("C")

    df = daft.from_pydict({"A": [1, 2, 3], "B": [1, 2, 3]})
    df = df.select(expr)
    df.show()
    ```

``` {title="Output"}

╭───────╮
│ C     │
│ ---   │
│ Int64 │
╞═══════╡
│ 2     │
├╌╌╌╌╌╌╌┤
│ 4     │
├╌╌╌╌╌╌╌┤
│ 6     │
╰───────╯

(Showing first 3 of 3 rows)
```

In the above query, both the SQL version of the query and the DataFrame version of the query produce the same result.

Under the hood, they run the same Expression `col("A") + col("B")`!

One really cool trick you can do is to use the [`daft.sql_expr`][daft.sql.sql.sql_expr] function as a helper to easily create Expressions. The following are equivalent:

=== "⚙️ SQL"
    ```python
    sql_expr = daft.sql_expr("A + B as C")
    print("SQL expression:", sql_expr)
    ```

=== "🐍 Python"
    ``` python
    py_expr = (daft.col("A") + daft.col("B")).alias("C")
    print("Python expression:", py_expr)
    ```

``` {title="Output"}

SQL expression: col(A) + col(B) as C
Python expression: col(A) + col(B) as C
```

This means that you can pretty much use SQL anywhere you use Python expressions, making Daft extremely versatile at mixing workflows which leverage both SQL and Python.

As an example, consider the filter query below and compare the two equivalent Python and SQL queries:

=== "⚙️ SQL"
    ```python
    df = daft.from_pydict({"A": [1, 2, 3], "B": [1, 2, 3]})

    # Daft automatically converts this string using `daft.sql_expr`
    df = df.where("A < 2")

    df.show()
    ```

=== "🐍 Python"
    ``` python
    df = daft.from_pydict({"A": [1, 2, 3], "B": [1, 2, 3]})

    # Using Daft's Python Expression API
    df = df.where(df["A"] < 2)

    df.show()
    ```

``` {title="Output"}

╭───────┬───────╮
│ A     ┆ B     │
│ ---   ┆ ---   │
│ Int64 ┆ Int64 │
╞═══════╪═══════╡
│ 1     ┆ 1     │
╰───────┴───────╯

(Showing first 1 of 1 rows)
```

Pretty sweet! Of course, this support for running Expressions on your columns extends well beyond arithmetic as we'll see in the next section on SQL Functions.

### SQL Functions

SQL also has access to all of Daft's powerful [`daft.Expression`][daft.Expression] functionality through SQL functions.

However, unlike the Python Expression API which encourages method-chaining (e.g. `col("a").download().decode_image()`), in SQL you have to do function nesting instead (e.g. `"image_decode(url_download(a))"`).

Here is an example of an equivalent function call in SQL vs Python:

=== "⚙️ SQL"
    ```python
    df = daft.from_pydict({"urls": [
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
    ]})
    df = daft.sql("SELECT image_decode(url_download(urls)) FROM df")
    df.show()
    ```

=== "🐍 Python"
    ``` python
    df = daft.from_pydict({"urls": [
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
        "https://user-images.githubusercontent.com/17691182/190476440-28f29e87-8e3b-41c4-9c28-e112e595f558.png",
    ]})
    df = df.select(daft.col("urls").download().decode_image())
    df.show()
    ```

``` {title="Output"}

╭──────────────╮
│ urls         │
│ ---          │
│ Image[MIXED] │
╞══════════════╡
│ <Image>      │
├╌╌╌╌╌╌╌╌╌╌╌╌╌╌┤
│ <Image>      │
├╌╌╌╌╌╌╌╌╌╌╌╌╌╌┤
│ <Image>      │
╰──────────────╯

(Showing first 3 of 3 rows)
```
