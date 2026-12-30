"""Probe: storage round trips per SQL statement on a Lance catalog.

Local S3-compatible server only (see audit_lib). Bypasses: real object-store
latency, real credentials, more than one process, tables larger than a few rows.
"""

from __future__ import annotations

import audit_lib as A

import daft

A.configure()
A.install_open_counter()
print(A.versions())

root = A.new_root("statements")
print("root:", root)
catalog = A.lance_catalog(root, "scenes")


@daft.func
def tag(i: int) -> int:
    return i


with daft.Session() as s:
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    s.attach_function(tag)
    sql = s.sql

    A.step(
        "CREATE TABLE src AS SELECT (2 rows)",
        lambda: sql("CREATE TABLE src AS SELECT 1 AS id UNION ALL SELECT 2 AS id"),
    )
    A.step("SELECT * FROM src", lambda: sql("SELECT id FROM src ORDER BY id").to_pydict()["id"])
    A.step("SELECT count(*) FROM src", lambda: sql("SELECT count(*) AS n FROM src").to_pydict()["n"])
    A.step("DESCRIBE src", lambda: sql("DESCRIBE src").to_pydict())
    A.step("SHOW TABLES", lambda: sql("SHOW TABLES").to_pydict()["table"])
    A.step("INSERT INTO src (1 row)", lambda: sql("INSERT INTO src SELECT 3 AS id"))
    A.step(
        "CREATE MATERIALIZED VIEW v (incremental)",
        lambda: sql(
            "CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true) "
            "AS SELECT tag(id) AS id FROM src"
        ),
    )
    A.step(
        "CREATE MATERIALIZED VIEW agg (full, reads v)",
        lambda: sql("CREATE MATERIALIZED VIEW agg WITH (auto_refresh_enabled = true) AS SELECT count(*) AS n FROM v"),
    )
    A.step("CREATE MATERIALIZED VIEW m (full, manual)", lambda: sql("CREATE MATERIALIZED VIEW m AS SELECT id FROM src"))
    A.step("SELECT * FROM v", lambda: sql("SELECT id FROM v ORDER BY id").to_pydict()["id"])
    A.step("scheduled pass, nothing changed", lambda: s.refresh_materialized_views())
    A.step("scheduled pass, nothing changed (repeat)", lambda: s.refresh_materialized_views(), show_opens=False)
    A.step("INSERT INTO src (1 row)", lambda: sql("INSERT INTO src SELECT 4 AS id"), show_opens=False)
    A.step("scheduled pass, one new source row", lambda: s.refresh_materialized_views())
    A.step("REFRESH MATERIALIZED VIEW v, nothing changed", lambda: sql("REFRESH MATERIALIZED VIEW v"))
    A.step("REFRESH MATERIALIZED VIEW m (full rebuild)", lambda: sql("REFRESH MATERIALIZED VIEW m"))
    A.step("REFRESH MATERIALIZED VIEW v FULL", lambda: sql("REFRESH MATERIALIZED VIEW v FULL"))
    A.step(
        "ALTER MATERIALIZED VIEW m SET auto_refresh_enabled",
        lambda: sql("ALTER MATERIALIZED VIEW m SET auto_refresh_enabled = true"),
    )
    A.step("DROP MATERIALIZED VIEW m", lambda: sql("DROP MATERIALIZED VIEW m"))
    A.step("catalog.get_table('v').version() (one bare open)", lambda: catalog.get_table("v").version())
    A.step("final rows of v", lambda: sql("SELECT id FROM v ORDER BY id").to_pydict()["id"], show_opens=False)
