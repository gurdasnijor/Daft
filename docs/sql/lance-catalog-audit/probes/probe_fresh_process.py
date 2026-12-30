"""Probe: what a scheduled pass costs in wall time from a process that has just started.

A job that runs a pass on a timer starts a process, imports Daft, attaches the
catalog and calls `refresh_materialized_views()`. This measures that whole
path, not a warm session: each measurement starts a new Python process and
reports the time from starting it to its exit, and inside it the time to
import, to attach the catalog, and for the pass itself. Each repeat measures
an idle pass, then adds one source row and measures the pass that refreshes.

    probe_fresh_process.py new [repeats]         a new catalog: one source, one incremental view
    probe_fresh_process.py <root> [repeats]      an existing catalog root, as printed by probe_history_growth

See audit_lib for the store this runs against. The process start and import
are local work and do not depend on the store; attach and pass do.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time

started = time.monotonic()
import audit_lib as A

import daft

imported = time.monotonic()
A.configure()


def attach(root: str):  # type: ignore[no-untyped-def]
    catalog = daft.Catalog.from_lance("dir", {"root": root}, ["scenes"])
    s = daft.Session()
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    return s


if len(sys.argv) > 1 and sys.argv[1] == "pass":
    s = attach(sys.argv[2])
    attached = time.monotonic()
    try:
        out = [(r.name.split(".")[-1], r.status, (r.detail or "")[:160]) for r in s.refresh_materialized_views()]
    except Exception as e:
        out = f"ERROR {type(e).__name__}: {str(e)[:300]}"
    done = time.monotonic()
    print(
        json.dumps({"import": imported - started, "attach": attached - imported, "pass": done - attached, "out": out})
    )
    sys.exit(0)

root = sys.argv[1] if len(sys.argv) > 1 else "new"
repeats = int(sys.argv[2]) if len(sys.argv) > 2 else 3
print(A.versions())
if root == "new":
    root = A.new_root("fresh")
    daft.Catalog.from_lance("dir", {"root": root}).client.create_namespace(A.ln.CreateNamespaceRequest(id=["scenes"]))  # type: ignore[attr-defined]
    s = attach(root)
    s.sql("CREATE TABLE src AS SELECT 0 AS id")
    s.sql(
        "CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true) "
        "AS SELECT id, id * 2 AS twice FROM src"
    )
else:
    s = attach(root)
rows = s.sql("SELECT count(*) AS n FROM v").to_pydict()["n"][0]
print(f"root: {root}\nview v holds {rows} rows before the first measurement\n")
print("pass in a new process     process_wall_s  import_s  attach_s  pass_s  result")


def fresh(label: str) -> None:
    began = time.monotonic()
    done = subprocess.run([sys.executable, __file__, "pass", root], capture_output=True, text=True, timeout=900)
    wall = time.monotonic() - began
    try:
        r = json.loads(done.stdout.strip().splitlines()[-1])
        print(f"{label:<24}  {wall:14.2f}  {r['import']:8.2f}  {r['attach']:8.2f}  {r['pass']:6.2f}  {r['out']}")
    except Exception:
        print(f"{label:<24}  {wall:14.2f}  NO RESULT rc={done.returncode} {done.stderr[-300:]}")
    sys.stdout.flush()


for i in range(repeats):
    fresh("nothing new")
    s.sql(f"INSERT INTO src SELECT {1_000_000 + rows + i} AS id")
    fresh("one new source row")
