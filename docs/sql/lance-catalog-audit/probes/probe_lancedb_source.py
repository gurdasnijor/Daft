"""Probe: an incremental view over a source table that LanceDB created.

The source is declared as a LanceDB pydantic model and created, appended to,
compacted and deleted from by LanceDB, which carries a newer Lance than the
PyLance Daft uses. Daft's Lance catalog reads it as a source: create an
incremental view, then refresh after each change.

    probe_lancedb_source.py <python that has lancedb installed>

The LanceDB steps run in that interpreter, one process per step. The Daft
steps run in this one. Local disk only; a few rows.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile


def lancedb_step(root: str, step: str) -> None:
    import lancedb
    from lancedb.pydantic import LanceModel

    class Upload(LanceModel):
        id: int
        name: str

    db = lancedb.connect(root)
    if step == "create":
        table = db.create_table("uploads", schema=Upload, storage_options={"new_table_enable_stable_row_ids": "true"})
        table.add([Upload(id=1, name="a"), Upload(id=2, name="b")])
        table.set_unenforced_primary_key("id")
    else:
        table = db.open_table("uploads")
        if step.startswith("add"):
            table.add([Upload(id=int(i), name=f"n{i}") for i in step.split(":")[1].split(",")])
        elif step == "optimize":
            table.optimize()
        elif step.startswith("delete"):
            table.delete(f"id = {step.split(':')[1]}")
    key = table.schema.field("id")
    print(
        f"lancedb {lancedb.__version__:<10} {step:<10} source version {table.version}, {table.count_rows()} rows, "
        f"id metadata {key.metadata}"
    )


if len(sys.argv) > 3 and sys.argv[1] == "lancedb":
    lancedb_step(sys.argv[2], sys.argv[3])
    sys.exit(0)

import lance

import daft

LANCEDB_PYTHON = sys.argv[1]
root = tempfile.mkdtemp(prefix="lancedbsource_")


def source(step: str) -> None:
    done = subprocess.run([LANCEDB_PYTHON, "-I", __file__, "lancedb", root, step], capture_output=True, text=True)
    print((done.stdout or done.stderr).strip().splitlines()[-1])


def view(step: str, statement: str | None = None) -> None:
    with daft.Session() as s:
        s.attach_catalog(daft.Catalog.from_lance("dir", {"root": root}), alias="home")
        try:
            if statement:
                s.sql(statement)
                outcome = "ok"
            else:
                outcome = str([(r.name, r.status, r.detail) for r in s.refresh_materialized_views()])
        except Exception as exc:
            outcome = f"FAILED {type(exc).__name__}: {str(exc)[:200]}"
        src = lance.dataset(f"{root}/uploads.lance")
        v = lance.dataset(f"{root}/v.lance")
        recorded = json.loads(s.get_table("v").properties()["daft.mv.definition"])["sources"]
        print(
            f"daft    {daft.__version__:<10} {step:<10} {outcome}\n"
            f"        source: version {src.version}, stable row IDs {src.has_stable_row_ids}, {len(src.get_fragments())} fragments."
            f" view: version {v.version}, ids {sorted(v.to_table().to_pydict()['id'])}, recorded {recorded}"
        )


print(f"daft {daft.__version__}  pylance {lance.__version__}  root {root}\n")
CREATE = (
    "CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true) "
    "AS SELECT id, upper(name) AS name FROM uploads"
)
REFRESH = "REFRESH MATERIALIZED VIEW v"
source("create")
view("create", CREATE)
source("add:3")
view("refresh", REFRESH)
view("refresh", REFRESH)
source("add:4,5")
source("optimize")
view("refresh", REFRESH)
source("add:6")
view("pass")
source("add:2")
view("refresh", REFRESH)
source("delete:1")
source("add:7")
view("refresh", REFRESH)
view("full", REFRESH + " FULL")
source("add:8")
view("refresh", REFRESH)
