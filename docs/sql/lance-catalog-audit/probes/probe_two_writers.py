"""Probe: two processes refresh the same materialized view at the same moment on S3.

The catalog takes a file lock for a local directory and nothing for S3
(`LanceTable._view_lock`), so on S3 two refreshers are not kept apart. Each
trial adds one source row, starts two separate Python processes that run the
same statement at an agreed instant, and then checks the view for missing or
duplicated rows.

    probe_two_writers.py [trials] [refresh|pass|full]

Local S3-compatible server only (see audit_lib). Bypasses: real latency (a
real store widens every window measured here), real credentials, more than
two writers, writers on different machines.
"""

from __future__ import annotations

import collections
import json
import subprocess
import sys
import time

import audit_lib as A

import daft

A.configure()


def attach(root: str):  # type: ignore[no-untyped-def]
    catalog = daft.Catalog.from_lance("dir", {"root": root}, ["scenes"])
    s = daft.Session()
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    return catalog, s


def worker(root: str, start_at: float, what: str) -> None:
    _, s = attach(root)
    time.sleep(max(0.0, start_at - time.time()))
    began = time.time()
    try:
        if what == "pass":
            out = [(r.name.split(".")[-1], r.status, (r.detail or "")[:200]) for r in s.refresh_materialized_views()]
        else:
            s.sql("REFRESH MATERIALIZED VIEW v")
            out = "ok"
    except Exception as e:  # reported to the parent, which prints it
        out = f"ERROR {type(e).__name__}: {str(e)[:300]}"
    print(json.dumps({"out": out, "wall": round(time.time() - began, 2)}))


if len(sys.argv) > 1 and sys.argv[1] == "worker":
    worker(sys.argv[2], float(sys.argv[3]), sys.argv[4])
    sys.exit(0)

trials = int(sys.argv[1]) if len(sys.argv) > 1 else 10
what = sys.argv[2] if len(sys.argv) > 2 else "refresh"
print(A.versions())
root = A.new_root("twowriters")
daft.Catalog.from_lance("dir", {"root": root}).client.create_namespace(A.ln.CreateNamespaceRequest(id=["scenes"]))  # type: ignore[attr-defined]
catalog, s = attach(root)
s.sql("CREATE TABLE src AS SELECT 0 AS id")
if what == "full":
    s.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true) AS SELECT id FROM src")
else:
    s.sql("CREATE MATERIALIZED VIEW v WITH (auto_refresh_enabled = true, incremental_key = 'id') AS SELECT id FROM src")
statement = "scheduled pass" if what == "pass" else "REFRESH MATERIALIZED VIEW v"
print(f"root: {root}\nview: {'full' if what == 'full' else 'incremental'}   each writer runs: {statement}\n")

bad = 0
for trial in range(1, trials + 1):
    s.sql(f"INSERT INTO src SELECT {trial} AS id")
    start_at = time.time() + 4.0
    procs = [
        subprocess.Popen(
            [sys.executable, __file__, "worker", root, str(start_at), "pass" if what == "pass" else "refresh"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(2)
    ]
    outs = []
    for p in procs:
        try:
            stdout, stderr = p.communicate(timeout=120)
            outs.append(
                stdout.strip().splitlines()[-1] if stdout.strip() else f"NO OUTPUT rc={p.returncode} {stderr[-300:]}"
            )
        except subprocess.TimeoutExpired:
            p.kill()
            outs.append("HUNG: no result in 120 s, killed")
    ids = catalog.get_table("v").read().to_pydict()["id"]
    counts = collections.Counter(ids)
    duplicated = {k: n for k, n in sorted(counts.items()) if n > 1}
    missing = sorted(set(range(trial + 1)) - set(ids))
    verdict = "ok" if not duplicated and not missing else "WRONG"
    bad += verdict != "ok"
    print(
        f"trial {trial}: view has {len(ids)} rows, expected {trial + 1}; copies of duplicated ids {duplicated}; missing ids {missing}  -> {verdict}"
    )
    for o in outs:
        print("    writer:", o)
    sys.stdout.flush()

print(f"\n{bad} of {trials} trials left the view with duplicated or missing rows.")
view = catalog.get_table("v")
print("final view version:", view.version(), " rows:", view.read().count_rows())
