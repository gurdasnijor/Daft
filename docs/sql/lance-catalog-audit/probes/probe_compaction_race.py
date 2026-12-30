"""Probe: the connector's `compact_files` on a view while another process refreshes.

A source `src`, an incremental view `v` on it and an incremental view `w` on
`v`. Each trial adds a source row and starts two separate Python processes:
one refreshes a view, the other compacts `v` with `daft_lance.compact_files`,
a set delay after the refresh starts. Two modes:

    view     the refresh is of `v`, the view being compacted
    stacked  the refresh is of `w`, whose source `v` is being compacted

After the two finish, the probe reports what each said and the rows of both
views, then refreshes `v` and `w` once more with nothing else running and
checks both again.

    probe_compaction_race.py [trials] [view|stacked] [delays]

`delays` is a comma-separated list of seconds, used in turn. The default suits
a local server, where a refresh takes a few tenths of a second. On a real
store a refresh takes seconds, so pass delays that span it. Each worker
reports when it began and ended, in seconds after the refresh's start time.

See audit_lib for the store this runs against. Bypasses: tables of more than a
few rows, where a compaction takes longer than a refresh; more than two
processes.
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
DELAYS = (0.0, 0.05, 0.1, 0.15, 0.2, 0.3)


def attach(root: str):  # type: ignore[no-untyped-def]
    catalog = daft.Catalog.from_lance("dir", {"root": root}, ["scenes"])
    s = daft.Session()
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    return catalog, s


def worker(root: str, start_at: float, what: str, origin: float) -> None:
    catalog, s = attach(root)
    time.sleep(max(0.0, start_at - time.time()))
    began = time.time()
    try:
        if what == "compact":
            from daft_lance import compact_files

            metrics = compact_files(
                table_id=["scenes", "v"],
                namespace_impl=catalog.impl,
                namespace_properties=catalog.properties,
                io_config=catalog._io_config,
            )
            out = (
                f"fragments {getattr(metrics, 'fragments_removed', '?')} -> {getattr(metrics, 'fragments_added', '?')}"
            )
        else:
            s.sql(f"REFRESH MATERIALIZED VIEW {what}")
            out = "ok"
    except Exception as e:  # reported to the parent, which prints it
        out = f"ERROR {type(e).__name__}: {str(e)[:300]}"
    print(json.dumps({"ran": what, "out": out, "from": round(began - origin, 2), "to": round(time.time() - origin, 2)}))


if len(sys.argv) > 1 and sys.argv[1] == "worker":
    worker(sys.argv[2], float(sys.argv[3]), sys.argv[4], float(sys.argv[5]))
    sys.exit(0)

trials = int(sys.argv[1]) if len(sys.argv) > 1 else 12
mode = sys.argv[2] if len(sys.argv) > 2 else "view"
if len(sys.argv) > 3:
    DELAYS = tuple(float(d) for d in sys.argv[3].split(","))
refreshed = "v" if mode == "view" else "w"
print(A.versions())
root = A.new_root("compactrace")
daft.Catalog.from_lance("dir", {"root": root}).client.create_namespace(A.ln.CreateNamespaceRequest(id=["scenes"]))  # type: ignore[attr-defined]
catalog, s = attach(root)
s.sql("CREATE TABLE src AS SELECT 0 AS id")
s.sql("CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id') AS SELECT id FROM src")
s.sql("CREATE MATERIALIZED VIEW w WITH (incremental_key = 'id') AS SELECT id FROM v")
print(f"root: {root}\none process runs REFRESH MATERIALIZED VIEW {refreshed}, the other compact_files on v\n")


def check(expected: int) -> tuple[str, bool]:
    parts, good = [], True
    for name in ("v", "w"):
        ids = catalog.get_table(name).read().to_pydict()["id"]
        counts = collections.Counter(ids)
        duplicated = {k: n for k, n in sorted(counts.items()) if n > 1}
        missing = sorted(set(range(expected)) - set(ids))
        good = good and not duplicated and not missing
        parts.append(f"{name} {len(ids)} rows, duplicated {duplicated}, missing {missing}")
    return "; ".join(parts), good


def fragments() -> int:
    return len(catalog.get_table("v")._dataset().get_fragments())


bad = stuck = 0
next_id = 1
for trial in range(1, trials + 1):
    # Give v a second fragment so that the compaction has work, then the row the race is about.
    s.sql(f"INSERT INTO src SELECT {next_id} AS id; REFRESH MATERIALIZED VIEW v")
    next_id += 1
    s.sql(f"INSERT INTO src SELECT {next_id} AS id")
    next_id += 1
    if mode == "stacked":
        s.sql("REFRESH MATERIALIZED VIEW v")
    delay = DELAYS[(trial - 1) % len(DELAYS)]
    before = fragments()
    start_at = time.time() + 4.0
    procs = [
        subprocess.Popen(
            [sys.executable, __file__, "worker", root, str(at), what, str(start_at)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for what, at in ((refreshed, start_at), ("compact", start_at + delay))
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
    after = fragments()
    try:
        s.sql("REFRESH MATERIALIZED VIEW v; REFRESH MATERIALIZED VIEW w")
        recovery = "ok"
    except Exception as e:
        recovery = f"ERROR {type(e).__name__}: {str(e)[:300]}"
        stuck += 1
    state, good = check(next_id)
    bad += not good
    print(
        f"trial {trial}: compaction starts {delay} s after the refresh; v had {before} fragments, has {after} after the race"
    )
    for o in outs:
        print("    ", o)
    print(f"    refresh of v and w afterwards: {recovery}\n    then: {state}  -> {'ok' if good else 'WRONG'}")
    sys.stdout.flush()

print(
    f"\n{bad} of {trials} trials ended with duplicated or missing rows in v or w. "
    f"{stuck} of {trials} needed more than one plain refresh afterwards."
)
