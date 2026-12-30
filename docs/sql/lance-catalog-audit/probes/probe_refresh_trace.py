"""Probe: where the requests and the time of a refresh go, call by call.

Shape: table `src` -> incremental view `clips` -> incremental view `tags`
stacked on `clips`, all made by the catalog. Each step below runs in one
session and is traced: every Lance dataset open, version checkout,
transaction read, namespace call, staged merge, commit and settings write
is recorded with the catalog line that made it, the S3 requests the server
received while it ran, and its wall time. A call's figures exclude the calls
nested inside it. What is left of a step after the traced calls is printed
as "outside the traced calls": Daft planning, the connector's scans and the
session's own work.

    probe_refresh_trace.py [detail]

With `detail`, every traced call is listed in order, not only the summary.

See audit_lib for the store this runs against. On a real object store the
request columns print 0 and the wall columns are what is measured.
"""

from __future__ import annotations

import collections
import re
import sys
import time
from typing import Any

import audit_lib as A
import lance
from daft_lance import compact_files

import daft

DETAIL = len(sys.argv) > 1 and sys.argv[1] == "detail"
A.configure()
print(A.versions())

TRACE: list[tuple[str, str, str, int, float]] = []  # kind, table, caller, requests, wall (both exclusive)
# One stack for the process: a staged merge pulls its rows from Daft on other
# threads, and the opens made there belong inside it.
STACK: list[list[float]] = []


def _table(uri: Any) -> str:
    m = re.search(r"\$([A-Za-z0-9_]+)/?$", str(uri))
    return m.group(1) if m else "?"


def _caller() -> str:
    import traceback

    names = []
    for frame in traceback.extract_stack()[:-3]:
        if frame.filename.endswith("/daft/catalog/__lance.py") and frame.name != "_dataset":
            names.append(f"{frame.name}:{frame.lineno}")
        elif "/daft_lance/" in frame.filename:
            names.append(f"daft_lance.{frame.name}")
    return " > ".join(names[-2:]) if names else "session"


def _requests() -> int:
    return sum(A.s3_requests().values())


def traced(kind: str, original: Any, table_of: Any) -> Any:
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        stack = STACK
        who = _caller()
        frame = [0, 0.0]  # requests and wall spent in nested traced calls
        stack.append(frame)
        before, started = _requests(), time.monotonic()
        try:
            return original(*args, **kwargs)
        finally:
            wall, used = time.monotonic() - started, _requests() - before
            at = next(i for i, f in enumerate(stack) if f is frame)
            del stack[at]
            if at:
                stack[at - 1][0] += used
                stack[at - 1][1] += wall
            try:
                table = table_of(args, kwargs)
            except Exception:
                table = "?"
            TRACE.append((kind, table, who, used - frame[0], wall - frame[1]))

    wrapper._audit = True  # type: ignore[attr-defined]
    return wrapper


def install(catalog: Any) -> None:
    D = lance.LanceDataset

    def by_self(args: Any, kwargs: Any) -> str:
        return _table(args[0].uri)

    def by_id(args: Any, kwargs: Any) -> str:
        return str((kwargs.get("table_id") or ["?"])[-1])

    D.__init__ = traced("open", D.__init__, by_self)  # type: ignore[method-assign]
    for name in (
        "checkout_version",
        "checkout_latest",
        "read_transaction",
        "get_transactions",
        "update_schema_metadata",
        "count_rows",
        "to_table",
    ):
        setattr(D, name, traced(name, getattr(D, name), by_self))
    D.commit = staticmethod(traced("commit", D.commit, lambda a, k: _table(getattr(a[0], "uri", a[0]))))  # type: ignore[method-assign]
    import importlib

    M = importlib.import_module("lance.dataset").MergeInsertBuilder
    M.execute_uncommitted = traced("merge staged", M.execute_uncommitted, lambda a, k: "")  # type: ignore[method-assign]
    from daft_lance.namespace import get_or_create_namespace

    for client in (catalog.client, get_or_create_namespace("dir", catalog.properties)):
        cls = type(client)
        for name in A.NS_METHODS:
            original = getattr(cls, name, None)
            if original is not None and not getattr(original, "_audit", False):
                setattr(
                    cls,
                    name,
                    traced(f"ns.{name}", original, lambda a, k: str(getattr(a[1], "id", ["?"])[-1])),
                )


root = A.new_root("trace")
daft.Catalog.from_lance("dir", {"root": root}).client.create_namespace(A.ln.CreateNamespaceRequest(id=["scenes"]))  # type: ignore[attr-defined]
catalog = daft.Catalog.from_lance("dir", {"root": root}, ["scenes"])
s = daft.Session()
s.attach_catalog(catalog, alias="store")
s.use("store")
s.sql("CREATE TABLE src AS SELECT 0 AS id")
s.sql("CREATE MATERIALIZED VIEW clips WITH (incremental_key = 'id') AS SELECT id, id * 2 AS twice FROM src")
s.sql("CREATE MATERIALIZED VIEW tags WITH (incremental_key = 'id') AS SELECT id, twice + 1 AS t FROM clips")
for i in (1, 2, 3):
    s.sql(f"INSERT INTO src SELECT {i} AS id")
    s.sql("REFRESH MATERIALIZED VIEW clips")
    s.sql("REFRESH MATERIALIZED VIEW tags")
install(catalog)
print(f"root: {root}")


def versions() -> str:
    out = []
    for t in ("src", "clips", "tags"):
        ds = lance.dataset(
            namespace_client=catalog.client, table_id=["scenes", t], storage_options=catalog._storage_options
        )
        out.append(f"{t} v{ds.version}")
    return ", ".join(out)


def step(label: str, fn: Any) -> None:
    before_versions = versions()
    TRACE.clear()
    time.sleep(0.3)
    before, started = _requests(), time.monotonic()
    try:
        value = fn()
        if isinstance(value, list) and value and hasattr(value[0], "status"):
            value = [(r.name.split(".")[-1], r.status, (r.detail or "")[:80]) for r in value]
        result = "" if value is None or hasattr(value, "collect") else f"  result={value}"
    except Exception as e:
        result = f"  FAILED {type(e).__name__}: {str(e)[:300]}"
    wall = time.monotonic() - started
    time.sleep(0.3)
    total = _requests() - before
    calls = list(TRACE)
    print(f"\n== {label}: {total} S3 requests, {wall:.2f} s wall{result}")
    print(f"   versions before: {before_versions}; after: {versions()}")
    groups: dict[tuple[str, str, str], list[float]] = collections.OrderedDict()
    for kind, table, who, used, took in calls:
        g = groups.setdefault((table, kind, who), [0, 0, 0.0])
        g[0] += 1
        g[1] += used
        g[2] += took
    print(f"   {'table':<6} {'call':<22} {'made by':<52} {'calls':>5} {'requests':>8} {'wall_s':>7}")
    for (table, kind, who), (n, used, took) in groups.items():
        print(f"   {table:<6} {kind:<22} {who:<52} {int(n):>5} {int(used):>8} {took:>7.2f}")
    in_calls, in_wall = sum(c[3] for c in calls), sum(c[4] for c in calls)
    print(f"   {'':<6} {'outside the traced calls':<75} {'':>5} {total - in_calls:>8} {wall - in_wall:>7.2f}")
    per_table: dict[str, list[float]] = collections.OrderedDict()
    for kind, table, _, used, took in calls:
        key = "open" if kind == "open" else "transaction read" if kind == "read_transaction" else "other"
        p = per_table.setdefault(f"{table or '-'} {key}", [0, 0, 0.0])
        p[0] += 1
        p[1] += used
        p[2] += took
    print(
        "   by table: " + "; ".join(f"{k} x{int(v[0])} = {int(v[1])} req, {v[2]:.2f} s" for k, v in per_table.items())
    )
    if DETAIL:
        for kind, table, who, used, took in calls:
            print(f"      {table:<6} {kind:<22} {who:<52} {used:>3} {took:>6.2f}")
    sys.stdout.flush()


def compact(table: str) -> Any:
    return str(
        compact_files(
            table_id=["scenes", table],
            namespace_impl="dir",
            namespace_properties=catalog.properties,
            io_config=catalog._io_config,
        )
    )[:80]


def run_pass() -> Any:
    return s.refresh_materialized_views(due_only=False)


def due_pass() -> Any:
    return s.refresh_materialized_views()


step("REFRESH clips, nothing new", lambda: s.sql("REFRESH MATERIALIZED VIEW clips"))
step("REFRESH tags, nothing new", lambda: s.sql("REFRESH MATERIALIZED VIEW tags"))
step(
    "ALTER both views SET auto_refresh_enabled = true",
    lambda: s.sql(
        "ALTER MATERIALIZED VIEW clips SET auto_refresh_enabled = true; "
        "ALTER MATERIALIZED VIEW tags SET auto_refresh_enabled = true"
    ),
)
step("pass over every view (due_only=False) after the ALTER, nothing new", run_pass)
step("pass over every view (due_only=False) again, nothing new", run_pass)
step("scheduled pass, due views only (the default), nothing new", due_pass)
step("REFRESH clips, nothing new, before compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW clips"))
step("REFRESH tags, nothing new, before compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW tags"))
for t in ("src", "clips", "tags"):
    step(f"compact {t}", lambda t=t: compact(t))
step("REFRESH clips, nothing new, first after compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW clips"))
step("REFRESH tags, nothing new, first after compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW tags"))
step("REFRESH clips, nothing new, second after compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW clips"))
step("REFRESH tags, nothing new, second after compaction", lambda: s.sql("REFRESH MATERIALIZED VIEW tags"))
s.sql("INSERT INTO src SELECT 4 AS id")
step("REFRESH clips, 1 new row", lambda: s.sql("REFRESH MATERIALIZED VIEW clips"))
step("REFRESH tags, 1 new row", lambda: s.sql("REFRESH MATERIALIZED VIEW tags"))
s.sql("INSERT INTO src SELECT 5 AS id")
step("scheduled pass, due views only (the default), 1 new row", due_pass)
print("\nrows:", {t: s.sql(f"SELECT count(*) AS n FROM {t}").to_pydict()["n"][0] for t in ("src", "clips", "tags")})
