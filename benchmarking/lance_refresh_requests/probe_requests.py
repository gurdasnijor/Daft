"""Count the storage requests behind each step of a scheduled refresh pass.

Per step: Lance dataset opens with their caller, namespace client calls, and
the S3 requests the server received, read from its Prometheus counters.

Needs a local SeaweedFS started with its S3 port on 17644, its metrics port on
17645, a bucket named daft-mine and the public fixture keys minioadmin. The
wall times are local. They say nothing about a remote object store; the
request counts are the result.

Usage: probe_requests.py [rounds]. After the steps it appends one row and
refreshes `rounds` more times (default 15), and prints what a pass with nothing
to do costs after each.
"""

from __future__ import annotations

import collections
import os
import re
import sys
import time
import traceback
import urllib.request
import uuid

import lance
import lance_namespace as ln

import daft
from daft.io import IOConfig, S3Config

ENDPOINT = "http://127.0.0.1:17644"
METRICS = "http://127.0.0.1:17645/metrics"
BUCKET = "daft-mine"
ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 15

daft.set_planning_config(
    default_io_config=IOConfig(
        s3=S3Config(
            endpoint_url=ENDPOINT, key_id="minioadmin", access_key="minioadmin", region_name="us-east-1", use_ssl=False
        )
    )
)

OPENS = collections.Counter()
NS = collections.Counter()
CALLS = []


def caller() -> str:
    for frame in reversed(traceback.extract_stack()[:-2]):
        f = frame.filename
        if "/daft/catalog/__lance.py" in f:
            if frame.name == "_dataset":
                continue
            return f"__lance.py:{frame.name}"
        if "/daft_lance/" in f:
            return f"daft_lance/{os.path.basename(f)}:{frame.name}"
    return "other"


_dataset = lance.dataset


def counted_dataset(*a, **k):
    OPENS[caller()] += 1
    return _dataset(*a, **k)


lance.dataset = counted_dataset
import daft.catalog.__lance as cat_mod

cat_mod.lance.dataset = counted_dataset


def wrap_ns(client):
    cls = type(client)
    for name in ("describe_table", "list_tables", "table_exists", "describe_table_version", "list_table_versions"):
        orig = getattr(cls, name, None)
        if orig is None or getattr(orig, "_counted", False):
            continue

        def make(orig, name):
            def f(self, *a, **k):
                NS[name] += 1
                return orig(self, *a, **k)

            f._counted = True
            return f

        try:
            setattr(cls, name, make(orig, name))
        except TypeError as e:
            print("cannot wrap", cls, name, e)


def s3_requests() -> collections.Counter:
    text = urllib.request.urlopen(METRICS, timeout=5).read().decode()
    out = collections.Counter()
    for m in re.finditer(r"^SeaweedFS_s3_request_total\{([^}]*)\} (\d+)", text, re.M):
        labels = dict(kv.split("=", 1) for kv in m.group(1).split(","))
        if labels.get("bucket", '""').strip('"') == BUCKET:
            out[labels["type"].strip('"')] += int(m.group(2))
    return out


@daft.func
def tag(i: int) -> int:
    CALLS.append(i)
    return i


def step(label, fn):
    OPENS.clear()
    NS.clear()
    CALLS.clear()
    time.sleep(0.3)
    before = s3_requests()
    t = time.monotonic()
    try:
        value = fn()
        if isinstance(value, list) and value and hasattr(value[0], "status"):
            value = [(r.name.split(".")[-1], r.status, round(r.seconds, 2)) for r in value]
        status = "ok  "
    except Exception as e:
        value, status = f"{type(e).__name__}: {str(e)[:300]}", "FAIL"
    wall = time.monotonic() - t
    time.sleep(0.3)
    delta = s3_requests() - before
    print(
        f"\n{status} {label}: {wall:.2f}s local  udf_inputs={sorted(CALLS)}  result={value if value is not None else ''}"
    )
    print(f"   S3 requests received: {sum(delta.values())}  {dict(sorted(delta.items()))}")
    print(f"   lance.dataset opens: {sum(OPENS.values())}  {dict(OPENS.most_common())}")
    print(f"   namespace client calls: {sum(NS.values())}  {dict(NS)}")
    sys.stdout.flush()


root = f"s3://{BUCKET}/{uuid.uuid4().hex}"
props = {"root": root}
space = "recast_scenes"
print("root:", root, " daft:", daft.__version__, " pylance:", lance.__version__)

rootcat = daft.Catalog.from_lance("dir", props)
rootcat.client.create_namespace(ln.CreateNamespaceRequest(id=[space]))
catalog = daft.Catalog.from_lance("dir", props, [space])
wrap_ns(catalog.client)
from daft_lance.namespace import get_or_create_namespace

with daft.Session() as s:
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    s.attach_function(tag)
    step("CREATE TABLE src", lambda: s.sql("CREATE TABLE src AS SELECT 1 AS id UNION ALL SELECT 2 AS id"))
    wrap_ns(get_or_create_namespace("dir", catalog.properties))
    step(
        "CREATE incremental view v",
        lambda: s.sql(
            "CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true) AS SELECT tag(id) AS id FROM src"
        ),
    )
    step(
        "CREATE dependent aggregate agg",
        lambda: s.sql("CREATE MATERIALIZED VIEW agg WITH (auto_refresh_enabled = true) AS SELECT count(*) AS n FROM v"),
    )
    step("CREATE manual view m", lambda: s.sql("CREATE MATERIALIZED VIEW m AS SELECT id FROM src"))
    step("SELECT from v", lambda: s.sql("SELECT id FROM v ORDER BY id").to_pydict()["id"])
    step("scheduled pass, nothing changed", lambda: s.refresh_materialized_views())
    step("scheduled pass, nothing changed (repeat)", lambda: s.refresh_materialized_views())
    step("INSERT one row into src", lambda: s.sql("INSERT INTO src SELECT 3 AS id"))
    step("scheduled pass, one new row", lambda: s.refresh_materialized_views())
    step("scheduled pass, nothing changed (after)", lambda: s.refresh_materialized_views())
    step("single REFRESH v, nothing changed", lambda: s.sql("REFRESH MATERIALIZED VIEW v"))
    step("list tables only", lambda: s.sql("SHOW TABLES").to_pydict())
    step("one bare open of v", lambda: catalog.get_table("v").version())

    # Does a pass with nothing to do cost more as the views age?
    idle = []
    for i in range(4, 4 + ROUNDS):
        s.sql(f"INSERT INTO src SELECT {i} AS id")
        s.refresh_materialized_views()
        time.sleep(0.3)
        before = s3_requests()
        s.refresh_materialized_views()
        time.sleep(0.3)
        idle.append(sum((s3_requests() - before).values()))
    print(f"\nrequests for a pass with nothing changed, after each of {ROUNDS} more one-row refreshes:\n   {idle}")
