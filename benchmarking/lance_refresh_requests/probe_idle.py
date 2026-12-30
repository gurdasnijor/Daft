"""Wall time of refreshes with nothing new, and with 3 new rows, for one wheel.
argv: label, root (local directory or s3://...). Stand-in function that sleeps 1 s per row; no real models."""
import importlib.metadata as m, os, sys, time
import daft, lance_namespace as ln
from daft.io import IOConfig, S3Config

label, root = sys.argv[1], sys.argv[2]
if root.startswith("s3://"):
    with daft.planning_config_ctx(default_io_config=IOConfig(s3=S3Config.from_env().replace(endpoint_url=os.environ["AWS_ENDPOINT"]))):
        cat = daft.Catalog.from_lance("dir", {"root": root}, ["ns"])
else:
    cat = daft.Catalog.from_lance("dir", {"root": root}, ["ns"])
cat.client.create_namespace(ln.CreateNamespaceRequest(id=["ns"]))
from together_lib import running, work

@daft.func
def slow_a(id: str) -> str: return work("a", id)
@daft.func
def slow_c(x: str) -> str: return work("c", x)

s = daft.Session(); s.attach_catalog(cat, alias="store"); s.use("store")
for f in (slow_a, slow_c): s.attach_function(f)
print(f"[{label}] daft {m.version('daft')} | root {root.split('://')[0] if '://' in root else 'local disk'}")
s.sql("CREATE TABLE src (id STRING)")
W = "WITH (incremental_key = 'id', auto_refresh_enabled = true)"
s.sql(f"CREATE MATERIALIZED VIEW va {W} AS SELECT id, slow_a(id) AS x FROM src")
s.sql(f"CREATE MATERIALIZED VIEW vc {W} AS SELECT id, slow_c(x) AS y FROM va")
n = [0]
def add():
    n[0] += 1
    s.attach_view(daft.from_pydict({"id": [f"{n[0]}-{i}" for i in range(3)]}), f"new{n[0]}")
    s.sql(f"INSERT INTO src SELECT id FROM new{n[0]}")
def timed(label, fn, times=1):
    secs = []
    for _ in range(times):
        running["calls"] = 0; t = time.perf_counter()
        try: out = fn()
        except Exception as e: out = f"FAILED {type(e).__name__}: {str(e)[:200]}"
        secs.append(time.perf_counter() - t)
    counts = {v: s.sql(f"SELECT count(*) AS n FROM {v}").to_pylist()[0]["n"] for v in ("va", "vc")}
    print(" ".join(f"{x:6.2f}s" for x in secs) + f"  {label} | rows {counts}" + (f" -> {out}" if out else ""))
RA, RC = "REFRESH MATERIALIZED VIEW va", "REFRESH MATERIALIZED VIEW vc"
add(); timed("REFRESH va; REFRESH vc, 3 new rows", lambda: s.sql(f"{RA}; {RC}") and None)
timed("REFRESH va, nothing new (3 times)", lambda: s.sql(RA) and None, 3)
timed("REFRESH va; REFRESH vc, nothing new (3 times)", lambda: s.sql(f"{RA}; {RC}") and None, 3)
add(); timed("REFRESH va, 3 new rows", lambda: s.sql(RA) and None)
timed("REFRESH vc, 3 new rows", lambda: s.sql(RC) and None)
timed("scheduled pass, nothing new (3 times)", lambda: [(r.name, r.status, round(r.seconds, 1)) for r in s.refresh_materialized_views()], 3)
add(); timed("scheduled pass, 3 new rows", lambda: [(r.name, r.status, round(r.seconds, 1)) for r in s.refresh_materialized_views()])
s2 = daft.Session(); s2.attach_catalog(cat, alias="store"); s2.use("store")
for f in (slow_a, slow_c): s2.attach_function(f)
s, _ = s2, s
timed("new session: REFRESH va, nothing new (3 times)", lambda: s.sql(RA) and None, 3)
