"""Shared instrumentation for the Lance catalog audit probes.

Every probe here is a component check against a throwaway local S3-compatible
server (SeaweedFS 4.59, `weed mini`). It is not R2 or AWS S3: request counts
carry over, wall times and consistency behaviour do not.

Counted per step:
  * S3 requests the server received, from its Prometheus counter
    `SeaweedFS_s3_request_total`, filtered to the probe's bucket.
  * Lance dataset opens: every `lance.LanceDataset.__init__`, which covers
    `lance.dataset(...)` and direct constructor calls. Each open records the
    version asked for and the version obtained.
  * Lance namespace client calls, by method name.

Environment (all optional):
  AUDIT_S3_ENDPOINT   default http://127.0.0.1:17744
  AUDIT_S3_METRICS    default http://127.0.0.1:17745/metrics; "none" when the
                      store has no request counter to read (a real object store)
  AUDIT_S3_BUCKET     default audit
  AUDIT_S3_PREFIX     default empty; a key prefix inside the bucket, ending in "/"
  AUDIT_S3_REGION     default us-east-1
  AUDIT_S3_KEY_VAR, AUDIT_S3_SECRET_VAR
                      names of the environment variables that hold the
                      credentials; default: the local server's fixture pair

On a real object store there is no per-prefix request counter, so every
request count prints as 0 and only wall times and results are meaningful.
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
from collections.abc import Callable
from typing import Any

import lance
import lance_namespace as ln

import daft
from daft.io import IOConfig, S3Config

ENDPOINT = os.environ.get("AUDIT_S3_ENDPOINT", "http://127.0.0.1:17744")
METRICS = os.environ.get("AUDIT_S3_METRICS", "http://127.0.0.1:17745/metrics")
BUCKET = os.environ.get("AUDIT_S3_BUCKET", "audit")
PREFIX = os.environ.get("AUDIT_S3_PREFIX", "")
REGION = os.environ.get("AUDIT_S3_REGION", "us-east-1")
# The default pair is the local server's public fixture. A real store's
# credentials are read from the environment variables named here and are
# never printed.
KEY = os.environ.get(os.environ.get("AUDIT_S3_KEY_VAR", ""), "minioadmin")
SECRET = os.environ.get(os.environ.get("AUDIT_S3_SECRET_VAR", ""), "minioadmin")

OPENS: list[tuple[str, Any, Any]] = []  # (caller, version asked, version obtained)
NS: collections.Counter[str] = collections.Counter()


def io_config() -> IOConfig:
    return IOConfig(
        s3=S3Config(
            endpoint_url=ENDPOINT,
            key_id=KEY,
            access_key=SECRET,
            region_name=REGION,
            use_ssl=ENDPOINT.startswith("https"),
        )
    )


def configure() -> None:
    daft.set_planning_config(default_io_config=io_config())


def versions() -> str:
    import daft_lance

    return (
        f"daft {daft.__version__} ({os.path.dirname(daft.__file__)})  pylance {lance.__version__}  "
        f"lance-namespace {getattr(ln, '__version__', '?')}  daft_lance from {os.path.dirname(daft_lance.__file__)}"
    )


def _caller() -> str:
    """Innermost frame in the catalog or the connector that led to this call."""
    for frame in reversed(traceback.extract_stack()[:-2]):
        f = frame.filename
        if f.endswith("/daft/catalog/__lance.py"):
            if frame.name == "_dataset":
                continue
            return f"__lance.py:{frame.name}:{frame.lineno}"
        if "/daft_lance/" in f:
            return f"daft_lance/{os.path.basename(f)}:{frame.name}:{frame.lineno}"
    return "probe"


def install_open_counter() -> None:
    if getattr(lance.LanceDataset.__init__, "_audit", False):
        return
    original = lance.LanceDataset.__init__

    def counted(self: Any, uri: Any, version: Any = None, *args: Any, **kwargs: Any) -> None:
        who = _caller()
        original(self, uri, version, *args, **kwargs)
        OPENS.append((who, version, self.version))

    counted._audit = True  # type: ignore[attr-defined]
    lance.LanceDataset.__init__ = counted  # type: ignore[method-assign]


NS_METHODS = (
    "describe_table",
    "table_exists",
    "list_tables",
    "declare_table",
    "drop_table",
    "describe_table_version",
    "list_table_versions",
    "create_table_version",
    "create_namespace",
    "namespace_exists",
)


def install_namespace_counter(client: Any) -> None:
    cls = type(client)
    for name in NS_METHODS:
        original = getattr(cls, name, None)
        if original is None or getattr(original, "_audit", False):
            continue

        def make(original: Any, name: str) -> Any:
            def counted(self: Any, *a: Any, **k: Any) -> Any:
                NS[name] += 1
                return original(self, *a, **k)

            counted._audit = True  # type: ignore[attr-defined]
            return counted

        setattr(cls, name, make(original, name))


def s3_requests(bucket: str = BUCKET) -> collections.Counter[str]:
    if METRICS == "none":
        return collections.Counter()
    text = urllib.request.urlopen(METRICS, timeout=5).read().decode()
    out: collections.Counter[str] = collections.Counter()
    for m in re.finditer(r"^SeaweedFS_s3_request_total\{([^}]*)\} (\d+)", text, re.M):
        labels = dict(kv.split("=", 1) for kv in m.group(1).split(","))
        if labels.get("bucket", '""').strip('"') == bucket:
            out[labels["type"].strip('"')] += int(m.group(2))
    return out


class Measured:
    def __init__(self) -> None:
        self.requests: collections.Counter[str] = collections.Counter()
        self.opens: list[tuple[str, Any, Any]] = []
        self.ns: collections.Counter[str] = collections.Counter()
        self.wall = 0.0
        self.value: Any = None
        self.error: BaseException | None = None

    @property
    def total(self) -> int:
        return sum(self.requests.values())


def measure(fn: Callable[[], Any]) -> Measured:
    """Run `fn` and return what it cost. The sleeps let the server's counter settle."""
    m = Measured()
    OPENS.clear()
    NS.clear()
    time.sleep(0.3)
    before = s3_requests()
    started = time.monotonic()
    try:
        m.value = fn()
    except Exception as e:
        m.error = e
    m.wall = time.monotonic() - started
    time.sleep(0.3)
    m.requests = s3_requests() - before
    m.opens = list(OPENS)
    m.ns = collections.Counter(NS)
    return m


def step(label: str, fn: Callable[[], Any], show_opens: bool = True) -> Measured:
    m = measure(fn)
    value = m.value
    if isinstance(value, list) and value and hasattr(value[0], "status"):
        value = [(r.name.split(".")[-1], r.status) for r in value]
    status = "ok  " if m.error is None else "FAIL"
    result = value if m.error is None else f"{type(m.error).__name__}: {str(m.error)[:400]}"
    print(f"\n{status} {label}: {m.wall:.2f}s local wall  result={'' if result is None else result}")
    print(f"   S3 requests received: {m.total}  {dict(sorted(m.requests.items()))}")
    print(f"   namespace calls: {sum(m.ns.values())}  {dict(sorted(m.ns.items()))}")
    by_caller = collections.Counter(who for who, _, _ in m.opens)
    print(f"   dataset opens: {len(m.opens)}  {dict(by_caller.most_common())}")
    if show_opens and m.opens:
        print("   opens in order (caller, version asked -> obtained):")
        for who, asked, got in m.opens:
            print(f"      {who}  {asked} -> {got}")
    sys.stdout.flush()
    return m


def new_root(tag: str) -> str:
    return f"s3://{BUCKET}/{PREFIX}{tag}-{uuid.uuid4().hex[:12]}"


def lance_catalog(root: str, space: str | None = None) -> daft.Catalog:
    """A Lance catalog on `root`, the way a user attaches one. Counts its namespace calls."""
    props = {"root": root}
    if space is None:
        catalog = daft.Catalog.from_lance("dir", props)
    else:
        daft.Catalog.from_lance("dir", props).client.create_namespace(ln.CreateNamespaceRequest(id=[space]))  # type: ignore[attr-defined]
        catalog = daft.Catalog.from_lance("dir", props, [space])
    install_namespace_counter(catalog.client)  # type: ignore[attr-defined]
    from daft_lance.namespace import get_or_create_namespace

    install_namespace_counter(get_or_create_namespace("dir", catalog.properties))  # type: ignore[attr-defined]
    return catalog
