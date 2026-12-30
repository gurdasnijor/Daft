"""Probe: what one Lance open costs, and how often a scan repeats it.

Answers three questions with request counts from the server:
  1. Does a namespace read describe the table twice per open?
  2. What do a fresh open, a pinned open, an existing handle and a shared
     `lance.Session` each cost?
  3. How does a scan's cost grow with the number of fragments?

Local S3-compatible server only (see audit_lib). Bypasses: real latency, a REST
namespace (only the directory namespace is exercised), distributed runners.
"""

from __future__ import annotations

import audit_lib as A
import lance
import lance_namespace as ln
import pyarrow as pa
from daft_lance import read_lance
from daft_lance.utils import construct_lance_dataset_handle

import daft

A.configure()
A.install_open_counter()
print(A.versions())

import sys

# "root": tables directly under the namespace root. "child": tables in one child
# namespace, which makes the directory namespace keep a `__manifest` table.
LAYOUT = sys.argv[1] if len(sys.argv) > 1 else "root"
SPACE = ["scenes"] if LAYOUT == "child" else []
root = A.new_root(f"opencost-{LAYOUT}")
catalog = A.lance_catalog(root, SPACE[0] if SPACE else None)
client = catalog.client
props = catalog.properties
storage = catalog._storage_options
print("layout:", LAYOUT, " root:", root)
print("namespace property names:", sorted(props))


def tid(name: str) -> list[str]:
    return [*SPACE, name]


def quiet(label, fn):
    return A.step(label, fn, show_opens=False)


def make(name: str, fragments: int) -> str:
    table = pa.table({"id": list(range(10))})
    lance.write_dataset(table, namespace_client=client, table_id=tid(name), storage_options=storage, mode="create")
    for i in range(1, fragments):
        ds = lance.dataset(namespace_client=client, table_id=tid(name), storage_options=storage)
        lance.write_dataset(pa.table({"id": list(range(i * 10, i * 10 + 10))}), ds, mode="append")
    return client.describe_table(ln.DescribeTableRequest(id=tid(name))).location


uri = make("one", 1)
print("table uri:", uri)

print("\n===== 1. primitives, table with 1 fragment =====")
quiet("namespace table_exists", lambda: client.table_exists(ln.TableExistsRequest(id=tid("one"))))
quiet("namespace describe_table", lambda: client.describe_table(ln.DescribeTableRequest(id=tid("one"))).location)
quiet("lance.dataset(uri) latest, no namespace", lambda: lance.dataset(uri, storage_options=storage).version)
quiet(
    "lance.dataset(uri, version=1) pinned, no namespace",
    lambda: lance.dataset(uri, version=1, storage_options=storage).version,
)
quiet(
    "lance.dataset(namespace_client=, table_id=) latest",
    lambda: lance.dataset(namespace_client=client, table_id=tid("one"), storage_options=storage).version,
)
quiet("LanceCatalog._has_table", lambda: catalog._has_table(daft.catalog.Identifier("one")))
quiet("LanceCatalog.get_table (no table method called)", lambda: catalog.get_table("one").name)
quiet("LanceCatalog.get_table(...).version()", lambda: catalog.get_table("one").version())
quiet("LanceCatalog.get_table(...).schema()", lambda: catalog.get_table("one").schema().column_names())
quiet("LanceCatalog.get_table(...).properties()", lambda: catalog.get_table("one").properties())

print("\n===== 2. an existing handle =====")
handle = lance.dataset(namespace_client=client, table_id=tid("one"), storage_options=storage)
quiet("handle.version", lambda: handle.version)
quiet("handle.schema", lambda: handle.schema.names)
quiet("handle.latest_version", lambda: handle.latest_version)
quiet("handle.checkout_latest()", lambda: handle.checkout_latest())
quiet("handle.read_transaction(handle.version)", lambda: handle.read_transaction(handle.version).uuid)
quiet("handle.count_rows()", lambda: handle.count_rows())

print("\n===== 3. upstream daft-lance #86: one shared lance.Session per process =====")
session = lance.Session()
quiet(
    "first open with shared session (latest)",
    lambda: lance.dataset(uri, storage_options=storage, session=session).version,
)
quiet(
    "second open with shared session (latest)",
    lambda: lance.dataset(uri, storage_options=storage, session=session).version,
)
quiet(
    "third open with shared session (pinned v1)",
    lambda: lance.dataset(uri, version=1, storage_options=storage, session=session).version,
)
quiet(
    "namespace open with shared session (latest)",
    lambda: lance.dataset(
        namespace_client=client, table_id=tid("one"), storage_options=storage, session=session
    ).version,
)

print("\n===== 4. the connector's open: is the table described twice? =====")
A.step(
    "construct_lance_dataset_handle(namespace triple)",
    lambda: construct_lance_dataset_handle(
        None, io_config=A.io_config(), namespace_impl="dir", namespace_properties=props, table_id=tid("one")
    ).dataset.version,
)
A.step(
    "construct_lance_dataset_handle(uri)",
    lambda: construct_lance_dataset_handle(uri, io_config=A.io_config()).dataset.version,
)

print("\n===== 5. a full scan, by fragment count =====")
for fragments in (1, 4, 16):
    name = f"frag{fragments}"
    table_uri = make(name, fragments)
    by_ns = quiet(
        f"read_lance(namespace).collect(), {fragments} fragments",
        lambda: len(
            read_lance(
                namespace_impl="dir", namespace_properties=props, table_id=tid(name), io_config=A.io_config()
            ).collect()
        ),
    )
    by_uri = quiet(
        f"read_lance(uri).collect(), {fragments} fragments",
        lambda: len(read_lance(table_uri, io_config=A.io_config()).collect()),
    )
    plan_only = quiet(
        f"read_lance(namespace) planned, not run, {fragments} fragments",
        lambda: read_lance(
            namespace_impl="dir", namespace_properties=props, table_id=tid(name), io_config=A.io_config()
        )
        .schema()
        .column_names(),
    )
    direct = quiet(
        f"lance.dataset(uri).to_table(), {fragments} fragments (PyLance alone)",
        lambda: lance.dataset(table_uri, storage_options=storage).to_table().num_rows,
    )
    print(
        f"   SUMMARY fragments={fragments}: namespace scan {by_ns.total} requests / {len(by_ns.opens)} opens / "
        f"{by_ns.ns['describe_table']} describes; uri scan {by_uri.total} / {len(by_uri.opens)} opens; "
        f"plan only {plan_only.total}; PyLance alone {direct.total}"
    )
