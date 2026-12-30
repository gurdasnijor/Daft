"""Probe: does an incremental refresh get more expensive as the view ages?

One source table, one incremental view. Each round appends one row to the
source and runs one scheduled pass. Reported per round: S3 requests for the
INSERT, for the pass, for an unchanged pass, and for SELECT * FROM the view;
plus the number of view versions, view fragments, and objects kept under the
view's checkpoint prefix.

    probe_history_growth.py [rounds] [sql|stable|sql-flag] [compact the view every N rounds]

Local S3-compatible server only (see audit_lib). Bypasses: real latency, large
rows. Daft runs no compaction; the third argument runs the connector's
`compact_files` on the view between rounds to show what it would change.
"""

from __future__ import annotations

import sys

import audit_lib as A
import lance
from pyarrow import fs

import daft

ROUNDS = int(sys.argv[1]) if len(sys.argv) > 1 else 40
# "sql": the source is created with CREATE TABLE AS, as a Daft user would.
# "stable": the source is created with PyLance and enable_stable_row_ids=True.
# "sql-flag": CREATE TABLE AS again, with the catalog patched at run time to pass
#   Lance's enable_stable_row_ids=True for every table it creates. This is an
#   experiment on a proposed change, not the behaviour of main.
SOURCE = sys.argv[2] if len(sys.argv) > 2 else "sql"
# Compact the view with the connector's `compact_files` after every N rounds. 0: never.
COMPACT_EVERY = int(sys.argv[3]) if len(sys.argv) > 3 else 0

A.configure()
A.install_open_counter()
print(A.versions())
root = A.new_root("growth")
print("root:", root)
catalog = A.lance_catalog(root, "scenes")
s3 = fs.S3FileSystem(
    endpoint_override=A.ENDPOINT.split("://")[1],
    scheme=A.ENDPOINT.split("://")[0],
    access_key=A.KEY,
    secret_key=A.SECRET,
    region=A.REGION,
)


def checkpoint_objects() -> tuple[int, int]:
    base = root.removeprefix("s3://") + "/.daft-checkpoints"
    try:
        infos = s3.get_file_info(fs.FileSelector(base, recursive=True))
    except FileNotFoundError:
        return 0, 0
    files = [i for i in infos if i.type == fs.FileType.File]
    return len(files), sum(i.size for i in files)


def view_state() -> tuple[int, int]:
    ds = lance.dataset(
        namespace_client=catalog.client, table_id=["scenes", "v"], storage_options=catalog._storage_options
    )
    return ds.version, len(ds.get_fragments())


with daft.Session() as s:
    s.attach_catalog(catalog, alias="store")
    s.use("store")
    if SOURCE == "sql-flag":
        from daft.catalog.__lance import LanceTable

        original_write = LanceTable._write

        def write_with_stable_ids(self, df, mode, properties):  # type: ignore[no-untyped-def]
            from daft_lance import write_lance

            if properties or mode != "create":
                return original_write(self, df, mode, properties)
            write_lance(
                df,
                mode=mode,
                table_id=self.table_id,
                namespace_impl=self.catalog.impl,
                namespace_properties=self.catalog.properties,
                io_config=self.catalog._io_config,
                enable_stable_row_ids=True,
            )

        LanceTable._write = write_with_stable_ids  # type: ignore[method-assign]
    if SOURCE == "stable":
        import pyarrow as pa

        lance.write_dataset(
            pa.table({"id": pa.array([0], pa.int32())}),
            namespace_client=catalog.client,
            table_id=["scenes", "src"],
            storage_options=catalog._storage_options,
            mode="create",
            enable_stable_row_ids=True,
        )
    else:
        s.sql("CREATE TABLE src AS SELECT 0 AS id")
    source = lance.dataset(
        namespace_client=catalog.client, table_id=["scenes", "src"], storage_options=catalog._storage_options
    )
    print(f"source created by: {SOURCE}   source.has_stable_row_ids: {source.has_stable_row_ids}")
    s.sql(
        "CREATE MATERIALIZED VIEW v WITH (incremental_key = 'id', auto_refresh_enabled = true) AS SELECT id, id * 2 AS twice FROM src"
    )
    print(
        "\nround  insert  pass(1 new row)  opens  describes  pass(unchanged)  select_v  "
        "view_version  view_fragments  ckpt_objects  ckpt_bytes  pass_wall_s  idle_pass_wall_s  select_wall_s  insert_wall_s"
    )
    rows = []
    for i in range(1, ROUNDS + 1):
        insert = A.measure(lambda: s.sql(f"INSERT INTO src SELECT {i} AS id"))
        changed = A.measure(lambda: s.refresh_materialized_views())
        assert changed.error is None, changed.error
        assert [r.status for r in changed.value] == ["refreshed"], [(r.name, r.status, r.detail) for r in changed.value]
        unchanged = A.measure(lambda: s.refresh_materialized_views())
        select = A.measure(lambda: s.sql("SELECT count(*) AS n FROM v").to_pydict()["n"][0])
        assert select.value == i + 1, (select.value, select.error)
        version, fragments = view_state()
        objects, size = checkpoint_objects()
        row = (
            i,
            insert.total,
            changed.total,
            len(changed.opens),
            changed.ns["describe_table"],
            unchanged.total,
            select.total,
            version,
            fragments,
            objects,
            size,
            round(changed.wall, 2),
            round(unchanged.wall, 2),
            round(select.wall, 2),
            round(insert.wall, 2),
        )
        rows.append(row)
        if i <= 5 or i % 5 == 0:
            print(
                "  ".join(str(x).rjust(w) for x, w in zip(row, (5, 6, 15, 5, 9, 15, 8, 12, 14, 12, 10, 11, 16, 13, 13)))
            )
            sys.stdout.flush()
        if COMPACT_EVERY and i % COMPACT_EVERY == 0:
            from daft_lance import compact_files

            compacted = A.measure(
                lambda: compact_files(
                    table_id=["scenes", "v"],
                    namespace_impl=catalog.impl,
                    namespace_properties=catalog.properties,
                    io_config=catalog._io_config,
                )
            )
            assert compacted.error is None, compacted.error
            version, fragments = view_state()
            print(
                f"      compact_files on the view after round {i}: {compacted.total} requests, "
                f"{round(compacted.wall, 2)} s; view now version {version}, {fragments} fragments"
            )

    first, last = rows[0], rows[-1]
    n = last[0] - first[0]
    print(
        f"\nGROWTH per round over {n} rounds: pass with one new row {(last[2] - first[2]) / n:+.2f} requests, "
        f"unchanged pass {(last[5] - first[5]) / n:+.2f}, SELECT {(last[6] - first[6]) / n:+.2f}, "
        f"INSERT {(last[1] - first[1]) / n:+.2f}, checkpoint objects {(last[9] - first[9]) / n:+.2f}"
    )
    print(f"Round 1: pass {first[2]} requests. Round {last[0]}: pass {last[2]} requests.")

    import collections

    print(f"\nLast pass with one new row, by request type: {dict(sorted(changed.requests.items()))}")
    print(f"Last pass, namespace calls: {dict(sorted(changed.ns.items()))}")
    print("Last pass, dataset opens by caller:")
    for who, count in collections.Counter(who for who, _, _ in changed.opens).most_common():
        print(f"   {count:3d}  {who}")

    # What the checkpoint prefix holds, one line per checkpoint, oldest first.
    base = root.removeprefix("s3://") + "/.daft-checkpoints"
    infos = [
        i
        for i in s3.get_file_info(fs.FileSelector(base, recursive=True, allow_not_found=True))
        if i.type == fs.FileType.File
    ]
    per: dict[str, dict[str, int]] = collections.defaultdict(lambda: collections.Counter())
    born: dict[str, int] = {}
    for info in infos:
        _, checkpoint, *rest = info.path.removeprefix(base + "/").split("/")
        per[checkpoint][rest[0]] += 1
        born[checkpoint] = min(born.get(checkpoint, info.mtime_ns), info.mtime_ns)
    print(
        f"\nCheckpoint prefix: {len(infos)} objects in {len(per)} checkpoints. Key files per checkpoint, oldest first:"
    )
    print("  ", [per[c]["keys"] for c in sorted(per, key=born.get)])
    print("   staged-file objects per checkpoint:", [per[c]["files"] for c in sorted(per, key=born.get)])
