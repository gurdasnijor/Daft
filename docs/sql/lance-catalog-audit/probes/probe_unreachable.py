"""Probe: how long each storage path takes to fail when S3 does not answer.

Three kinds of dead endpoint, each tried through the three stacks a Lance
catalog statement uses:

    lance      PyLance namespace + dataset open (what `get_table().version()` does)
    daft       Daft's own S3 client, through the checkpoint store the
               incremental path opens with the same IOConfig
    pass       `Session.refresh_materialized_views()`, the scheduled pass

Endpoints:

    refused    nothing listens on the port
    stalled    a listener accepts the connection and never answers
    blackhole  an address that drops packets (10.255.255.1)

Every step runs in its own process and is killed after LIMIT seconds, so a
hang is reported as a hang, with the time it was given.

Uses no object store at all: every endpoint is dead on purpose. The S3
settings are the defaults a user gets from `IOConfig(s3=S3Config(endpoint_url=,
key_id=, access_key=))`; no timeout or retry setting is passed.
"""

from __future__ import annotations

import json
import socket
import subprocess
import sys
import threading
import time

LIMIT = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[1] != "step" else 600


def step(kind: str, endpoint: str) -> None:
    import daft
    from daft.io import IOConfig, S3Config

    io = IOConfig(
        s3=S3Config(endpoint_url=endpoint, key_id="k", access_key="s", region_name="us-east-1", use_ssl=False)
    )
    daft.set_planning_config(default_io_config=io)
    began = time.time()
    try:
        if kind == "daft":
            daft.CheckpointStore("s3://dead/ckpt", io_config=io).list_checkpoints()
        else:
            catalog = daft.Catalog.from_lance("dir", {"root": "s3://dead/root"})
            if kind == "lance":
                catalog.get_table("t").version()
            else:
                with daft.Session() as s:
                    s.attach_catalog(catalog, alias="store")
                    s.use("store")
                    s.refresh_materialized_views()
        out = "returned without error"
    except Exception as e:
        out = f"{type(e).__name__}: {' '.join(str(e).split())[:260]}"
    print(json.dumps({"wall": round(time.time() - began, 1), "out": out}))


if len(sys.argv) > 1 and sys.argv[1] == "step":
    step(sys.argv[2], sys.argv[3])
    sys.exit(0)

import audit_lib as A

print(A.versions())
print(f"each step is killed after {LIMIT} s\n")

# refused: a port the OS just handed out and we closed again.
probe = socket.socket()
probe.bind(("127.0.0.1", 0))
refused_port = probe.getsockname()[1]
probe.close()

# stalled: accept and hold every connection, never send a byte.
listener = socket.socket()
listener.bind(("127.0.0.1", 0))
listener.listen(256)
held = []


def hold() -> None:
    while True:
        conn, _ = listener.accept()
        held.append(conn)


threading.Thread(target=hold, daemon=True).start()
endpoints = {
    "refused": f"http://127.0.0.1:{refused_port}",
    "stalled": f"http://127.0.0.1:{listener.getsockname()[1]}",
    "blackhole": "http://10.255.255.1:9",
}
wanted = sys.argv[1].split(",") if len(sys.argv) > 1 else list(endpoints)

running = []
for name in wanted:
    for kind in ("lance", "daft", "pass"):
        p = subprocess.Popen(
            [sys.executable, __file__, "step", kind, endpoints[name]],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        running.append((name, kind, p, time.time()))

for name, kind, p, began in running:
    try:
        stdout, stderr = p.communicate(timeout=max(1.0, LIMIT - (time.time() - began)))
        line = (
            stdout.strip().splitlines()[-1]
            if stdout.strip()
            else json.dumps({"out": f"no output, rc={p.returncode}: {stderr[-200:]}"})
        )
        r = json.loads(line)
        print(f"{name:10s} {kind:6s} failed after {r.get('wall', '?'):>6} s   {r['out']}")
    except subprocess.TimeoutExpired:
        p.kill()
        print(f"{name:10s} {kind:6s} HUNG: no result after {LIMIT} s, killed")
    sys.stdout.flush()
print(f"\nconnections the stalled listener is still holding: {len(held)}")
