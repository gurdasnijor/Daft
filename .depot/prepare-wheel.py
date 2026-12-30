"""Set the build checkout's package version and select the locked Lance connector."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import tomllib


def load(name: str) -> dict:
    return tomllib.loads(Path(name).read_text())


# A changing workspace version invalidates every local crate. Only releases
# need a unique package version. PR artifacts record their exact SHA in SOURCES.
old = load("Cargo.toml")["workspace"]["package"]["version"]
version = old.split("+")[0] + "+" + sys.argv[1]
for path in map(Path, ("Cargo.toml", "Cargo.lock")):
    path.write_text(path.read_text().replace(f'version = "{old}"', f'version = "{version}"'))

(url,) = (p["source"]["git"] for p in load("uv.lock")["package"] if p["name"] == "daft-lance" and "git" in p["source"])
repo, revision = url.split("#")
with open(os.environ["GITHUB_ENV"], "a") as env:
    print(f"CONNECTOR=git+{repo.split('?')[0]}@{revision}", file=env)
    print(f"VERSION={version}", file=env)
    if sys.argv[1] == "pr":
        print(f"RUSTUP_TOOLCHAIN={load('rust-toolchain.toml')['toolchain']['channel']}", file=env)
