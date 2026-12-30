from __future__ import annotations

import random
from pathlib import Path

import pytest

import daft
from tests.conftest import get_tests_daft_runner_name


@pytest.mark.skipif(get_tests_daft_runner_name() == "ray", reason="local only test")
@pytest.mark.parametrize("buffer_size", [64, 4096, None])
def test_seeks_and_reads_match_a_python_file(tmp_path: Path, buffer_size):
    """The same seeks and reads give the same bytes and positions as Python's own file object."""
    data = random.Random(7).randbytes(50_000)
    path = tmp_path / "data.bin"
    path.write_bytes(data)

    # A decoder's opening moves: read, seek to the end for the size, seek back, read on.
    steps = [("read", 1000), ("seek", -1, 2), ("seek", 1000, 0), ("read", 1000)]
    # A read that starts past the end returns nothing.
    steps += [("seek", len(data) + 10, 0), ("read", 10)]
    rng = random.Random(11)
    for _ in range(200):
        steps.append(
            rng.choice(
                [
                    ("read", rng.choice([1, 100, 5000])),
                    ("seek", rng.randrange(len(data) + 100), 0),
                    ("seek", rng.randrange(3000), 1),
                    ("seek", -rng.randrange(3000), 2),
                ]
            )
        )

    with daft.File(str(path)).open(buffer_size=buffer_size) as mine, open(path, "rb") as theirs:
        for step in steps:
            if step[0] == "seek":
                assert mine.seek(*step[1:]) == theirs.seek(*step[1:]), step
            else:
                got = mine.read(step[1])
                expected = theirs.read(step[1])
                # A read may return fewer bytes than asked for, and none only at the end.
                assert expected.startswith(got) and (got or not expected), step
                theirs.seek(mine.tell())
            assert mine.tell() == theirs.tell(), step
