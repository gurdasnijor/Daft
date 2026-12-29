# ruff: noqa: I002
# isort: dont-add-import: from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from daft.checkpoint import CheckpointConfig
    from daft.logical.builder import LogicalPlanBuilder


def attach_checkpoint(
    builder: "LogicalPlanBuilder",
    checkpoint: "CheckpointConfig | None",
) -> "LogicalPlanBuilder":
    """Attach a checkpoint config to the current scan's `Source` node.

    Shared by every reader that exposes ``checkpoint=``. The checkpoint
    rewrite rule operates on any `Source` node, so this attach point is
    reader-agnostic — `read_parquet`, `read_csv`, `read_iceberg`, etc.
    all use the same wiring.

    No-op when ``checkpoint`` is ``None``.
    """
    if checkpoint is None:
        return builder
    return builder.with_checkpoint(checkpoint._inner)
