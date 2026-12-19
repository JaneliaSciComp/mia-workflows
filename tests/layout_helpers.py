"""A layout for tests that have a work root and nothing else."""

from pathlib import Path

from mia_core.layout import Layout


def layout_of(work_root: str | Path) -> Layout:
    """The layout of an installation that sets `work_root` alone: every other directory at its default."""
    return Layout(work_root=Path(work_root), state_dir=Path(work_root).parent / "state")
