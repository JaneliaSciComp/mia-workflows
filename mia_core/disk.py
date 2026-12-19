"""How much room the filesystems of an installation's roots have: what `df` reads, one call per filesystem."""

from __future__ import annotations

import os
import shutil
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass
class Room:
    """The free and total bytes of the filesystem with the least free space, named by the first root on it;
    `error` names the roots that could not be read or report no size, and all of them so leaves the figures at 0."""

    free: int = 0
    total: int = 0
    root: str = ""
    error: str = ""


def room(directories: Mapping[str, Path], usage: Callable[[Path], Any] = shutil.disk_usage) -> Room:
    """The room of the fullest filesystem under `directories` (a root's name -> its directory): each filesystem
    is read once, through `usage`, and a directory that cannot be read is left out and named in `error`."""
    read: dict[int, Room] = {}
    unread = []
    for name, directory in directories.items():
        try:
            device = os.stat(directory).st_dev
            if device not in read:
                found = usage(directory)
                if not found.total:  # no figure to hold a job by, and none that may hide a fuller filesystem
                    raise OSError(0, "reports no size")
                read[device] = Room(found.free, found.total, name)
        except OSError as error:
            unread.append(f"{name}: {error.strerror or error}")
    least = min(read.values(), key=lambda found: found.free, default=Room())
    least.error = "; ".join(unread) and f"could not be read: {'; '.join(unread)}"
    return least
