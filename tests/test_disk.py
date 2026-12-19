"""The free space of the roots jobs fill, read once per filesystem (`mia_core.disk`)."""

from collections import namedtuple
from pathlib import Path

from mia_core.disk import room

Reading = namedtuple("Reading", "total used free")
OTHER = Path("/proc")  # a directory every Linux host has on a filesystem of its own


def test_two_roots_on_one_filesystem_are_read_once(tmp_path):
    read = []

    def usage(path):
        read.append(path)
        return Reading(100, 60, 40)

    found = room({"work_root": tmp_path, "raw_root": tmp_path}, usage)
    assert (found.free, found.total, found.root, found.error) == (40, 100, "work_root", "") and read == [tmp_path]


def test_the_filesystem_with_the_least_free_space_decides(tmp_path):
    readings = {tmp_path: Reading(1000, 100, 900), OTHER: Reading(500, 490, 10)}
    found = room({"work_root": tmp_path, "staged_root": OTHER, "raw_root": tmp_path}, readings.__getitem__)
    assert (found.free, found.total, found.root, found.error) == (10, 500, "staged_root", "")


def test_a_root_that_cannot_be_read_is_named_and_skipped(tmp_path):
    def usage(path):
        if path == OTHER:
            raise OSError("stale file handle")
        return Reading(100, 60, 40)

    found = room({"work_root": tmp_path, "staged_root": OTHER, "raw_root": tmp_path / "gone"}, usage)
    assert (found.free, found.total, found.root) == (40, 100, "work_root")
    assert "staged_root" in found.error and "raw_root" in found.error and "work_root" not in found.error
    none = room({"staged_root": OTHER}, usage)
    assert (none.free, none.total, none.root) == (0, 0, "") and "staged_root" in none.error
    assert room({}, usage) == room({})  # nothing to read: no figure, and no error


def test_a_filesystem_that_says_it_has_no_size_is_named_and_never_counted(tmp_path):
    readings = {tmp_path: Reading(1000, 950, 50), OTHER: Reading(0, 0, 0)}
    found = room({"work_root": tmp_path, "staged_root": OTHER}, readings.__getitem__)
    assert (found.free, found.total, found.root) == (50, 1000, "work_root") and "staged_root" in found.error
