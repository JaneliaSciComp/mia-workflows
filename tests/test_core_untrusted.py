from mia_core.untrusted import loads, neutralize, read_untrusted, text, texts, write_atomic


def test_moved_helpers_behave_as_before(tmp_path):
    assert neutralize("a <!-- x --> ghp_abcdef", token=None) == "a &lt;!-- x --> [redacted]"
    assert loads("[1]") == [1] and loads("nope") is None and loads(None) is None
    assert (
        text(None) == ""
        and text("x" * 10, 3) == "xx…"
        and text("xxx", 3) == "xxx"
        and texts("a") == ["a"]
        and texts(None) == []
    )
    write_atomic(tmp_path / "d" / "f", "hi")
    assert (tmp_path / "d" / "f").read_text() == "hi" and not list((tmp_path / "d").glob(".*tmp"))
    (tmp_path / "job").mkdir()
    (tmp_path / "job" / "out.json").write_text("{}")
    assert read_untrusted(tmp_path / "job", "out.json", 100) == "{}"
    (tmp_path / "job" / "link").symlink_to(tmp_path / "job" / "out.json")
    assert read_untrusted(tmp_path / "job", "link", 100) is None


def test_write_atomic_never_writes_through_a_link_a_job_left(tmp_path):
    outside = tmp_path / "outside"
    outside.write_text("mine")
    job = tmp_path / "job"
    job.mkdir()
    (job / ".stage.json.tmp").symlink_to(outside)  # the temp name a job could once predict
    (job / "stage.json").symlink_to(outside)
    write_atomic(job / "stage.json", "theirs")
    assert outside.read_text() == "mine"
    assert (job / "stage.json").read_text() == "theirs" and not (job / "stage.json").is_symlink()


def test_old_import_sites_still_work():
    import mia_core.untrusted as core
    from autodev.activities import neutralize as a
    from autodev.jobs import read_untrusted as b
    from mia_data.activities import _loads
    from mia_data.activities import write_atomic as c

    assert a is core.neutralize and b is core.read_untrusted and c is core.write_atomic and _loads is core.loads


KEY = "sk-TESTKEY0000000000000000"  # the shape of a gateway's key and of OpenAI's


def test_a_keys_shape_is_redacted_in_the_text_a_job_wrote_and_its_bytes_are_left(tmp_path):
    (tmp_path / "out.json").write_text(f'{{"reason": "used {KEY}", "{KEY}": 1}}')
    assert read_untrusted(tmp_path, "out.json", 1000) == '{"reason": "used [redacted]", "[redacted]": 1}'
    assert read_untrusted(tmp_path, "out.json", 1000, tail=True) == '{"reason": "used [redacted]", "[redacted]": 1}'
    assert KEY.encode() in read_untrusted(tmp_path, "out.json", 1000, binary=True)
    assert neutralize(f"key {KEY}.") == "key [redacted]."


def test_a_key_after_an_escape_of_the_files_own_notation_is_redacted(tmp_path):
    """In a JSON file a line break before a key is the two characters of its escape, whose letter is no start
    of a word."""
    written = f'{{"note": "it holds:\\n{KEY}", "tab": "x\\t{KEY}", "code": "\\u000a{KEY}"}}'
    assert f"\\n{KEY}" in written and f"\\u000a{KEY}" in written
    (tmp_path / "out.json").write_text(written)
    assert read_untrusted(tmp_path, "out.json", 1000) == (
        '{"note": "it holds:\\n[redacted]", "tab": "x\\t[redacted]", "code": "\\u000a[redacted]"}'
    )
    assert KEY not in neutralize(written)


def test_what_only_resembles_a_key_is_left_alone(tmp_path):
    plain = "sk-short task-1234567890123456789012 highs_lows.csv disk-0123456789abcdefghij0123"
    (tmp_path / "log").write_text(plain)
    assert read_untrusted(tmp_path, "log", 1000) == plain and neutralize(plain) == plain
