import asyncio
import json

import httpx
import pytest
import respx

from autodev.github import GitHub, GitHubError

API = "https://api.github.com"
R = "/repos/o/r"


@pytest.fixture
def gh():
    sleeps, now = [], [1000.0]

    async def fake_sleep(s):  # a wait passes at once, and the client's clock moves by it
        sleeps.append(s)
        now[0] += s

    g = GitHub("o/r", lambda: "tok", writes_per_second=1000, sleep=fake_sleep, clock=lambda: now[0])
    g.sleeps = sleeps
    return g


@respx.mock
async def test_secondary_rate_limit_backoff(gh):
    route = respx.post(f"{API}{R}/issues/1/comments").mock(
        side_effect=[
            httpx.Response(403, json={"message": "You have exceeded a secondary rate limit"}),
            httpx.Response(403, headers={"retry-after": "7"}, json={"message": "slow down"}),
            httpx.Response(201, json={"id": 1}),
        ]
    )
    assert (await gh.comment(1, "hi"))["id"] == 1
    assert route.call_count == 3
    assert gh.sleeps == [60.0, 7.0]
    assert route.calls[0].request.headers["authorization"] == "Bearer tok"


@respx.mock
async def test_primary_rate_limit_waits_for_reset(gh, monkeypatch):
    monkeypatch.setattr("time.time", lambda: 1000.0)
    respx.get(f"{API}{R}/issues/5").mock(
        side_effect=[
            httpx.Response(403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "1030"}),
            httpx.Response(200, json={"number": 5}),
        ]
    )
    assert (await gh.get_issue(5))["number"] == 5
    assert gh.sleeps == [31.0]


@respx.mock
async def test_a_rate_limit_holds_the_next_request_and_the_wait_doubles_until_one_passes(gh):
    limited = httpx.Response(403, json={"message": "You have exceeded a secondary rate limit"})
    respx.post(f"{API}{R}/issues/1/comments").mock(return_value=limited)
    route = respx.get(f"{API}{R}/issues/5").mock(side_effect=[limited, httpx.Response(200, json={"number": 5})])
    with pytest.raises(GitHubError, match="gave up"):
        await gh.request("POST", f"{R}/issues/1/comments", json={"body": "hi"}, attempts=1)
    assert gh.sleeps == []  # the caller that gave up did not sit out the wait: the next request does
    assert (await gh.get_issue(5))["number"] == 5
    # the minute the first answer asked for, before anything is sent; then twice that
    assert gh.sleeps == [60.0, 120.0] and route.call_count == 2
    respx.get(f"{API}{R}/issues/6").mock(side_effect=[limited, httpx.Response(200, json={"number": 6})])
    await gh.get_issue(6)
    assert gh.sleeps[2:] == [60.0]  # an answer that passed starts the backoff over


@respx.mock
async def test_rate_limit_answers_to_requests_sent_together_count_as_one(gh):
    limited = httpx.Response(403, json={"message": "You have exceeded a secondary rate limit"})
    for number in (5, 6, 7):
        respx.get(f"{API}{R}/issues/{number}").mock(side_effect=[limited, httpx.Response(200, json={})])
    await asyncio.gather(*(gh.get_issue(number) for number in (5, 6, 7)))
    assert max(gh.sleeps) == 60.0  # one minute for the three, not one that doubled twice


@respx.mock
async def test_plain_403_is_an_error(gh):
    respx.get(f"{API}{R}/issues/5").mock(return_value=httpx.Response(403, json={"message": "Resource not accessible"}))
    with pytest.raises(GitHubError) as e:
        await gh.get_issue(5)
    assert e.value.status == 403


@respx.mock
async def test_write_throttle(monkeypatch):
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    g = GitHub("o/r", lambda: "t", writes_per_second=1.0, sleep=fake_sleep)
    respx.post(f"{API}{R}/issues/1/comments").mock(return_value=httpx.Response(201, json={}))
    await g.comment(1, "a")
    await g.comment(1, "b")
    assert len(sleeps) == 1 and 0.9 < sleeps[0] <= 1.0


@respx.mock
async def test_writes_sent_at_once_are_spaced_one_gap_apart():
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    g = GitHub("o/r", lambda: "t", writes_per_second=1.0, sleep=fake_sleep)
    respx.post(f"{API}{R}/issues/1/comments").mock(return_value=httpx.Response(201, json={}))
    await asyncio.gather(*(g.comment(1, text) for text in "abc"))
    assert sorted(sleeps) == [pytest.approx(1, abs=0.1), pytest.approx(2, abs=0.1)]


@respx.mock
async def test_label_event_and_actor(gh):
    respx.get(f"{API}{R}/issues/3/events").mock(
        return_value=httpx.Response(
            200,
            json=[
                {"id": 1, "event": "labeled", "label": {"name": "x"}, "actor": {"login": "a"}, "created_at": "t1"},
                {"id": 2, "event": "labeled", "label": {"name": "x"}, "actor": {"login": "b"}, "created_at": "t2"},
                {"id": 3, "event": "labeled", "label": {"name": "y"}, "actor": {"login": "c"}, "created_at": "t3"},
            ],
        )
    )
    assert await gh.label_event(3, "x") == ("b", "2", "t2")
    assert await gh.label_actor(3, "x") == "b"
    assert await gh.label_event(3, "z") == (None, None, None)


@respx.mock
async def test_create_issue(gh):
    route = respx.post(f"{API}{R}/issues").mock(return_value=httpx.Response(201, json={"number": 9}))
    assert (await gh.create_issue("t", "b", ["l"]))["number"] == 9
    assert json.loads(route.calls[0].request.content) == {"title": "t", "body": "b", "labels": ["l"]}


@respx.mock
async def test_edit_comment(gh):
    route = respx.patch(f"{API}{R}/issues/comments/2").mock(return_value=httpx.Response(200, json={"id": 2}))
    assert (await gh.edit_comment(2, "new"))["id"] == 2
    assert json.loads(route.calls[0].request.content) == {"body": "new"}


@respx.mock
async def test_set_status_and_statuses_throttled():
    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    g = GitHub("o/r", lambda: "t", writes_per_second=1.0, sleep=fake_sleep)
    route = respx.post(f"{API}{R}/statuses/abc").mock(return_value=httpx.Response(201, json={}))
    await g.set_status("abc", "ctx", "success", "d" * 200, "http://u")
    await g.set_status("abc", "ctx", "failure", "d", None)
    assert json.loads(route.calls[0].request.content) == {
        "state": "success",
        "context": "ctx",
        "description": "d" * 140,
        "target_url": "http://u",
    }
    assert len(sleeps) == 1
    respx.get(f"{API}{R}/commits/abc/status").mock(
        return_value=httpx.Response(200, json={"statuses": [{"context": "c"}]})
    )
    assert await g.statuses("abc") == [{"context": "c"}]


@respx.mock
async def test_dir_sha(gh):
    route = respx.get(f"{API}{R}/contents/a/b").mock(
        return_value=httpx.Response(
            200, json=[{"name": "c", "type": "dir", "sha": "S1"}, {"name": "d", "type": "file", "sha": "S2"}]
        )
    )
    assert await gh.dir_sha("a/b/c", "main") == "S1"
    assert route.calls[0].request.url.params["ref"] == "main"
    assert await gh.dir_sha("a/b/d", "main") is None  # a file, not a dir
    assert await gh.dir_sha("a/b/zz", "main") is None
    respx.get(f"{API}{R}/contents/q").mock(return_value=httpx.Response(404, json={}))
    assert await gh.dir_sha("q/c", "main") is None


@respx.mock
async def test_get_file(gh):
    route = respx.get(f"{API}{R}/contents/a.txt").mock(return_value=httpx.Response(200, content=b"raw"))
    assert await gh.get_file("a.txt", "main") == b"raw"
    assert route.calls[0].request.headers["accept"] == "application/vnd.github.raw"
    respx.get(f"{API}{R}/contents/none").mock(return_value=httpx.Response(404, json={}))
    assert await gh.get_file("none", "main") is None


@respx.mock
async def test_ref_prs_and_files(gh):
    respx.get(f"{API}{R}/git/ref/heads/br").mock(return_value=httpx.Response(200, json={"object": {"sha": "S"}}))
    assert await gh.get_ref_sha("br") == "S"
    route = respx.get(f"{API}{R}/pulls").mock(return_value=httpx.Response(200, json=[{"number": 1}]))
    assert await gh.list_prs() == [{"number": 1}]
    p = route.calls[0].request.url.params
    assert (p["state"], p["sort"], p["direction"], p["per_page"]) == ("all", "updated", "desc", "50")
    f = respx.get(f"{API}{R}/pulls/7/files").mock(
        return_value=httpx.Response(200, json=[{"filename": "snippets/a.py"}])
    )
    assert await gh.pr_files(7) == ["snippets/a.py"]
    assert f.calls[0].request.url.params["per_page"] == "100"


@respx.mock
async def test_ensure_branch_noop_second_time(gh):
    respx.get(f"{API}{R}/git/ref/heads/g").mock(
        side_effect=[httpx.Response(404, json={}), httpx.Response(200, json={"object": {"sha": "c"}})]
    )
    respx.post(f"{API}{R}/git/trees").mock(return_value=httpx.Response(201, json={"sha": "t"}))
    commits = respx.post(f"{API}{R}/git/commits").mock(return_value=httpx.Response(201, json={"sha": "c"}))
    refs = respx.post(f"{API}{R}/git/refs").mock(return_value=httpx.Response(201, json={}))
    assert await gh.ensure_branch("g") is True
    assert await gh.ensure_branch("g") is False
    assert commits.call_count == 1 and refs.call_count == 1


@respx.mock
async def test_a_branch_is_made_from_another_branchs_head_once(gh):
    respx.get(f"{API}{R}/git/ref/heads/mia/fix/rec-1").mock(
        side_effect=[httpx.Response(404, json={}), httpx.Response(200, json={"object": {"sha": "m"}})]
    )
    respx.get(f"{API}{R}/git/ref/heads/main").mock(return_value=httpx.Response(200, json={"object": {"sha": "m"}}))
    refs = respx.post(f"{API}{R}/git/refs").mock(return_value=httpx.Response(201, json={}))
    assert await gh.branch_from("mia/fix/rec-1", "main") is True
    assert await gh.branch_from("mia/fix/rec-1", "main") is False
    assert [json.loads(call.request.content) for call in refs.calls] == [
        {"ref": "refs/heads/mia/fix/rec-1", "sha": "m"}
    ]


@respx.mock
async def test_put_file_replaces_a_file_and_commits_nothing_for_the_same_bytes(gh):
    path = f"{API}{R}/contents/datasets/2D/x/rec-1.yaml"
    old = {"sha": "old-blob", "content": "b2xk", "encoding": "base64"}  # "old"
    new = {"sha": "new-blob", "content": "bmV3", "encoding": "base64"}  # "new"
    respx.get(path).mock(side_effect=[httpx.Response(200, json=old), httpx.Response(200, json=new)])
    put = respx.put(path).mock(return_value=httpx.Response(200, json={}))
    assert await gh.put_file("datasets/2D/x/rec-1.yaml", b"new", "mia/fix/rec-1", "fix") is True
    assert await gh.put_file("datasets/2D/x/rec-1.yaml", b"new", "mia/fix/rec-1", "fix") is False
    assert [json.loads(call.request.content) for call in put.calls] == [
        {"message": "fix", "branch": "mia/fix/rec-1", "content": "bmV3", "sha": "old-blob"}
    ]


@respx.mock
async def test_put_file_makes_a_file_the_branch_does_not_have(gh):
    path = f"{API}{R}/contents/new.yaml"
    respx.get(path).mock(return_value=httpx.Response(404, json={}))
    put = respx.put(path).mock(return_value=httpx.Response(201, json={}))
    assert await gh.put_file("new.yaml", b"new", "b", "m") is True
    assert json.loads(put.calls[0].request.content) == {"message": "m", "branch": "b", "content": "bmV3"}


@respx.mock
async def test_check_runs_of_a_commit(gh):
    runs = [{"name": "validate", "conclusion": "failure"}]
    respx.get(f"{API}{R}/commits/abc/check-runs").mock(return_value=httpx.Response(200, json={"check_runs": runs}))
    assert await gh.check_runs("abc") == runs


@respx.mock
async def test_upsert_file_skips_existing(gh):
    respx.get(f"{API}{R}/contents/a/f.json").mock(
        side_effect=[httpx.Response(404, json={}), httpx.Response(200, json={"sha": "x"})]
    )
    put = respx.put(f"{API}{R}/contents/a/f.json").mock(return_value=httpx.Response(201, json={}))
    assert await gh.upsert_file("a/f.json", b"{}", "b", "m") is True
    assert await gh.upsert_file("a/f.json", b"{}", "b", "m") is False
    assert put.call_count == 1
    assert json.loads(put.calls[0].request.content) == {"message": "m", "branch": "b", "content": "e30="}


@respx.mock
async def test_conditional_get_replaces_cached_etag_on_change(gh):
    route = respx.get(f"{API}{R}/pulls/5").mock(
        side_effect=[
            httpx.Response(200, json={"n": 1}, headers={"etag": '"a"'}),
            httpx.Response(200, json={"n": 2}, headers={"etag": '"b"'}),
            httpx.Response(304),
        ]
    )
    assert [(await gh.get_pr(5))["n"] for _ in range(3)] == [1, 2, 2]
    assert "if-none-match" not in route.calls[0].request.headers
    assert [c.request.headers["if-none-match"] for c in route.calls[1:]] == ['"a"', '"b"']
