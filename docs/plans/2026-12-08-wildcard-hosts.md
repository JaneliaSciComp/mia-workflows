# A host family is approved once: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** The debugger can ask for `*.<domain>` for a dataset, a person approves it at the next Start, and that
dataset's jobs then reach every host under the domain.

**Architecture:** A pattern is a kind of host name that travels through the existing path unchanged: noted for
the dataset, listed by `/hosts/missing`, appended to `approved-hosts.jsonl`, granted by `granted_hosts`, carried
in `JobSpec.allow_hosts` and `MIA_HARNESS_ALLOWED_HOSTS`. It changes form in exactly one place, where the csub
request is built (`*.X` becomes `X`: csub takes exact names and its sandbox proxy lets a named domain's
subdomains through). The harness matches `*.` entries by suffix.

**Tech stack:** Python 3.12, pytest, pixi. Two repositories: mia-snippets (the harness, Task 1) and this one.

**Spec:** [`docs/specs/2026-12-08-wildcard-hosts.md`](../specs/2026-12-08-wildcard-hosts.md)

## Global constraints

- A pattern is `*.` followed by a name `HOST_RE` (`mia_core/hosts.py`) matches; nothing else containing `*` is one.
- A pattern nobody approved reaches no job; a pattern reaches only the dataset it is noted for.
- Never a pattern whose domain is a GitHub host, an IP literal, or equal to or above one of the deployment's own hosts.
- No change to csub, to the page's modules, to any dataclass in `models.py`, or to workflow code.
- The harness change is the suffix match and nothing else; `STAGE_VERSION` stays.
- Each repository's work is on a branch `wildcard-hosts` in a worktree; nothing is merged or pushed without the
  user's word. Run only the tests named in each task, then `pixi run lint` and `pixi run typecheck` once at the end.
- No real paths or user names in tracked files; comments say what the code does.

## Review focus

1. A hand-written `*.X` in the base policy without `X`: the pattern must read as missing so the page offers it
   and the approval adds `X` (Task 2, `test_a_pattern_is_missing_until_its_domain_is_allowed_too`).
2. `approved-hosts.jsonl` holding a pattern line must not raise `PolicyError` on read, or no policy generates
   (Task 2, `test_an_approved_pattern_is_read_back`).
3. A pattern that looks like one but is not (`*.com`, `*dl.example.org`, `a.*.example.org`, `*.*.example.org`)
   is dropped at noting and refused at approval (Tasks 2 and 3).
4. `*.X` must not match `X` itself or `evilX` in the harness and in `covered` (Tasks 1 and 2).
5. Transfer rows of `uc1.X` must be kept for a job whose csub hosts hold `X`, or the host's throughput page
   shows nothing for the family (Task 4, `test_rows_of_a_host_under_an_allowed_domain_are_kept`).

---

### Task 1: The harness allows a host under a `*.` entry (mia-snippets)

**Files:** worktree of `~/dev/mia-snippets` on a new branch `wildcard-hosts` from `dev`.
- Modify: `harness/src/mia_harness/io.py` (`IO._offline`, `IO._send`), `SPEC.md` (the `HostNotAllowed` paragraph)
- Test: `harness/tests/test_io.py`

**Interfaces:**
- Produces: `IO.allows(host: str) -> bool`: `host` (lowercase) is in `allowed_hosts`, or ends with `.X` for an
  entry `*.X`. `MIA_HARNESS_ALLOWED_HOSTS` may hold `*.X` entries.

- [ ] **Step 1: Write the failing tests**

```python
def test_a_host_under_an_allowed_pattern_is_allowed_and_one_beside_it_is_not(make_io):
    io = make_io()
    io.allowed_hosts = {"www.example.org", "*.dl.example.org"}
    assert io.allows("www.example.org") and io.allows("uc1.dl.example.org") and io.allows("a.b.dl.example.org")
    assert not io.allows("dl.example.org") and not io.allows("evildl.example.org")
    assert not io.allows("dl.example.org.evil.invalid") and not io.allows("")


def test_a_redirect_beside_an_allowed_pattern_is_refused_before_the_request(server, make_io):
    server.redirects["/r"] = "http://evildl.example.invalid/x"
    io = make_io()
    io.allowed_hosts |= {"*.dl.example.invalid"}
    with pytest.raises(HostNotAllowed) as e:
        io.fetch(server.url("/r"))
    assert e.value.host == "evildl.example.invalid"
```

- [ ] **Step 2: Run them:** `pixi run pytest harness/tests/test_io.py -k "pattern" -q`. Expected: FAIL, `IO` has no `allows`.
- [ ] **Step 3: Implement `IO.allows`** and use it in `_offline` and in `_send`'s per-hop check, in place of the
  two `not in self.allowed_hosts` tests.
- [ ] **Step 4: SPEC.md:** one sentence where `HostNotAllowed` is described: an allowed entry `*.<domain>` allows
  every host under the domain; a person approved it for this dataset.
- [ ] **Step 5: Run** `pixi run pytest harness/tests/test_io.py harness/tests/test_fetch.py -q`. Expected: PASS.
- [ ] **Step 6: Commit** `harness: an allowed entry *.<domain> allows every host under it`.

### Task 2: Patterns in `mia_core.hosts`

**Files:**
- Modify: `mia_core/hosts.py`
- Test: `tests/test_core_hosts.py`

**Interfaces (produces):**
- `pattern_domain(host: str) -> str | None`: `X` when `host` is `*.X` and `HOST_RE` matches `X`; else None.
- `is_host_or_pattern(host: str) -> bool`: `HOST_RE` matches it, or `pattern_domain` is not None.
- `covered(host: str, pattern: str) -> bool`: `pattern` is `*.X` and `host` ends with `.X` (never `X` itself).
- `csub_hosts(hosts: Sequence[str]) -> list[str]`: each pattern as its domain, the rest as they are, order
  kept, without repeats.
- `missing_hosts`: unchanged for names; a pattern is missing unless the patterns match both it and its domain.
- `approved_hosts`, `approve_hosts`: take patterns (`approve_hosts` refuses one whose domain is an IP literal).
- `_render`: for an approved pattern, adds `*.X` and `X`, each only if the base does not already match it.

- [ ] **Step 1: Write the failing tests** (the `base` fixture's `allowed_hosts` is `["zenodo.org", "*.huggingface.co"]`)

```python
PATTERN = "*.dl.dropboxusercontent.com"


@pytest.mark.parametrize("bad", ["*.com", "*dl.example.org", "a.*.example.org", "*.*.example.org", "*", "*."])
def test_only_a_star_label_before_a_host_name_is_a_pattern(bad):
    assert pattern_domain(bad) is None and not is_host_or_pattern(bad)
    assert pattern_domain(PATTERN) == "dl.dropboxusercontent.com" and is_host_or_pattern(PATTERN)


def test_a_pattern_covers_what_is_under_its_domain_only():
    assert covered("uc1.dl.dropboxusercontent.com", PATTERN) and covered("a.b.dl.dropboxusercontent.com", PATTERN)
    assert not covered("dl.dropboxusercontent.com", PATTERN) and not covered("xdl.dropboxusercontent.com", PATTERN)
    assert not covered("uc1.dl.dropboxusercontent.com", "dl.dropboxusercontent.com")


def test_csub_gets_a_patterns_domain():
    assert csub_hosts(["zenodo.org", PATTERN, "dl.dropboxusercontent.com"]) == ["zenodo.org", "dl.dropboxusercontent.com"]


def test_a_pattern_is_missing_until_its_domain_is_allowed_too():
    assert missing_hosts([PATTERN], ["zenodo.org"]) == [PATTERN]
    assert missing_hosts([PATTERN], [PATTERN]) == [PATTERN]  # a hand-written pattern without its domain
    assert missing_hosts([PATTERN, "uc1.dl.dropboxusercontent.com"], [PATTERN, "dl.dropboxusercontent.com"]) == []


def test_an_approved_pattern_renders_both_entries_and_is_read_back(base, policy_dir):
    added = approve_hosts(base, policy_dir, [PATTERN], by="page", kind="data", number=1)
    assert added == [PATTERN] and approved_hosts(policy_dir) == [PATTERN]
    assert allowed_patterns(policy_dir)[-2:] == [PATTERN, "dl.dropboxusercontent.com"]
    assert approve_hosts(base, policy_dir, [PATTERN], by="page", kind="data", number=1) == []


def test_a_pattern_the_base_already_covers_adds_only_what_lacks(base, policy_dir):
    approve_hosts(base, policy_dir, ["*.cdn.huggingface.co"], by="page", kind="data", number=1)
    assert allowed_patterns(policy_dir) == ["zenodo.org", "*.huggingface.co"]  # both forms match the base's pattern


@pytest.mark.parametrize("bad", ["*.com", "*.10.0.0.1", "a.*.example.org"])
def test_an_unapprovable_pattern_is_refused_before_anything_is_written(base, policy_dir, bad):
    with pytest.raises(PolicyError):
        approve_hosts(base, policy_dir, [bad], by="page", kind="data", number=1)
    assert not (policy_dir / "approved-hosts.jsonl").exists()
```

- [ ] **Step 2: Run:** `pixi run pytest tests/test_core_hosts.py -q`. Expected: the new tests FAIL (names not defined).
- [ ] **Step 3: Implement** the six items of Interfaces. `missing_hosts` keeps its signature and its one-line rule
  for names; `approved_hosts` validates each line with `is_host_or_pattern`.
- [ ] **Step 4: Run** the file again. Expected: PASS, the existing tests included.
- [ ] **Step 5: Commit** `hosts: an approval may be a pattern *.<domain>`.

### Task 3: A pattern is noted, listed and approved (buffer-api)

**Files:**
- Modify: `mia_buffers/hosts.py` (`_never_approved`, `group`, `check`), `mia_buffers/api.py` (`_put_refused_hosts`),
  `mia_data/binding.py` (`granted_hosts`)
- Test: `tests/test_buffers_hosts.py`, `tests/test_buffers_api.py`, `tests/test_mia_binding.py`

**Interfaces:**
- Consumes: `pattern_domain`, `is_host_or_pattern`, `covered` (Task 2).
- Produces:
  - `HostCheck.never_approved(host: str) -> str | None` (renamed from `_never_approved`, callers updated). For
    a pattern it judges the domain: a GitHub host (`raw.githubusercontent.com` is no exception for a pattern),
    an IP literal, or a domain equal to an own host or above one (`covered(own, pattern)`).
  - `HostCheck.group`: keeps patterns; for each record drops the names one of that record's patterns covers.
  - `HostCheck.check`: accepts a needed pattern; the refusal for anything else reads
    `is not an approvable hostname or pattern (lowercase, no port)`.
  - `PUT /datasets/<record>/hosts`: keeps a pattern only when `never_approved` is None (skipped when the service
    has no `HostCheck`) and the record's noted names, this call's included, hold a name `<one label>.<domain>`.
  - `granted_hosts`: its GitHub filter judges a pattern by its domain.

- [ ] **Step 1: Write the failing tests.** In `tests/test_buffers_api.py`, with the file's existing service fixture
  and worker-token helper for `PUT /datasets/<record>/hosts` (bodies and expected `hosts` are exact):

```python
PATTERN = "*.dl.dropboxusercontent.com"
UC1 = "uc1.dl.dropboxusercontent.com"

def test_a_pattern_with_no_sibling_name_noted_is_dropped  # PUT {"hosts": [PATTERN]} -> {"hosts": []}
def test_a_pattern_is_kept_beside_a_name_it_was_refused   # PUT {"hosts": [UC1, PATTERN]} -> {"hosts": [PATTERN, UC1]}
def test_a_pattern_is_kept_after_an_earlier_refusal       # PUT [UC1], then PUT [PATTERN] -> [PATTERN, UC1]
def test_a_pattern_two_labels_above_the_refused_name_is_dropped  # PUT [UC1, "*.dropboxusercontent.com"] -> [UC1]
def test_a_pattern_over_one_label_or_a_github_host_is_dropped
    # PUT ["a.com", "*.com", "x.github.com", "*.github.com"] -> ["a.com", "x.github.com"]
def test_a_noted_pattern_is_listed_missing_without_the_names_it_covers
    # after PUT [UC1, PATTERN]: POST /hosts/missing {"records": [record]} lists PATTERN for the record and not UC1
def test_a_dataset_go_approves_a_noted_pattern
    # a go with approve_hosts [PATTERN] is accepted; approved-hosts.jsonl holds it; /hosts/missing no longer lists it
def test_a_pattern_no_dataset_of_the_run_noted_is_refused  # go with approve_hosts ["*.example.org"] -> 422
```

  In `tests/test_buffers_hosts.py`: `test_a_pattern_that_covers_an_own_host_is_never_approved` (own host
  `mia.example.org`: `never_approved("*.example.org")` and `never_approved("*.mia.example.org")` both give a
  reason, since csub is handed the domain; `never_approved("*.data.example.org")` is None). In `tests/test_mia_binding.py`:
  `test_a_noted_pattern_is_granted_once_the_policy_allows_it_and_its_domain`
  (`granted_hosts({"hosts": [UC1, PATTERN]}, [PATTERN, "dl.dropboxusercontent.com"]) == [UC1, PATTERN]` in noted
  order; with patterns `[]` it is `[]`).

- [ ] **Step 2: Run:** `pixi run pytest tests/test_buffers_api.py tests/test_buffers_hosts.py tests/test_mia_binding.py -q -k "pattern"`. Expected: FAIL.
- [ ] **Step 3: Implement** the Interfaces items.
- [ ] **Step 4: Run** the three files whole. Expected: PASS.
- [ ] **Step 5: Commit** `buffer-api: a dataset's noted hosts may hold a pattern it was refused a name under`.

### Task 4: A job carries both forms

**Files:**
- Modify: `autodev/jobs.py` (the `request` built in `CsubJobs.submit`), `autodev/agent.py` (`agent_hosts`),
  `mia_core/transfers.py` (`collect`)
- Test: `tests/test_autodev_jobs.py`, `tests/test_autodev_agent.py`, `tests/test_core_transfers.py`,
  `tests/test_mia_jobspec.py`, `tests/test_buffers_jobspec.py`

**Interfaces:**
- Consumes: `csub_hosts`, `is_host_or_pattern`, `pattern_domain` (Task 2).
- Produces:
  - The csub request's `allow_hosts` is `csub_hosts(spec.allow_hosts)`; `spec.allow_hosts` and
    `MIA_HARNESS_ALLOWED_HOSTS` keep the pattern.
  - `agent_hosts` passes a named pattern the policy allows (`is_host_or_pattern`; IP and GitHub judged on the
    domain), and counts `MAX_JOB_HOSTS` over `csub_hosts` of the result.
  - `collect` keeps a row whose host is one of `allow_hosts` or under one of them (the proxy's rule: a name and
    its subdomains).

- [ ] **Step 1: Write the failing tests**

```python
# tests/test_autodev_jobs.py, with the file's fake client
def test_a_pattern_goes_to_csub_as_its_domain_and_stays_in_the_spec
    # spec.allow_hosts ["zenodo.org", "*.dl.example.org"], env MIA_HARNESS_ALLOWED_HOSTS "zenodo.org,*.dl.example.org"
    # -> submitted request allow_hosts == ["zenodo.org", "dl.example.org"], its env value unchanged

# tests/test_mia_jobspec.py
def test_with_hosts_carries_a_granted_pattern_into_the_harness_list
    # with_hosts(spec with allow_hosts ["zenodo.org"], ["*.dl.example.org"]) ->
    # allow_hosts ["*.dl.example.org", "zenodo.org"], env MIA_HARNESS_ALLOWED_HOSTS "*.dl.example.org,zenodo.org"
def test_a_job_with_an_unapproved_pattern_is_refused_before_submission
    # check_hosts_allowed(spec with ["*.dl.example.org"], ["zenodo.org"]) raises HostsNotAllowed

# tests/test_buffers_jobspec.py
def test_a_stage_job_carries_a_granted_pattern_into_the_harness_list
    # the stage job's spec built from hosts ["zenodo.org", "*.dl.example.org"] keeps both in allow_hosts and in
    # MIA_HARNESS_ALLOWED_HOSTS

# tests/test_autodev_agent.py
def test_an_issue_named_pattern_the_policy_allows_reaches_the_reader_job
    # agent_hosts(["pypi.org"], ["*.dl.example.org", "*.github.com", "*.other.org"],
    #             ["pypi.org", "*.dl.example.org", "dl.example.org", "*.github.com", "github.com"])
    #   == ["pypi.org", "*.dl.example.org"]

# tests/test_core_transfers.py
def test_rows_of_a_host_under_an_allowed_domain_are_kept
    # allow_hosts ["dl.example.org"]: a row of uc1.dl.example.org is kept, one of evildl.example.org is dropped
```

- [ ] **Step 2: Run** the five files with `-k "pattern or under_an_allowed"`. Expected: FAIL (the jobspec tests may
  pass already: they pin behaviour Task 2 gave; keep them).
- [ ] **Step 3: Implement** the three Interfaces items.
- [ ] **Step 4: Run** the five files whole. Expected: PASS.
- [ ] **Step 5: Commit** `jobs: a granted pattern goes to csub as its domain and to the harness as it is`.

### Task 5: The debugger asks, and the docs say so

**Files:**
- Modify: `mia_data/prompts/advise.md`, `mia_data/prompts/debug.md`, `AGENTS.md` (Only a person's click approves a
  host), `docs/development.md` (the two paragraphs on approvals and on hosts learned from a refusal)
- Test: the prompt tests that already render `advise.md` and `debug.md` (`pixi run pytest tests -q -k "prompt"`)

- [ ] **Step 1: Prompts.** In both, the `blocked` example's `hosts` line becomes
  `"hosts": ["<each host the harness refused with host_not_allowed, or the pattern below; leave out when there is none>"]`,
  and this paragraph follows the `blocked` block:

  > A host that makes a new server name for each download cannot be approved by name: the next round is refused
  > the next name. You see it when the hosts this dataset was refused, in the timeline, in the job files or in
  > your own probes, come from the same redirect and differ only in their first label
  > (`uc1a2b.dl.example.org`, `uc9f8e.dl.example.org`). Then ask for the family instead: list
  > `*.dl.example.org` in `hosts` beside the names you saw, and name those names and the redirect in
  > `diagnosis`. One refused name is not a family; probe the same URL once more before you decide. A name that
  > stays the same is asked for as it is.

- [ ] **Step 2: AGENTS.md.** In "Only a person's click approves a host": after the list of hosts a run needs, add
  that a dataset's noted hosts may hold a pattern `*.<domain>` which the debugger asked for and which
  buffer-api kept because the dataset's jobs were refused a name directly under it; that the generated policy
  holds the pattern and its domain; and that a job gets the pattern for the harness and the domain for csub
  (`csub_hosts`).
- [ ] **Step 3: docs/development.md.** Replace "A pattern or a host wanted before any run is added to the base
  policy by hand." with the same facts in the doc's words, and say that a pattern for every dataset is still a
  hand edit of the base policy, written with its domain beside it.
- [ ] **Step 4: Run** `pixi run pytest tests -q -k "prompt"`, then `pixi run lint` and `pixi run typecheck`. Expected: clean.
- [ ] **Step 5: Commit** `debugger: ask for *.<domain> when a host names a server per download`.

### Task 6: Rollout on dev (each step on the user's word)

- [ ] Merge the snippets branch onto snippets `dev`, push `dev` to the fork, merge it into the fork's `main`,
  pull dev's harness checkout. The harness goes first.
- [ ] Merge `wildcard-hosts` onto `dev` here, `mia restart`, check pending activities and `bjobs` before and after.
- [ ] Remove both worktrees and branches.
- [ ] Live check (spec §6): Start `figshare-24937092-linajea-drosophila-embryo-tracks`; the debugger ends
  `blocked` asking for `*.dl.dropboxusercontent.com`; the next Start lists the pattern and none of the `uc…`
  names; approve it; the round's jobs read the files.
