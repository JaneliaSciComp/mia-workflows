# Models through the institution's gateway — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for
> tracking.

**Goal:** With a `gateway` block in `mia.yaml`, every agent job and judge reaches its model through the
institution's LiteLLM with a key read from a mounted file, no job is given the Claude Code login, and a crop
judge can be a named model that is compared with the judge of today.

**Architecture:** The job builders stay as they are and keep marking an agent job with `agent="claude"`. One
function, applied where every job is submitted (`CsubJobs.submit`), turns such a job into a gateway job: no
Claude mode, two read-only directory mounts, a command prefix that reads the key, the gateway's host added
last. Hosts, the scrub, cost booking and the repair agent's finding each change in the one place that
decides them today. A named judge is a small standard-library program run as a job.

**Tech Stack:** Python 3 (pydantic config models, Temporal activities), csub job requests, pytest. No new
dependency.

**Spec:** `docs/specs/2026-12-21-provider-keys.md` (v0.5). Section numbers below are the spec's.

## Global Constraints

- Work is on the branch `api-keys` in its worktree. Task 1 starts by merging `dev` into it. Nothing is
  merged onto `dev` and no service is restarted without the user's word (Checkpoint A).
- An installation with no `gateway` block behaves exactly as today. Every task's tests include that case.
- No workflow code changes: no new activity, no new command in a history. `test_replay_*` stay green
  untouched. Activity result dataclasses gain no field.
- The key's value is read only by: the job's own command, `mia up`, and the buffers worker's question to
  the gateway. It is in no job request, command, environment that csub carries, record, activity argument
  or result.
- No real path, host or account name in a tracked file: the grep of `AGENTS.md` (No real paths or
  hostnames in tracked files) over `git diff dev` is empty. Tests use `gateway.example.org` and a made-up
  key `sk-TESTKEY0000000000000000`.
- A document of the page changes in the commit that changes what it describes: `admin.html` (setting up the
  gateway, the key file, the rollout checklist), `reference.html` (the `gateway` block, hosts that are never
  approved, `judge-compare`), `architecture.html` (how a job is given a model), `guide.html` (named judges).
- Run only the tests that cover a change while building it; the whole suite, lint and typecheck before
  Checkpoint A and before Checkpoint B.
- Style as `AGENTS.md`: descriptive names, a plain line on each module, class and non-obvious function,
  comments say what the code does.

## Review Focus

1. **A key replaced while services run.** The buffers worker and every new job read the new key with no
   restart. Test in Task 4 (`models()` reads the file on each call).
2. **A key file with a trailing newline or spaces**, as `cat >` leaves it. The command and `models()` strip
   it. Tests in Tasks 2 and 4.
3. **A job that is not an agent's with a gateway configured** (crop, verify, stage). It gets neither mount
   nor host. Test in Task 2.
4. **A ledger row that already approves the gateway's or a vendor's host**, written before the gateway was
   configured. It approves nothing and is left out of the generated policy. Test in Task 3.
5. **An evidence file a judge program cannot send** (an interlaced PNG, a file over the limit, a listed file
   that is missing). No request is made and the verdict is an `escalate` naming the file. Test in Task 10.

---

## File structure

| File | Responsibility after this plan |
| --- | --- |
| `mia_core/config.py` | `GatewayCfg`, `NamedJudgeCfg`, `JudgeCfg.judges`, `GateCfg.by`, `AutonomyCfg.booked` |
| `mia_core/gateway.py` (new) | Asking the gateway for its model list with the key; the two errors |
| `autodev/jobs.py` | `through_gateway`, applied in `CsubJobs.submit` |
| `mia_core/hosts.py` | `VENDOR_HOSTS`; the generated policy with the gateway's host, refusing closed hosts |
| `mia_buffers/hosts.py` | `HostCheck.closed_hosts`: never approved, never usable |
| `mia_ops/services.py` | `mia up`'s checks of the block, the two files and the policy; the buffers worker's bind |
| `mia_core/untrusted.py`, `mia_core/jobrecord.py`, `autodev/gitops.py` | The scrub's three places |
| `mia_buffers/repair.py`, `mia_buffers/sweep.py` | The finding `gateway` |
| `mia_core/judge/schema.py` | The coverage rule and the parser's limit |
| `mia_data/gallery.py` | One builder of a crop set's evidence |
| `mia_core/judge/request.py` (new) | The judge program: one request, the 8-bit copy, the presented digest |
| `mia_data/compare.py` (new), `mia_data/cli.py` | `collect-judge-set --judged`, `judge-compare`, the report |
| `mia_core/judge/eval.py`, `mia judge eval` | Removed |

---

### Task 1: The `gateway` block

**Files:**
- Modify: `mia_core/config.py`, `autodev/config.py` (`Config.gateway`, `AgentCfg.api_key_env` removed),
  `mia_data/config.py` (`Config.gateway`), `autodev/agent.py` (the two `ANTHROPIC_API_KEY` env entries
  removed), `mia_ops/services.py:516` (the `api_key_env` refusal removed), `mia.yaml.example`,
  `mia_buffers/ui/reference.html`
- Test: `tests/test_core_config.py`, `tests/test_autodev_config.py`

**Interfaces:**
- Produces: `class GatewayCfg(BaseModel)` in `mia_core/config.py` with `url: str`, `key_file: Path`,
  `claude_code: Path`, and the property `host -> str` (the URL's host name, lower case). `key_file` and
  `claude_code` come out expanded and absolute, as `ServiceCfg.token_file` does.
- Produces: `Config.gateway: GatewayCfg | None = None` on autodev's and mia-data's `Config` (mia-buffers
  inherits it). `gateway` is a shared top-level section of `mia.yaml`.

- [ ] **Step 1: Merge `dev` into the branch.** `git merge dev` in the worktree; run
  `pixi run pytest tests/test_core_config.py -q` to see the branch is sound.
- [ ] **Step 2: Write the failing tests** in `tests/test_core_config.py`:

```python
def test_gateway_block():
    cfg = GatewayCfg(url="https://gateway.example.org", key_file="~/k/key", claude_code="/opt/cc/claude")
    assert cfg.host == "gateway.example.org"
    assert cfg.key_file.is_absolute() and "~" not in str(cfg.key_file)

@pytest.mark.parametrize("bad", [
    {"url": "http://gateway.example.org"},          # not https
    {"url": "https://gateway.example.org/v1"},      # a path: the routes are appended by their users
    {"url": "https://10.0.0.5"},                    # an IP address
    {"claude_code": "/opt/cc/claude-2.1"},          # the file is named `claude`: its directory joins PATH
])
def test_gateway_block_refused(bad):
    with pytest.raises(ValueError):
        GatewayCfg(**{"url": "https://gateway.example.org", "key_file": "/k/key", "claude_code": "/c/claude", **bad})
```

  and in `tests/test_autodev_config.py`: a config with `gateway` and no `agent.max_budget_usd` is refused
  ("a gateway makes agent.max_budget_usd required"); a config with `agent.api_key_env` is refused as an
  unknown field.
- [ ] **Step 3: Run them**: `pixi run pytest tests/test_core_config.py tests/test_autodev_config.py -q`.
  Expected: FAIL, `GatewayCfg` not defined.
- [ ] **Step 4: Implement** `GatewayCfg` with its validators, the two `Config.gateway` fields, the autodev
  validator, and remove `api_key_env` with its three uses.
- [ ] **Step 5: Document** the block in `mia.yaml.example` (commented out) and in `reference.html`.
- [ ] **Step 6: Run the tests again.** Expected: PASS. Also `pixi run pytest tests/test_autodev_agent.py -q`.
- [ ] **Step 7: Commit**: `config: the gateway block`.

### Task 2: An agent job through the gateway

**Files:**
- Modify: `autodev/jobs.py`, `autodev/agent.py:299`, `mia_data/cli.py:346,370`, `mia_buffers/cli.py:154,408`
  (each `CsubJobs(...)` gains `gateway=cfg.gateway`), `mia_buffers/ui/architecture.html`
- Test: `tests/test_autodev_jobs.py`

**Interfaces:**
- Consumes: `GatewayCfg` (Task 1).
- Produces: `through_gateway(spec: JobSpec, gateway: GatewayCfg | None) -> JobSpec` in `autodev/jobs.py`;
  `CsubJobs.__init__(..., gateway: GatewayCfg | None = None)`.

`through_gateway` returns `spec` unchanged when `gateway` is None or `spec.agent != "claude"`. Otherwise it
returns a copy with:

- `agent=None`;
- `ro_mounts` plus `str(gateway.key_file.parent)` and `str(gateway.claude_code.parent)`, each once;
- `allow_hosts` plus `gateway.host` as its last entry, once. `env` is not touched, so
  `MIA_HARNESS_ALLOWED_HOSTS` never names the gateway;
- `command` with these lines before it (paths through `shlex.quote`):

```sh
export PATH=<claude_code's directory>:"$PATH"
export ANTHROPIC_BASE_URL=<url> CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC=1
ANTHROPIC_AUTH_TOKEN="$(tr -d '[:space:]' < <key_file>)" && [ -n "$ANTHROPIC_AUTH_TOKEN" ] \
  || { echo "the gateway's key cannot be read" >&2; exit 1; }
export ANTHROPIC_AUTH_TOKEN
```

`CsubJobs.submit` applies it to the built spec before `_keep_records_apart` and before the request is made.

- [ ] **Step 1: Write the failing tests** in `tests/test_autodev_jobs.py`:

```python
GATEWAY = GatewayCfg(url="https://gateway.example.org", key_file="/keys/mia/key", claude_code="/programs/cc/claude")

def test_agent_job_through_the_gateway():
    spec = JobSpec("j", "claude -p hi", "/work/j", 10, allow_hosts=["data.example.org"], agent="claude",
                   env={"MIA_HARNESS_ALLOWED_HOSTS": "data.example.org"})
    given = through_gateway(spec, GATEWAY)
    assert given.agent is None
    assert given.ro_mounts == ["/keys/mia", "/programs/cc"]
    assert given.allow_hosts == ["data.example.org", "gateway.example.org"]
    assert given.env == spec.env
    assert given.command.endswith("claude -p hi") and "/keys/mia/key" in given.command
    assert through_gateway(given, GATEWAY) == given          # applied twice changes nothing more

def test_judge_has_the_gateway_and_no_other_host():
    assert through_gateway(JobSpec("j", "c", "/w", 10, agent="claude"), GATEWAY).allow_hosts == ["gateway.example.org"]

@pytest.mark.parametrize("gateway, agent", [(None, "claude"), (GATEWAY, None)])
def test_left_as_it_is(gateway, agent):
    spec = JobSpec("j", "c", "/w", 10, allow_hosts=["data.example.org"], agent=agent)
    assert through_gateway(spec, gateway) == spec
```

  and one test that submits through a `CsubJobs(..., gateway=GATEWAY)` with the file's fake client: the
  request the client receives has `agent` None, the two `ro` mounts and the host; a `tmp_path` key file
  holding `sk-TESTKEY0000000000000000\n` is used as `key_file`, and `json.dumps(request)` does not hold the
  key. A last test runs the prefix alone with `sh` against that file and asserts the variable equals the
  key without its newline, and that a missing file exits 1.
- [ ] **Step 2: Run**: `pixi run pytest tests/test_autodev_jobs.py -q`. Expected: FAIL, `through_gateway`
  not defined.
- [ ] **Step 3: Implement** `through_gateway`, the constructor argument and its use in `submit`; pass
  `gateway=cfg.gateway` at the five constructions.
- [ ] **Step 4: Run** the file again, and `tests/test_mia_jobspec.py tests/test_buffers_jobspec.py`.
  Expected: PASS.
- [ ] **Step 5: Document** in `architecture.html` how a job is given a model (the two ways, the one place).
- [ ] **Step 6: Commit**: `jobs: an agent job is given the gateway where it is submitted`.

### Task 3: Hosts and the generated policy

**Files:**
- Modify: `mia_core/hosts.py` (`_render`, `generate_policy`), `mia_buffers/hosts.py` (`HostCheck`),
  `mia_buffers/api.py:2505-2513` and `mia_ops/services.py:429` (the two writers),
  `mia_buffers/ui/reference.html`
- Test: `tests/test_core_hosts.py`, `tests/test_buffers_hosts.py`, `tests/test_buffers_api.py`

**Interfaces:**
- Produces: `VENDOR_HOSTS = ("api.anthropic.com", "claude.ai", "platform.claude.com", "api.openai.com")` in
  `mia_core/hosts.py`.
- Produces: `generate_policy(base_policy, policy_dir, writable=(), approved=None, gateway: str | None = None)`.
  With `gateway`: the host is added to `allowed_hosts` as the package hosts are; a base policy whose
  `allowed_hosts` matches the gateway's host or a vendor's raises `PolicyError` naming the entry; an approved
  host that is the gateway's, a vendor's, a pattern over one or a domain above one is left out.
- Produces: `HostCheck.closed_hosts: tuple[str, ...]`, filled by the constructor that fills `own_hosts`,
  with `(gateway.host, *VENDOR_HOSTS)` when the config has a gateway and `()` otherwise.
  `never_approved` answers `"is the model gateway's host"`, `"is a model vendor's host"`, or
  `"covers …"` for a domain above one, by the rule it applies to `own_hosts`. `usable` and `missing` skip a
  host that `never_approved` names, whatever rows exist.

- [ ] **Step 1: Write the failing tests.** In `tests/test_core_hosts.py`:

```python
def test_gateway_host_in_the_generated_policy(tmp_path):
    base = write_base(tmp_path, allowed_hosts=["pypi.org"])
    path = generate_policy(base, tmp_path / "out", approved=lambda: ["data.example.org", "api.openai.com",
                           "*.example.org", "openai.com"], gateway="gateway.example.org")
    assert allowed_patterns(path.parent) == ["pypi.org", "data.example.org", "gateway.example.org"]

@pytest.mark.parametrize("entry", ["gateway.example.org", "*.example.org", "api.anthropic.com", "anthropic.com"])
def test_base_policy_may_not_hold_a_closed_host(tmp_path, entry):
    with pytest.raises(PolicyError, match=re.escape(entry)):
        generate_policy(write_base(tmp_path, allowed_hosts=[entry]), tmp_path / "out", approved=lambda: [],
                        gateway="gateway.example.org")
```

  (`write_base` is the file's existing helper for a base policy, or a three-line one beside the tests.) In
  `tests/test_buffers_hosts.py`: with `closed_hosts` set, `never_approved` names each of the gateway's host,
  `*.example.org`, `example.org`, `api.openai.com`; `usable("rec", ["gateway.example.org"], rows, base)` is
  `[]` when `rows` holds an approved row for it for all datasets and when one holds `*.example.org`; a
  check without a gateway answers as today. In `tests/test_buffers_api.py`: the action that approves a host
  refuses the gateway's with the reason.
- [ ] **Step 2: Run** the three files. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the three files, and `tests/test_core_policy.py`. Expected: PASS.
- [ ] **Step 5: Document** the hosts that are never approved in `reference.html`.
- [ ] **Step 6: Commit**: `hosts: the gateway's host is the worker's to give, and no dataset's`.

### Task 4: `mia up` and the question to the gateway

**Files:**
- Create: `mia_core/gateway.py`
- Modify: `mia_ops/services.py` (the checks near line 403 and 516; the buffers worker's mounts and hosts
  near 583-602), `mia_buffers/ui/admin.html`
- Test: `tests/test_core_gateway.py` (new), `tests/test_mia_ops_services.py`

**Interfaces:**
- Produces, in `mia_core/gateway.py`:
  - `class GatewayRefused(RuntimeError)` (the gateway answered 401 or 403) and
    `class GatewayDown(RuntimeError)` (no answer, a timeout, a 5xx, an answer that is no model list);
  - `models(gateway: GatewayCfg, timeout: float = 20.0) -> list[str]`: `GET <url>/v1/models` with
    `Authorization: Bearer <key>`, the key read from `gateway.key_file` on each call and stripped. Standard
    library only; an error's text never holds the key.
- Produces, in `mia_ops/services.py`: `gateway_problems(cfg, base_policy: Path) -> list[str]`, each a
  sentence `mia up` exits with.

`gateway_problems` names:

- the key file: missing, a link, not a regular file, not owned by this account, a mode other than 600; its
  directory a mode other than 700 or holding another entry;
- the program: missing, not executable, another entry beside it in its directory;
- either directory: under the home directory, under no `allowed_roots` of the base policy, inside any
  directory of any service's `cfg.paths.directories()` or the reverse, inside a git checkout;
- the base policy: an `[agents]` table with an entry; a `[queues.*]` table with `node_slots`;
- a model name (`agent.model`, `judge.model`, each named judge's) that `models()` does not list, and a
  `GatewayRefused`. A `GatewayDown` is printed as a warning and does not stop `mia up`: the repair agent's
  finding covers it.

With a gateway, the buffers worker's sandbox gets `--ro <key_file's directory>` and `--allow <gateway.host>`.

- [ ] **Step 1: Write the failing tests** in `tests/test_core_gateway.py`, against an `http.server` on the
  loopback started by a fixture (`GatewayCfg.url`'s https rule is passed by building the config with
  `model_construct`):

```python
def test_models_reads_the_key_each_time(gateway, key_file):
    assert models(gateway) == ["vendor/claude-opus-5-5", "vendor/gpt-6.3-astra"]
    key_file.write_text("wrong\n")
    with pytest.raises(GatewayRefused) as refused:
        models(gateway)
    assert "wrong" not in str(refused.value)
    key_file.write_text(f"  {KEY}\n")                      # replaced, with spaces: read again, stripped
    assert models(gateway)

def test_no_answer_is_down(gateway_at_closed_port):
    with pytest.raises(GatewayDown):
        models(gateway_at_closed_port, timeout=2)
```

  and in `tests/test_mia_ops_services.py`, one test per sentence of `gateway_problems` over a `tmp_path`
  layout (mode 644, a second file in the key's directory, the directory inside the work root, an `[agents]`
  entry, a queue with `node_slots`, a model the list lacks), one that a sound setup gives `[]`, and one that
  the buffers worker's command line holds the `--ro` and `--allow` pair only with a gateway.
- [ ] **Step 2: Run** both files. Expected: FAIL.
- [ ] **Step 3: Implement** `mia_core/gateway.py`, `gateway_problems`, its call in `up`, the worker's bind.
- [ ] **Step 4: Run** both files. Expected: PASS.
- [ ] **Step 5: Document** in `admin.html`: writing the key file (`umask 077; cat > <path>`), installing the
  program, the base policy's two changes, replacing a key.
- [ ] **Step 6: Commit**: `mia up: the gateway's key, program and policy are checked before anything starts`.

### Task 5: The scrub's three places

**Files:**
- Modify: `mia_core/untrusted.py` (`SECRET_RE`, `read_untrusted`), `mia_core/jobrecord.py:126-134`
  (`_scrub`), `autodev/gitops.py:93-150` (`publish`)
- Test: `tests/test_core_untrusted.py`, `tests/test_core_jobrecord.py`, `tests/test_autodev_gitops.py`,
  `tests/test_mia_activities.py`

**Interfaces:**
- Produces: `SECRET_RE` also matches `sk-[A-Za-z0-9_-]{20,}` (the gateway's keys and OpenAI's).
- Produces: `read_untrusted` in text mode returns its text with `SECRET_RE` matches replaced by
  `[redacted]`; binary mode is unchanged.
- Produces: `class SecretInCommitError(RejectedBundleError)` in `autodev/gitops.py`, raised by `publish`
  before the push when the added lines of `base_sha..head` hold a `SECRET_RE` match. Its message names the
  files and never the match.

- [ ] **Step 1: Write the failing tests**, each with `KEY = "sk-TESTKEY0000000000000000"`:
  - `test_core_untrusted.py`: `read_untrusted` of a file holding `reason: used KEY` returns it with
    `[redacted]`; the same file read with `binary=True` is its bytes; `neutralize(KEY)` is `[redacted]`;
    `sk-short` and `task-1234567890123456789012` are left alone.
  - `test_core_jobrecord.py`: `_scrub({KEY: "x", "a": [{"b": f"t {KEY}"}]})` holds the key nowhere.
  - `test_autodev_gitops.py`: a bundle whose commit adds a file holding the key is refused with
    `SecretInCommitError` and nothing is pushed; one that removes such a line is published.
  - `test_mia_activities.py`: a match job whose `outcome.json` holds the key in `reason`, in
    `draft_binding.note` and in a `reasons` entry gives a `MatchResult` whose `dataclasses.asdict` does not
    hold it.
- [ ] **Step 2: Run** the four files with `-k "secret or scrub or redact"`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** the four files whole. Expected: PASS.
- [ ] **Step 5: Commit**: `scrub: a key's shape is removed where a job's words leave the job`.

### Task 6: One function books a cost

**Files:**
- Modify: `mia_core/config.py` (`AutonomyCfg`), `mia_data/activities.py:835,861`,
  `mia_buffers/sweep.py:329,1017,1046`
- Test: `tests/test_core_config.py`

**Interfaces:**
- Produces: `AutonomyCfg.booked(self, usd: float | None) -> float | None`: None for None, else
  `usd * self.price_factor`.

- [ ] **Step 1: Write the failing test**:

```python
def test_booked():
    autonomy = AutonomyCfg(price_factor=0.5)
    assert autonomy.booked(None) is None and autonomy.booked(2.0) == 1.0

def test_only_the_config_multiplies_by_the_price_factor():
    for module in ("mia_data/activities.py", "mia_buffers/sweep.py", "autodev/activities.py"):
        assert ".price_factor" not in (PROJECT_DIR / module).read_text()
```

- [ ] **Step 2: Run** it. Expected: FAIL.
- [ ] **Step 3: Implement** and replace the five multiplications.
- [ ] **Step 4: Run** `tests/test_core_config.py tests/test_buffers_sweep.py tests/test_mia_activities.py`.
  Expected: PASS.
- [ ] **Step 5: Commit**: `cost: settlement and the repair agent book a cost through one function`.

### Task 7: The repair agent's finding

**Files:**
- Modify: `mia_buffers/repair.py:107` (`service_findings`), `mia_buffers/sweep.py:196`
  (`_service_findings`), `mia_buffers/ui/admin.html`
- Test: `tests/test_buffers_repair.py`, `tests/test_buffers_sweep.py`

**Interfaces:**
- Consumes: `mia_core.gateway.models`, `GatewayRefused`, `GatewayDown` (Task 4).
- Produces: `service_findings(..., gateway: str | None = None)`. A text there adds the finding
  `{"id": "gateway", "text": <the text>, "kinds": <every kind of queue_kinds, and SNIPPETS>}`.
- Produces: `Sweep._gateway_problem() -> str | None`: None with no gateway or a list that is answered;
  `"the model gateway refuses the installation's key"` for `GatewayRefused`;
  `"the model gateway does not answer"` for `GatewayDown`. It runs `models` in a thread.

- [ ] **Step 1: Write the failing tests**: in `test_buffers_repair.py`, `service_findings` with
  `gateway="the model gateway refuses the installation's key"` holds one finding of id `gateway` whose kinds
  are `["buffer", "dataset", "prep", SNIPPETS]` sorted as the function gives them, and none without the
  text. In `test_buffers_sweep.py`, a sweep whose `models` is patched to raise `GatewayRefused` acts on no
  subject and reports the finding; patched to return a list, the finding is gone on the next sweep.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** both files. Expected: PASS.
- [ ] **Step 5: Document** the finding in `admin.html`, with what it does not see (§5.4).
- [ ] **Step 6: Commit**: `repair: a key the gateway refuses is the installation's matter`.

### Checkpoint A: dev, with the user

Before it: `pixi run fmt && pixi run lint && pixi run typecheck && pixi run test`, and the grep of Global
Constraints. Then the user is asked for:

1. the key written into dev's key file, and Claude Code's program copied into its directory (the exact
   commands are given to the user then);
2. the merge onto `dev`, the `gateway` block and the emptied `[agents]` table in dev's files, and
   `mia restart`.

Then, on dev (spec §8, results into §12):

- [ ] one match job, one judge and one snippet developer job on a compute node: the node reaches the
  gateway, the program runs, the two directories are mounted, the login file is absent (lines 1, 2);
- [ ] a child job that asks for the Claude mode is refused by the broker (line 2);
- [ ] the gateway's host from a crop job and a vendor's host from an agent job are refused (line 6);
- [ ] cache tokens of a match job against the same dataset's job on the login, from the two records (line 3);
- [ ] the key file replaced by a wrong key: the finding appears and subjects are held; restored: it ends
  with no restart (line 10);
- [ ] a dataset round and a snippet issue to their end (line 9).

### Task 8: Every crop is covered

**Files:**
- Modify: `mia_core/judge/schema.py` (`parse_verdict`, a new `uncovered`), `mia_core/judge/evidence.py`
  (a new `crop_ids`), `mia_data/activities.py:722-740` (`read_judge`)
- Test: `tests/test_core_judge.py`, `tests/test_mia_activities.py`

**Interfaces:**
- Produces: `parse_verdict(text: str, max_findings: int = MAX_FINDINGS) -> Verdict`.
- Produces: `crop_ids(workspace: Path) -> list[str]` in `evidence.py`: the first path parts of the listed
  files that have one (`<crop>/raw.png`), sorted, each once, read from `evidence.json`.
- Produces: `uncovered(verdict: Verdict, crops: Sequence[str]) -> str`: `""` when the findings' items are
  exactly the crops, each once; else one sentence naming up to five missing, unknown or repeated items.

`read_judge` at the gate `crops` parses with `max_findings=max(MAX_FINDINGS, len(crops))` and, when
`uncovered` says something for an `approve` or a `reject`, records
`Verdict("escalate", 0.0, verdict.findings, <the sentence>)` in its place.

- [ ] **Step 1: Write the failing tests**: `uncovered` for a verdict that misses a crop, names an unknown
  one, names one twice, and one that is exact (`""`); `parse_verdict` of 70 findings fails by default and
  passes with `max_findings=70`; `read_judge` over a workspace of three crops and an `approve` with two
  findings writes an assessment whose verdict is `escalate` and whose summary names the third crop.
- [ ] **Step 2: Run**: `pixi run pytest tests/test_core_judge.py tests/test_mia_activities.py -k "cover or findings" -q`.
  Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** both files whole. Expected: PASS.
- [ ] **Step 5: Commit**: `judge: a crop verdict covers exactly the set's crops`.

### Task 9: One builder of a crop set's evidence

**Files:**
- Modify: `mia_data/gallery.py`, `mia_data/activities.py:681-718` (`prepare_judge`),
  `mia_data/cli.py:433-500` (`cmd_collect_judge_set`)
- Test: `tests/test_mia_gallery.py`, `tests/test_mia_cli.py`

**Interfaces:**
- Produces, in `mia_data/gallery.py`:
  `crop_evidence(crop_dir: Path, verify_dir: Path, verified: list[dict], record_file: Path, private: Sequence[str]) -> tuple[str, dict[str, bytes | Path]]`.
  It returns the text that follows the gate's prompt in the question (`# The crops in this set` and
  `crop_facts`) and the items: `gallery_files`, the binding without `reasons`, `record.yaml`, each crop's
  `crop.json`. In every text it returns, each word of `private` is replaced by `[installation]`, longest
  word first.

`prepare_judge` calls it with `self._private(round_id)`; `cmd_collect_judge_set` calls it with the same
words built from its config, so both write the same bytes for the same round.

- [ ] **Step 1: Write the failing tests**: in `test_mia_gallery.py`, `crop_evidence` over the file's
  fixture round returns a `crop.json` item per crop and no text item holding a word of `private`; in
  `test_mia_cli.py`, the collector's item for a kept round has the `evidence_digest` of the workspace
  `prepare_judge` wrote for that round.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement**, moving the builder's lines out of `prepare_judge`.
- [ ] **Step 4: Run** `tests/test_mia_gallery.py tests/test_mia_cli.py tests/test_mia_activities.py`.
  Expected: PASS.
- [ ] **Step 5: Commit**: `judge: the round and the collector build a crop set's evidence with one function`.

### Task 10: Named judges and the judge program

**Files:**
- Create: `mia_core/judge/request.py`
- Modify: `mia_core/config.py` (`NamedJudgeCfg`, `JudgeCfg.judges`, `GateCfg.by`), `mia_data/config.py`
  (the validator), `mia_core/judge/evidence.py` (`program_command`), `mia_data/activities.py`
  (`prepare_judge` writes the program; `read_judge` records the name), `mia_data/jobspec.py:614`
  (`judge_job`), `mia_buffers/ui/guide.html`, `mia_buffers/ui/reference.html`
- Test: `tests/test_core_judge_request.py` (new), `tests/test_core_config.py`, `tests/test_mia_jobspec.py`

**Interfaces:**
- Produces: `class NamedJudgeCfg(BaseModel)` with `model: str`; `JudgeCfg.judges: dict[str, NamedJudgeCfg] = {}`;
  `GateCfg.by: str | None = None`. `JudgeCfg` refuses a `crops.by` that is not a key of `judges` and any
  `review.by`. mia-data's `Config` refuses `judges` or `crops.by` without a `gateway`.
- Produces: `PROGRAM_FILE = "judge_request.py"` and
  `program_command(name: str, model: str, max_tokens: int = 8000) -> str` in `evidence.py`: runs
  `python3 judge_request.py --name <name> --model <model> --max-tokens <n>` with stdout to
  `TRANSCRIPT_FILE`, then `keep_result("claude.json")`.
- Produces, in `mia_core/judge/request.py`, a module with no import outside the standard library, so that
  its file is copied into a judge's workspace and run there:
  - `PROGRAM_VERSION = 1`;
  - `grey8(png: bytes) -> bytes | None`: the PNG as it is when its bit depth is 8; when it is 16 and not
    interlaced, a PNG of the same colour type and size whose every sample is the stored sample divided by
    256 and rounded down; None for anything else;
  - `parts(evidence: Path) -> list[dict] | str`: the request's content parts for every file `evidence.json`
    lists but `question.md`, in the list's order, each after a text part ``File `<path>`:``; a text file
    through a fence, a PNG through `grey8` as a base64 image. A string in place of the list names the first
    file that cannot be sent: missing, neither text nor PNG, a PNG `grey8` refuses, a file over 5 MB;
  - `presented_digest(evidence: Path) -> str`: sha256 over `PROGRAM_VERSION`, the question and the parts;
  - `main(argv) -> int`: builds the request (system: the question; `response_format` the verdict's JSON
    schema, strict; not streamed), posts it to `$ANTHROPIC_BASE_URL/v1/chat/completions` with
    `$ANTHROPIC_AUTH_TOKEN`, repeats a 429 or a 5xx three times, and prints one line: a JSON object
    `{"type": "result", "result": <text>, "total_cost_usd": <the x-litellm-response-cost header as a number,
    left out when absent>, "modelUsage": {<the answer's model>: {}}, "judge": <name>, "presented_digest": …}`.
    `result` is the answer's text when it parses as exactly one JSON object, else the JSON of an `escalate`
    verdict that says why; a file that cannot be sent gives that `escalate` and no request.

`prepare_judge` at the gate `crops`, with `cfg.judge.crops.by` set, copies `request.py` into the workspace
as `PROGRAM_FILE`. `judge_job` uses `program_command(by, cfg.judge.judges[by].model)` when the workspace
holds `PROGRAM_FILE`, else today's command; either way `agent="claude"`, so the job goes through the
gateway. `read_judge` adds `"judge": <name>` to the assessment's `checks` when `claude.json` holds one.

- [ ] **Step 1: Write the failing tests** in `tests/test_core_judge_request.py`:

```python
def test_grey8_divides_by_256():
    stored = png(width=2, height=1, depth=16, samples=[0x0000, 0x12FF])   # the file's helper writes a PNG
    assert samples_of(grey8(stored)) == [0x00, 0x12]

def test_grey8_leaves_8_bit_and_refuses_interlaced():
    eight = png(width=1, height=1, depth=8, samples=[7])
    assert grey8(eight) == eight
    assert grey8(png(width=1, height=1, depth=16, samples=[1], interlaced=True)) is None

def test_parts_send_the_question_once_and_fence_each_file(evidence):
    made = parts(evidence)
    assert not any("question.md" in part.get("text", "") for part in made)
    assert [p["text"] for p in made if p["type"] == "text" and p["text"].startswith("File `")] == \
        [f"File `{rel}`:" for rel in listed(evidence) if rel != "question.md"]

def test_a_file_that_cannot_be_sent_makes_no_request(evidence, gateway_log):
    (evidence / "a" / "raw.png").unlink()
    assert main(["--name", "astra", "--model", "vendor/m"]) == 0
    assert gateway_log == [] and '"escalate"' in last_result() and "a/raw.png" in last_result()

def test_an_answer_with_more_than_the_object_escalates(evidence, gateway_says):
    gateway_says('Here it is: {"verdict": "approve"}')
    main(["--name", "astra", "--model", "vendor/m"])
    assert json.loads(json.loads(last_result())["result"])["verdict"] == "escalate"
```

  with a loopback `http.server` fixture as in Task 4, plus: a text file whose content imitates
  ``File `x`:`` stays inside its fence; the cost header becomes `total_cost_usd`; `read_claude_json` reads
  the program's `claude.json`; `presented_digest` changes when a pixel changes and when `PROGRAM_VERSION`
  does. In `test_core_config.py`: the three refusals of the config. In `test_mia_jobspec.py`: `judge_job`
  with and without `PROGRAM_FILE` in the workspace.
- [ ] **Step 2: Run** the three files. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them, and `tests/test_mia_activities.py`. Expected: PASS.
- [ ] **Step 5: Document** named judges in `guide.html` and `reference.html`.
- [ ] **Step 6: Commit**: `judge: a named judge is one request with the whole evidence`.

### Task 11: The evaluation set

**Files:**
- Modify: `mia_data/cli.py` (`cmd_collect_judge_set`), `mia_core/layout.py` (two functions and their
  `ACCESS` rows), `mia_buffers/ui/reference.html` (Directories)
- Test: `tests/test_mia_cli.py`, `tests/test_layout.py`

**Interfaces:**
- Produces: `Layout.judge_set(name: str) -> Path` and `Layout.judge_run(name: str, item: str, judge: str) -> Path`,
  under the work root.
- Produces: `collect-judge-set --judged <n>`; per item `expected.json` gains `evidence_digest`,
  `presented_digest` and, where an assessment of that evidence digest exists, `judged_then`
  (`{"verdict", "confidence", "model", "at"}`); an item with no person's verdict has `"verdict": null`. The
  command prints how many items a person rejected and how many datasets the items are of.

- [ ] **Step 1: Write the failing tests**: a set collected with `--judged 2` from the file's fixture rounds
  holds the two newest judged sets; an item with a person's reject has `verdict: "reject"`, one without has
  `null`; `judged_then` is present exactly where the digests match; the printed counts.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** `tests/test_mia_cli.py tests/test_layout.py`. Expected: PASS.
- [ ] **Step 5: Commit**: `judge: the evaluation set says what the live judge said then`.

### Task 12: `judge-compare`

**Files:**
- Create: `mia_data/compare.py`
- Modify: `mia_data/cli.py` (the command), `mia_ops/cli.py:151-164,190,218-220` (`mia judge eval` removed),
  `mia_buffers/ui/guide.html`, `mia_buffers/ui/reference.html`
- Delete: `mia_core/judge/eval.py` and its tests in `tests/test_core_judge.py`
- Test: `tests/test_mia_compare.py` (new), `tests/test_mia_cli.py`, `tests/test_mia_ops_cli.py`

**Interfaces:**
- Consumes: `Layout.judge_set`, `Layout.judge_run` (Task 11); `program_command`, `PROGRAM_FILE`,
  `presented_digest` (Task 10); `crop_ids`, `uncovered` (Task 8); `effective_verdict`.
- Produces, in `mia_data/compare.py`:
  - `fingerprint(model: str, question: str, presented: str) -> dict`: the four things a kept run names
    (`model`, `question` as a sha256, `presented`, `program` as `PROGRAM_VERSION`);
  - `due(set_dir: Path, judges: dict[str, str], again: bool) -> list[tuple[str, str]]`: the (item, judge)
    pairs with no kept run or one whose fingerprint differs;
  - `summarize(set_dir: Path) -> dict` and `render(summary: dict) -> str`: the report of §5.6;
  - `promotable(summary: dict, candidate: str) -> list[str]`: the reasons the candidate does not pass the
    line of §5.6, `[]` when it passes. The floor is `FLOOR = 0.1`: it approves at most a tenth of the
    rejected sets; fewer than `MIN_REJECTED = 30` rejected sets is itself a reason.
- Produces: `mia-data judge-compare <set> --judge <name>… [--again] [--expect <item> approve|reject]`.
  `current` is the judge of the `judge` block, run as today's Claude Code judge. Each run is a job in
  `Layout.judge_run(...)` holding a copy of the item's `evidence/` and nothing else, submitted through the
  service's `CsubJobs` under the budget root `judge-set:<set>`, reserved and settled as a round's judge is.
  The command writes `run.json` (the verdict as policy reads it, the cost, the seconds, the fingerprint)
  into the item. `--expect` writes the person's verdict and makes the report again; it prints the item's
  evidence directory and no judge's answer.

The report's sections, in this order: the set (items, datasets, rejected by a person); per judge, in all and
per category, each figure as `k of n`; per pair of judges; the live judge then against `current` now; the
line for each candidate (`promotable`); the items on which judges differ, with findings only where a
person's verdict exists.

- [ ] **Step 1: Write the failing tests** in `tests/test_mia_compare.py`, over a set written by a helper
  (items with `expected.json` and `run.json` files, no job):

```python
def test_a_run_is_due_when_its_fingerprint_moved(set_dir):
    assert due(set_dir, {"astra": "vendor/a"}, again=False) == []
    assert due(set_dir, {"astra": "vendor/b"}, again=False) == [(item, "astra") for item in ITEMS]

def test_the_floor(summary_with):
    summary = summary_with(rejected=30, candidate_approved_rejected=4, current_approved_rejected=6)
    assert any("tenth" in reason for reason in promotable(summary, "astra"))
    assert promotable(summary_with(rejected=30, candidate_approved_rejected=3, current_approved_rejected=3), "astra") == []
    assert any("30" in reason for reason in promotable(summary_with(rejected=12), "astra"))

def test_findings_are_shown_only_beside_a_persons_verdict(set_dir):
    text = render(summarize(set_dir))
    assert FINDING_OF_LABELLED in text and FINDING_OF_UNLABELLED not in text
```

  plus: counts per category; the pair table; `current` then against now. In `test_mia_cli.py`: the command
  submits one job per due pair with the fake job runner, a second call submits none, `--expect` writes the
  verdict. In `test_mia_ops_cli.py`: `mia judge` is no command.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement**; remove `mia judge eval`.
- [ ] **Step 4: Run** the three files and `tests/test_core_judge.py`. Expected: PASS.
- [ ] **Step 5: Document** the command in `guide.html` and `reference.html`.
- [ ] **Step 6: Commit**: `judge: judge-compare runs named judges over a set and reports against a person`.

### Checkpoint B: the first comparison, and prod

Before it: fmt, lint, typecheck, the whole suite, the grep. With the user's word, merged onto `dev` and
restarted. Then:

- [ ] `collect-judge-set --judged 60` on dev, and `judge-compare` with `current`, the same model through
  the program, and the other vendor's model (line 8); the report goes to the user;
- [ ] `AGENTS.md` gains one rule under "Rules that will bite you": a model key is a file in a directory of
  its own, never a job's environment, and the gateway's host is given by the job runner alone;
- [ ] the spec's §12 holds each line's result;
- [ ] prod and dev's way back follow spec §11, each step on the user's word.

---

## Self-review notes

- Spec §5.3's "no job on a node's own network" is in Task 4 (`node_slots`). §5.4's "what the finding does
  not see" needs no code: it is documented in Task 7. §5.7 and §5.8 are the administrator's and the
  operator's, documented in Task 4.
- The per-model price factor and per-judge budgets of earlier spec versions are gone and have no task.
- `through_gateway` keys on `agent == "claude"`. The judge program's job carries the same mark, which gives
  it Claude Code's directory too. It is harmless there and keeps one mark for "a job that is given a model".
