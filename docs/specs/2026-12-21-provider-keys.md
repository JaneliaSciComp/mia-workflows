# MIA: models through the institution's gateway, and judges on other models — Spec

**Status:** v0.4 · 2026-12-22 · draft, not approved. The request is the user's (2026-12-21): agent jobs stop
using the operator's Claude Code login; a crop judge can be set to another vendor's model and compared with
the judge of today. v0.1 and v0.2 designed a key gateway of our own; they are in this file's history. v0.3
is the way the user chose (2026-12-22): every model is reached through the institution's LiteLLM, with one
key made by its administrator, set up on dev first, then prod, after which dev runs on the login again. It
takes in what an outside review (2026-12-22) said that still applies (§4.3). v0.4 is v0.3 after the gateway
was set up and tried from the dev host the same day. §12 holds what was tried and what it showed, and the
design follows it: how a job is given the key (§5.2), how a refused key is noticed (§5.4), which images a
judge is sent (§5.5), what the key is today and what is asked of it (§5.7). Calls marked *my call* are the
author's and the user's to change; §10 lists what only the user can decide.

## 1. Intent

- Agent jobs and judges reach their models through the institution's gateway, with a key of the
  installation. No job holds the operator's Claude Code login, the account's configuration or a vendor's key.
- The key is the installation's own and as narrow as the gateway allows (§5.7): the installation's models,
  a monthly budget that stops requests. It works only inside the institution's network.
- A judge can be named in `mia.yaml` with a model, any the gateway lists that reads images. One command runs
  several judges over the same crop sets and says where they differ from each other and from a person.

## 2. What is there today

- Every agent job runs Claude Code on the login of the account the installation runs under. The sandbox binds
  the login file into the job, writable. The same login belongs to a person. A copy of the account's Claude
  Code configuration, which names the account, is made for each job.
- The Claude Code that a job runs is the one installed in that account, which updates itself.
- Every agent job may reach three Anthropic hosts, which csub's policy gives to a job that asks for the
  Claude mode. The job's proxy passes those connections through without seeing inside them.
- Every job, an agent's or not, can submit jobs of its own through csub. A child gets at most its parent's
  mounts and hosts. That an ordinary job cannot start an agent job, which is given the login, follows only
  from the Anthropic hosts the agent job needs and the parent lacks.
- `agent.api_key_env` (autodev) would put a key into the job's environment. `mia up` refuses it, and nothing
  uses it.
- A job's cost is what its own result file says, booked at `autonomy.price_factor`. A job with no readable
  cost is booked at its reservation. The repair agent closes a slot left open the same way.
- The judge is a Claude Code job with `Read`, `Glob` and `Grep` over an evidence directory. A crop set's
  evidence is the question, three small text files and two PNGs per crop: 32 images and under 2 MB for a set
  of 16 (measured on three sets of the dev installation). The verdict's parser accepts an empty list of
  findings, and nothing compares the findings with the crops of the set.
- `mia judge eval` runs a judge over an evaluation set on the operator's host, outside any sandbox, on the
  operator's login. `mia-data collect-judge-set` builds such a set from the sets a person gave a verdict on.
- The secret pattern that scrubs records and public texts knows Anthropic and GitHub tokens only.

## 3. Goals, non-goals, anti-goals

**Goals**

- No job holds the login or anything of the account's Claude Code configuration.
- No vendor's key is on the installation's filesystem, in a job or in a worker.
- The installation's key is in one file. It is in no tracked file, command line, job script, job record,
  log, Temporal history or ledger row.
- No job reaches a vendor's host. Agent jobs reach the gateway; other jobs reach neither.
- What the installation can spend in a month is bounded at the gateway, whatever its jobs do.
- A crop judge on any listed model, and a comparison of judges on the same evidence.
- The Claude Code a job runs is a version the operator installed, the same for every job until the next one.
- A key is replaced without a restart.

**Non-goals**

- A hard limit per job outside the job. The administrator makes the keys, so a job has no key of its own
  (§5.8).
- Checking what a request asks for (a tool the vendor runs, content the vendor fetches). The gateway does not,
  and nothing of ours stands between a job and it (§5.8).
- Another agent harness (Codex, opencode) for the match agent, the debugger or the developer, and Claude Code
  on a model that is not Claude, which Anthropic does not support through any gateway.
- A candidate judge that runs beside the live judge in every round, and another judge for the review gate.
- Keys for dev. Dev uses prod's key while this is set up and tried, then runs on the login as today.

**Anti-goals**

- **No fallback to the login.** With a gateway configured, a job whose key is refused fails. Which credential
  an installation uses is read from `mia.yaml` when it starts, never decided by a failure.
- **No key in a command or in the environment of a job request.** csub writes both into the script it hands
  to LSF and onto command lines on the node, which every account with a process there can list (§12). The
  key is in a file, in a directory that holds nothing else and that only agent jobs are given.
- **No model that changes by itself.** A job names a model by the name the gateway lists, and the names are
  the vendors' versioned ids.
- **No price list of ours.** The gateway and the harness count what a request cost.

## 4. Approaches

### 4.1 How a job is given a model

| | Approach | Verdict |
| --- | --- | --- |
| A | A vendor's key given to the job, from a file the worker reads | Little to build. The job holds a key that works from anywhere until it is revoked, and a second vendor is a second key and a second way of calling. |
| B | A key gateway of our own per job, outside the sandbox (v0.1) | Checks what a request asks for and caps each job, which no other way does. A program of ours in the path of every request, in two repositories that are not ours. |
| C | A gateway service of our own on the service host | A service to run, and the service host opened to jobs. |
| D | The institution's LiteLLM, one key made by its administrator | **Chosen by the user (2026-12-22).** Nothing to run. One key, one address and one way of calling for every vendor and for models the institution hosts. The key is narrow and works only inside the network. The job holds it, there is no limit per job, and the installation depends on a service another group runs. |

A key per job, with the job's budget and its end, would need the right to make keys, which this deployment
gives only its administrator. B is what is built if D's limits (§5.8) prove too wide.

### 4.2 How another model judges crops

| | Approach | Verdict |
| --- | --- | --- |
| A | An agent harness with read-only tools, as Claude Code judges today | Works for Claude models only, and two judges would differ by harness, tools and model at once. |
| B | One small program that sends the question and the whole evidence in one request | **Chosen.** The same program for every model, standard library only, one way of calling. No tools. A set's evidence fits one request many times over. It differs from today's judge in how the evidence is shown, so the comparison includes today's model through this program (§5.6). |

### 4.3 What the outside review said, and what became of it

| The review's point | Here |
| --- | --- |
| The gateway's cap of 150% and the ledger's reservation disagree | The cap is gone with our gateway. A job's budget is one number: its reservation is the budget its harness is given, and settlement and the repair agent's closing of a slot book the same cost by the same function (§5.4). |
| A count that is readable and not final | No count of ours exists. A job with no readable cost is booked at its reservation, as today. What the gateway counts is the gateway's, and the key's budget bounds it. |
| The network promise must cover every kind of csub job | Taken (§5.3): `mia up` and buffer-api refuse a policy with a queue for multi-node jobs, which run on the node's own network, and check the policy they generate, not only its parts. |
| Prices are more than the table held | No table (§3). |
| Evidence left out must escalate by rule; every crop must be covered; no installation paths; a stronger line for a new judge | Taken (§5.5, §5.6). |
| Keep the comparison of three | Kept (§5.6). |

## 5. Design

### 5.1 The gateway and the key

```yaml
gateway:
  url: <the gateway's address>
  key_file: <path>               # the installation's key and nothing else
  claude_code: <path>            # Claude Code's program, a file of the installation (§5.2)
```

- With a `gateway` block, every agent job and judge of the installation goes through it. `agent.model` and
  `judge.model` are names the gateway lists: the vendor's own model name behind the prefix under which the
  gateway routes to the installation's account with that vendor (`<prefix>/claude-opus-5-5`). `mia up` asks
  the gateway for its models and refuses a name it does not list.
- An installation with no `gateway` block runs as today, on the login.

The key file:

- is a regular file of the installation's account, mode 600, and no link. Its directory is of mode 700 and
  holds nothing else;
- is on the shared disk, under a root csub may mount (`allowed_roots`) and outside the account's home, of
  which csub mounts nothing. Its directory is inside no directory that the layout gives to a job, and it is
  in no checkout;
- is read by agent jobs and judges, which are given the file alone, read-only (§5.2); by `mia up`; and by
  the buffers worker, for the repair agent's question (§5.4), bound read-only as the worker token is. No
  other worker and no other job is given it.

`mia up` checks the first two from the file's metadata and the layout, and refuses to start otherwise. The
operator writes the file with a shell whose history does not keep the key (`umask 077; cat > <path>`): the
admin guide says so.

### 5.2 What a job is given, and what it no longer has

**An agent job** (match, debugger, developer, judge, diagnosis):

- **The key file, mounted read-only, and the gateway's address in its command.** The command's first lines
  set the address and read the file into the variable Claude Code takes a key from. The worker names the
  mount and never reads the key. Everything else Claude Code is told (no requests beside those for the
  model, the cache's lifetime) stands in the command, as now. Tried in the sandbox (§12).
- **The gateway's host**, in the request's hosts, and no vendor's host.
- **Claude Code's program**, mounted read-only from the file `gateway.claude_code` names: a copy of one
  version, installed by the operator with a release. So prod's jobs run the version that was tried on dev.
- **No Claude mode.** The request asks csub for no agent mode, and the policy's `[agents]` table is empty.
  It is that mode which binds the login and copies the account's configuration, so with the table empty no
  job and no job's child can be given either, whatever it asks for. The job's home is the empty directory
  csub makes for it.

**Where the key then is:** in the key file, and in the environment of the processes inside an agent job's
sandbox, which only the account's own processes can read. It is in no job request, no job script, no
command line, no activity's arguments or result and no worker but the buffers worker, which reads the file
when the repair agent asks its question.

**Scrubbed:** the secret pattern that cleans every record the worker writes and every text it posts gains
the shape of the gateway's keys and of OpenAI's. A job that prints its environment into its transcript
leaves no key in the record.

**Every other job** (smoke, crop, verify, stage) gets neither the key nor the gateway's host.

### 5.3 Hosts and the policy

- **The gateway's host is no dataset's host.** It is never approved for a dataset, by a person or
  automatically, and a record or a binding that names it gets it no more than any other host that is never
  approved (`HostCheck.never_approved`). Only the worker gives it, and only to an agent job. A crop job,
  which runs a snippet, cannot reach the gateway at all.
- **The vendors' hosts are no job's hosts.** With a gateway, the API and login hosts of the vendors and
  every pattern that covers one are never approved either.
- **The policy that is generated is checked whole.** `mia up` and buffer-api both write it, from the base
  policy, the ledger's approvals and the package hosts. Each refuses to write one that allows a vendor's
  host, or the gateway's by a pattern; an approval of such a host that the ledger already holds is left out
  and named.
- **No job on a node's own network.** A multi-node csub job runs outside the proxy. `mia up` refuses a
  policy with a queue that takes such jobs. Dev's policy has none; prod's is read at the rollout.
- **The gateway's host takes no slot.** It is not a host a job reads data from: it is outside the count of
  jobs per host and the transfers.

### 5.4 Cost and budgets

- **One budget per job, as now.** The reservation is the budget the harness is given
  (`limits.agent_max_budget_usd`, `judge.max_budget_usd`, `agent.max_budget_usd`, which a gateway makes
  required for autodev). Claude Code stops itself at it. The judge's program makes one request with a
  limit on its output.
- **One function books a cost.** What a job cost, times what the installation pays for a counted dollar, is
  computed in one place, used by settlement and by the repair agent when it closes a slot. A job with no
  readable cost is booked at its reservation.
- **What a job cost** is Claude Code's own figure, as now. Claude Code knows a model by the vendor's name
  behind the gateway's prefix and counts at the vendor's list price, which is what the gateway counts, also
  for tokens written to and read from the cache; `--max-budget-usd` stops a job as it does on the login
  (§12). The gateway states no cost with a streamed answer, which every answer to Claude Code is. For the
  judge's program, whose one request is not streamed, the cost is the one the gateway states with its
  answer; where it states none, the reservation.
- **`autonomy.price_factor`** is set to what the installation pays through the gateway. Where vendors
  differ, `gateway.price_factor` names a factor per model (*my call*: not pinned into a reservation; a
  factor changes with a restart, and a job admitted before one is booked at the new factor).
- **The hard limit is the key's monthly budget at the gateway**, shared by every job. LiteLLM says its
  budget is checked before a request and is not a hard ceiling: spend is written seconds later.
- **A refused key is the installation's matter.** Before it looks at a subject, the repair agent asks the
  gateway for its model list with the key. The gateway answers that request for a good key and refuses it
  for a wrong one (§12); it refuses a key's question about itself, so nothing reads the key's budget or
  spend. A refusal, or no answer, is a finding about the installation, and every subject behind it is left
  alone. The finding ends when the gateway answers. A job that failed while the key was refused is not run
  again as cut off. What the gateway answers for a key over its budget is seen with the first key that has
  one (§8, line 7). A job's own word that its key was refused is never the finding: a job's output is
  untrusted.

### 5.5 Judges by name

```yaml
judge:
  model: <a name the gateway lists>     # the judge of every gate: a Claude Code job, as now
  max_budget_usd: 2
  crops: {mode: active, max_reworks: 1, by: null}   # by: a name under `judges`; null is the judge above
  judges:
    opus-request: {model: <prefix>/claude-opus-5-5}
    astra:        {model: <prefix>/gpt-6.3-astra}
```

- A named judge is the program of §4.2 with a model. `max_budget_usd`, `walltime_min` and `min_confidence`
  are the judge block's unless the entry sets its own.
- `judge.crops.by` makes a named judge the crop judge of live rounds. Left out, nothing about who judges
  live rounds changes. The round issues the same steps either way: only the judge job's command differs, and
  the program writes its answer in the file and shape the judge's reader reads today. No workflow code
  changes.
- An assessment records the judge's name and the model that answered.

The program:

- sends the question as the instruction, then every file the evidence list names, in the list's order. Each
  file is a part of the request of its own, after a part the program writes that names its path: text
  fenced as data (`fenced_text`), a PNG as an image, in the request itself. A file's text cannot pass for
  another file, or for the program's words;
- **sends a grey image of 16 bits as a copy of 8.** A crop's raw image is such a PNG, and one vendor's
  model reads it as white while another reads it right (§12). Every judge of the program is sent the same
  copy, so two judges never differ by what their vendor made of a file;
- **sends nothing when a listed file cannot be sent** (another kind, over a limit, missing). The answer is
  then an `escalate` that names the file. No model decides whether a missing file mattered;
- asks for the verdict as an object of the verdict's schema, by the API's structured output;
- makes one request, not streamed, in the OpenAI chat form, which the gateway takes for every model, and
  repeats it a few times when the gateway is busy;
- writes the answer and the model that gave it. A named judge's answer is the verdict object and nothing
  else: an answer that holds more is an `escalate`.

The worker writes the program into the judge's workspace with the evidence. It runs as a job with the
gateway's host and no other, no dataset cache, no snippet and no tool, and the job runs no code that the
evidence or a model wrote.

For every judge of the crops gate, today's too:

- **Every crop is covered.** A verdict whose findings are not exactly the set's crops, each once, none
  unknown, is recorded as an `escalate`. The worker checks it, outside the model.
- **No words of the installation in the evidence.** The names of this installation's directories, hosts and
  rounds (`Activities._private`) are replaced in the evidence's text before it is listed, whichever model
  judges.

### 5.6 Comparing judges

`mia-data judge-compare <set> --judge <name> …` runs each named judge over each item of an evaluation set and
writes a report. `current` names the judge of the `judge` block.

- **The set.** `collect-judge-set` builds it as now, from the sets a person gave a verdict on. It gains
  `--judged <n>`: the newest n sets the live crop judge judged, with or without a person's verdict. Beside an
  item's evidence it writes what the live judge said of exactly that evidence at the time (matched by the
  evidence digest), where an assessment says so. It says how many of the set's items a person rejected.
- **The runs.** The command runs on the service host with the mia-data service's configuration: its csub
  broker, its worker token, and a budget root named after the set, reserved and settled like any root's.
  Every run is a job. Its workspace is a new directory that holds a copy of the item's `evidence/`, with
  the installation's words replaced, and nothing else; no job mounts an item, where the person's verdict
  and the other judges' answers are. The command, not the job, writes a run's verdict into the item. A
  second call runs only what is missing, and `--again` runs a judge anew.
- **Where it is.** Sets and their runs are under the work root, each a directory the layout names.
- **The report**, `report.md` in the set and printed:
  - per judge, in all and for each category (modality and label kind): sets, agreement with the person,
    false approvals, false rejections, abstentions, mean cost, mean time;
  - per pair of judges, over the sets with a person's verdict: the sets on which the two differ, and on how
    many of those each was right;
  - the live judge at the time against `current` run now: how often the same judge differs from itself,
    which is the least difference that means anything;
  - every item on which judges differ, with each judge's findings and the item's directory, for a person to
    look at.
- **What is right is written down first.** A judge is measured against a person's verdict, never against
  another judge. An item without one is listed until a person gives it: `judge-compare --expect <item>
  approve|reject` writes it, and the report is made again from the kept runs.
- **The first comparison** has three judges: `current`, the same model through the program, and another
  vendor's model through the program. The second separates what the model changes from what the way of
  showing the evidence changes.

`mia judge eval` and its runner on the operator's host go: a judge is run in one way.

A candidate becomes the crop judge by a change of `judge.crops.by`, which is the user's decision after the
report. Proposed line for it, on the sets with a person's verdict:

- at least 30 of them are sets a person rejected. A hundred sets with a handful of rejected ones say little
  about the failure that matters, a defective set approved;
- the candidate approves no more of the rejected sets than `current`, in all and in no category by more
  than one;
- its false rejections and abstentions together are no more than `current`'s;
- on the sets where the two differ, the candidate is right at least as often.

If the kept rounds hold fewer than 30 rejected sets, the report says so and nothing is promoted on it. More
are then made by a person looking at the listed items, or, not built here, by cutting crops through a
binding broken on purpose.

### 5.7 What is set at the gateway

**What is there (2026-12-22, §12).** No key was made for the installation. The key of the operator's own
gateway account, the one their other tools use, now also routes to the operator's two vendor accounts, by
model names with a prefix. It may call the model routes and no management route. It lists every model of
both vendors' catalogues and the models the institution hosts. Requests and answers are kept by the gateway
for 300 days and in its database's backups.

**What is asked of the administrator**, and part of the admin guide's checklist:

- **A key for the installation alone.** A key that leaves a job is then not also a person's, and it is
  deleted without the operator's own tools stopping.
- **On that key:**
  - an exact list of models: the agents' and judges' Claude models and each model a judge is to be compared
    on. Claude Code called no other model in the trial;
  - a monthly budget that stops requests, and a limit on requests at once;
  - if a key that is not an administrator's can have it, an exact list of routes: messages in Anthropic's
    form and their token count, chat in OpenAI's form, the model list. The preset the key has today also
    holds files, batches, the vendor's web search through another route and the pass-through to a vendor.
- **Requests' bodies not kept for that key**, or the user's word that 300 days is accepted (§10).
- **A version upgraded by a pinned version**, never by a tag that moves, and a word before an upgrade.
- **If it can be set:** a rule that refuses, for this key, tools the vendor runs and content given by an
  address.

Found right as it is: Claude Code's beta headers and the cache pass through whole, the model names are the
vendors' versioned ids, and the gateway's prices for the models the installation uses are the vendors' list
prices. The models the institution hosts read no images, so none of them is a judge.

### 5.8 What it cannot do

- **A job holds the key.** A job that runs code can copy it. The copy works inside the institution's
  network, for the key's models and routes, within its budget, until the administrator deletes it. An
  encoded copy in a job's output is not found by the scrub.
- **One job can spend the month.** No limit outside the job is per job. Claude Code keeps its own budget; a
  job that means harm does not. The key's budget is the loss, and until it is raised or renewed no agent
  runs. So the budget is set near what a month is expected to cost. The key of today has no budget that
  anything of ours can read.
- **A job's cost is the job's own figure**, as now. A job that reports less than it spent defeats its
  root's budget, not the key's.
- **The gateway does not look into a request.** Tried (§12): with the key, a request can ask either vendor
  to search the web, and can give either vendor an image by an address the vendor fetches. Text goes out and
  comes in by a road no host approval sees, unless the administrator can set a rule (§5.7). An agent job
  that runs code can make such a request itself, whatever tools its Claude Code is given.
- **The key reaches more than models.** Tried (§12): it lists files and batches kept at the gateway, reads
  every model's description, which names the address of a host inside the institution, and reads a vendor's
  model list through the pass-through, with a credential of the gateway's. A message through the
  pass-through is refused.
- **What the agents read is kept by the gateway.** Every prompt, every record text and every crop image a
  judge is sent is in its log for 300 days and in its backups, readable by its operators.
- **Every agent depends on the gateway.** While it is down or being upgraded, agent jobs fail and the repair
  agent holds the subjects (§5.4).
- **The gateway's own faults are its operators' to mend.** Its record in 2026 has two releases that carried
  malware and advisories by which any valid key could read the keys it stores. What a job's key could reach
  through such a fault is the institution's, not only ours.
- **The login stays in the account's home** while the installation runs under a person's account. No job is
  given it; it is as safe as the sandbox.
- **It does not close the other roads out of a job.** A host approved for a dataset is still a place a job
  can send what it reads.

Read in the code and found to hold already: a job cannot see a process outside its sandbox; the proxy
resolves names only for allowed hosts; other jobs' state on a node is hidden from a job; csub's state is
under the account's home, which no job can mount.

## 6. What changes and what does not

Everything is in this repository and the operator's files. csub and the sandbox are not changed.

- **Changed:** the `gateway` block and its checks in `mia up`; agent and judge jobs' requests (no agent
  mode, the program's mount, the key file's mount, the gateway's host) and their commands (the address, the
  key read from the file); the key file's directory in the layout; the hosts never approved and the check of
  the generated policy; the scrub; the function that books a cost; the repair agent's finding;
  the crop gate's coverage rule and the evidence without the installation's words; named judges, the judge
  program, `collect-judge-set --judged`, `judge-compare`; the four documents of the page.
- **Gone:** `agent.api_key_env`, `mia judge eval`.
- **The operator's files:** the key file; Claude Code's program at its place; the base policy (an empty
  `[agents]` table, the gateway's host allowed).
- **Unchanged:** every workflow, the stage tables, the harness, the judges' prompts and verdict format, what
  an agent job may do inside its sandbox, an installation with no `gateway` block.

## 7. Constraints

- **A job request is wire format.** Nothing new is added to one that a recorded history holds.
- **Nothing private in tracked files.** No path of a key file, no host, no account name.
- **A job request's environment is no place for a secret** (§12). The base policy's list of environment
  names stays as it is.
- **Dev is tried with prod's key and goes back.** Both installations run under one account, so the key file
  serves both for the trial. Afterwards dev's `mia.yaml` holds no `gateway` block.
- **Not yet tried (§12):** a job on a compute node. Everything else the design rests on was tried on the
  dev host, in the sandbox the jobs run in.

## 8. Tests and the trial

Tests, with no gateway, network or cluster:

- with a `gateway` block an agent job's request has no agent mode, the program's mount, the key file's
  mount and the gateway's host, and no key in its environment or its command; any other job's has neither
  the host nor the mount;
- the key's value is in no job record, no activity's arguments or result, and no posted text, also when a
  transcript holds it;
- a key file with another mode, owner or place stops `mia up`;
- the gateway's host and the vendors' are never approved, a record that names one does not get it, and a
  generated policy that would hold one is refused; a policy with a multi-node queue stops `mia up`;
- the judge program: the request holds the question and every listed file once, each in a part of its own;
  text in one file that imitates another file's start stays inside its fence; a listed file that cannot be
  sent makes an `escalate` and no request; an answer with more than the verdict object is an `escalate`;
- the crops gate: findings that miss a crop, name an unknown one or name one twice are an `escalate`; the
  evidence holds none of the installation's words;
- cost: settlement and the closing of a slot book the same figure; no readable cost books the reservation;
- the finding: a refused key holds the subjects, and ends when the gateway answers.

The trial on dev, with prod's key, before prod. Each line's result is written into §12:

1. Claude Code from the copied program, in a job with an empty home and no agent mode, answers a prompt
   through the gateway and asks nothing. If it does not, the Claude mode stays and the sandbox and csub are
   changed so that it binds no login (v0.2, §4.4).
2. In that job the login file and the account's configuration are absent, also in a child the job submits
   asking for the Claude mode.
3. A job of each agent through the gateway and on the login, with the same inputs. The result is the same
   in kind, and the tokens read from and written to the cache differ by less than a tenth.
4. The key tries what it may not: make or list keys, read spend that is not its own, a management route,
   files, batches, a pass-through, a model off its list. Each is refused.
5. What passes and should not: web search, an image by an address. Recorded in §5.8, and brought to the
   administrator.
6. A vendor's host is refused by the proxy from an agent job, and the gateway's from a crop job.
7. The gateway's budget: with a second key of a small budget, if the administrator makes one, a loop of
   requests side by side; the overshoot is measured. Without one, not tried.
8. The judge's request to each model of the first comparison, and to a vision model the institution hosts.
   The gateway states a cost with its answer, or it does not.
9. A full round of a dataset and of a snippet issue on dev, through the gateway.
10. The key file replaced by a wrong key: jobs fail, the repair agent names the installation and holds the
    subjects; the right key back, the finding ends with no restart.

## 9. Build order

1. The gateway's host in dev's base policy, and one agent job on a compute node by hand: the node reaches
   the gateway, Claude Code's program runs there, csub mounts the key file. The rest of lines 1 and 2.
2. The `gateway` block, the checks of `mia up`, the job requests and commands, the scrub, the hosts and the
   policy check. Lines 3, 6 and 7.
3. The cost function and the finding. Lines 9 and 10.
4. The coverage rule and the evidence's words; named judges and the program; `collect-judge-set --judged`;
   `judge-compare`. Line 8 and the first comparison.
5. Prod (§11).

Left to the builder: where Claude Code's program is kept and how a release installs it; the settings' names
beyond those shown; how the program states a file it left out; how it makes the 8-bit copy of an image; how
many times the judge's request is repeated.

## 10. Decisions for the user (defaults in bold)

Taken by the user on 2026-12-22: the institution's LiteLLM (§4.1 D); one key for prod, for every model the
installation uses, made by the administrator; dev is set up with it first and runs on the login afterwards.

1. **Where the key file is.** **A directory of its own in the installation's share**, which the compute
   nodes read (§5.1) / another place on the shared disk.
2. **What the installation pays for a counted dollar**, per vendor. The gateway counts the vendors' list
   prices and adds nothing (§12); whether the accounts pay list is the user's fact. At list the factor is
   1, ten times the login's of today, and every budget that was sized at the login's factor is looked at
   again.
3. **Who judges live rounds meanwhile.** **Today's judge, until a report says otherwise** / a named judge
   from the start.
4. **The installation's words out of the evidence, for every judge** (§5.5). **Yes** / only for models of a
   vendor other than Anthropic / no.
5. **Every crop covered, for today's judge too** (§5.5). **Yes** / for named judges only.
6. **The line for a new crop judge** (§5.6). **As proposed** / another.
7. **The monthly budget** of the key (§5.7): the user's number.
8. **A key for the installation alone** (§5.7). **Ask the administrator for one before prod; the trial on
   dev uses the operator's own** / prod on the operator's own key too.
9. **The gateway keeps requests and answers for 300 days** (§5.7). **Accepted: the log is the
   institution's own** / ask that this key's bodies are not kept.
10. **A vendor's web search and images by address pass the gateway** (§5.8). **Accepted, with the question
    put to the administrator** / not accepted, which is approach B (§4.1).

## 11. Rollout

- Dev: the key file, written by the operator; Claude Code's program; the base policy; the `gateway` block;
  §9's steps 1 to 4.
- Prod: Claude Code's program at the version dev ran; the base policy; the release with the `gateway` block;
  `mia up` passes its checks; one restart. From then on no job has the login.
- Rounds open at the restart go on: their next job is submitted the new way.
- Dev: the `gateway` block and the policy's changes are taken out again, and a restart.
- Going back on prod is the same.

## 12. What was tried

On 2026-12-22, from the dev host, with the key the gateway's administrator named (§5.7). Requests were sent
by hand and by Claude Code itself; Claude Code ran with an empty home and none of the account's settings,
first through a forwarder that wrote down every request, then inside the sandbox script the jobs run in.
The lines are §8's.

| | Tried | Result |
| --- | --- | --- |
| 1 | Claude Code from its program file alone, empty home, no agent mode | Answers through the gateway and asks nothing. Works with the file tools and with Bash, in the stream format the jobs use. One request per turn, to the model named, and no request to another model or address. |
| 1 | The same inside the sandbox script, with the program and the key file mounted read-only and only the gateway's host allowed | Works. The key is read from the file by the command. |
| 2 | The login file, the account's configuration and the operator's other tools' settings, in that sandbox | Absent. A child job that asks for the Claude mode: not tried, it needs a job submitted through csub. |
| 3 | Cache through the gateway | Tokens written to the cache by one request are read from it by the next, by hand and in Claude Code's own turns. Against a job on the login: not tried. |
| 3 | Claude Code's cost figure | It names the model by the vendor's name behind the prefix and counts at list price. Its figure for a run equals the logged requests' tokens at the gateway's prices, cache writes and reads included. |
| 3 | `--max-budget-usd` | Stops the run after the request that passes it, with an error result that says so. |
| 4 | Management routes with the key: the key's own information, keys, users, teams, spend, health, settings | Each refused. |
| 4 | Other routes with the key | Files, batches and stored vectors answer with empty lists. Every model's description is readable. The pass-through reads a vendor's model list and refuses a message. A model named without the prefix is refused. Making a key: not tried, it would have changed the gateway. |
| 5 | A vendor's web search; an image given by an address | Both pass, for both vendors. |
| 6 | The vendors' hosts from the sandbox | Refused by the proxy. The gateway's host from a job that is not given it: by the same rule, not tried apart. |
| 7 | The gateway's budget | Not tried: the key has none that can be read, and there is no second key. |
| 8 | The judge's one request: a crop set's whole evidence (16 crops, 32 images, 2.6 MB as sent), the verdict's form required | Both vendors' models answer in about a quarter of a minute with exactly the verdict object and one finding per crop, and the gateway states the cost: about a third to a half of what the live judge's job cost on that set. No model the institution hosts reads images. |
| 8 | The crops' raw images, grey PNGs of 16 bits | One vendor's model reads them as white and held the set back for it; an 8-bit copy of the same pixels it reads right. The other vendor's model reads both right. |
| 9 | A full round on dev | Not tried: it is the build. |
| 10 | A wrong key | The gateway refuses each request. Claude Code tries eleven times, then ends with an error result that names the refusal and its status. The model list is refused for it too. The repair agent's finding: not built. |

Found beside the lines:

- **A job request's environment is readable on the node.** csub writes a request's environment into the
  script it hands to LSF and into the command line of the sandbox. A value exported that way, a made-up one
  in the trial, stood on the command lines of six processes, which every account on the host can list.
  Whether LSF also shows the script to other accounts could not be asked from the dev host. Hence §5.2.
- **The gateway states no cost with a streamed answer.** Hence §5.4. With an answer that is not streamed
  it states the vendor's list price, with no margin and no discount.
- **Claude Code's base address may be plain HTTP on the loopback**, which the forwarder used. No design
  rests on it.

Not tried, and first in the build (§9): a job on a compute node. Dev's policy does not allow the gateway's
host, and a change of it is a change of the running installation.
