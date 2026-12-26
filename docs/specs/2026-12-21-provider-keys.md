# MIA: models through the institution's gateway, and judges on other models — Spec

**Status:** v0.5 · 2026-12-23 · approved by the user 2026-12-23, built, and tried on dev 2026-12-24 (§12). The
first comparison of judges and what the user decided on it are §13. The request is the user's (2026-12-21): agent jobs stop
using the operator's Claude Code login; a crop judge can be set to another vendor's model and compared with
the judge of today. v0.1 and v0.2 designed a key gateway of our own; they are in this file's history. v0.3
is the way the user chose (2026-12-22): every model is reached through the institution's LiteLLM, with one
key made by its administrator, set up on dev first, then prod, after which dev runs on the login again. It
takes in what an outside review (2026-12-22) said that still applies (§4.3). v0.4 is v0.3 after the gateway
was set up and tried from the dev host the same day. §12 holds what was tried and what it showed, and the
design follows it: how a job is given the key (§5.2), how a refused key is noticed (§5.4), which images a
judge is sent (§5.5), what the key is today and what is asked of it (§5.7). v0.5 takes in a second outside
review (2026-12-23), each point of it checked against the code (§4.4). Calls marked *my call* are the
author's and the user's to change; §10 lists what only the user can decide.

## 1. Intent

- Agent jobs and judges reach their models through the institution's gateway, with a key of the
  installation. No job holds the operator's Claude Code login, the account's configuration or a vendor's key.
- The key is as narrow as the gateway allows (§5.7): the installation's models. It works only inside the
  institution's network. What can be spent is bounded at the vendors, by the limit each account has.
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
- What the installation can spend is bounded whatever its jobs do: by the spend limit of each vendor's
  account, which the user has set (§5.4).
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
| A count that is readable and not final | No count of ours exists. A job with no readable cost is booked at its reservation, as today. What the gateway counts is the gateway's, and the vendors' limits bound it. |
| The network promise must cover every kind of csub job | Taken (§5.3): `mia up` and buffer-api refuse a policy with a queue for multi-node jobs, which run on the node's own network, and check the policy they generate, not only its parts. |
| Prices are more than the table held | No table (§3). |
| Evidence left out must escalate by rule; every crop must be covered; no installation paths; a stronger line for a new judge | Taken (§5.5, §5.6). |
| Keep the comparison of three | Kept (§5.6). |

### 4.4 What the second review said, and what became of it

Each point was checked against the code and holds. The review's point about which key dev's trial uses is
left out by the user: the installation runs on the key it has.

| The review's point | Here |
| --- | --- |
| csub mounts directories, never a file | The key and Claude Code's program are each alone in a directory, and the directory is mounted (§5.1, §5.2). A worker that binds the key's directory reads a replaced key. |
| A host of the base policy is approved for every dataset | The gateway's host is not in the base policy. The `gateway` block names it, the generated policy holds it, and the worker adds it to an agent job after the dataset's hosts are settled (§5.3). |
| The month's budget is not a ceiling | No budget is set at the gateway. The bound is each vendor account's own spend limit, which the user has set (2026-12-23, §5.4). |
| The cost rules do not fit every agent job | Narrowed to what is there (§5.4): reservations stay where they are, autodev reserves no dollars, one price factor, and the judge's program writes its cost where Claude Code's is read. |
| The scrub misses ways out of a job | Three places named (§5.2): what a worker reads from a job, a record's keys, a commit before it is published. |
| A refused model list is not every refusal | Said (§5.4): what the finding sees and what it does not. autodev's one rerun stays as it is. |
| The collector's evidence is not the live judge's | One builder for both, two digests per item, and a kept run is reused only while its inputs are the same (§5.6). |
| The line for a new judge needs a floor, and labels given blind | Taken (§5.6). |
| Smaller: the question sent twice, the 8-bit copy undefined, 64 findings, the build order, jobs open at the restart | Taken (§5.5, §9, §11). |

## 5. Design

### 5.1 The gateway and the key

```yaml
gateway:
  url: <the gateway's address>
  key_file: <path>               # the installation's key and nothing else
  claude_code: <path>            # Claude Code's program, alone in its directory (§5.2)
```

- With a `gateway` block, every agent job and judge of the installation goes through it. `agent.model` and
  `judge.model` are names the gateway lists: the vendor's own model name behind the prefix under which the
  gateway routes to the installation's account with that vendor (`<prefix>/claude-opus-5-5`). `mia up` asks
  the gateway for its models and refuses a name it does not list.
- An installation with no `gateway` block runs as today, on the login, with Claude models only. Both ways
  stay in the code, and one place decides between them: where an agent job's request and command are made.
  Which way an installation runs is read when it starts. Changing it is the operator's act: the block, the
  model names (the gateway's have its prefix), the policy's `[agents]` table, and a restart.

The key file:

- is a regular file of the installation's account, mode 600, and no link. Its directory is of mode 700 and
  holds nothing else;
- is on the shared disk, under a root csub may mount (`allowed_roots`) and outside the account's home, of
  which csub mounts nothing. Its directory is inside no directory that the layout gives to a job, and it is
  in no checkout;
- is read by agent jobs and judges, which are given its directory, read-only (§5.2): csub mounts
  directories, never a file. Also by `mia up`, and by the buffers worker, for the repair agent's question
  (§5.4). That worker binds the directory read-only and opens the file by name each time it asks, so a key
  replaced by a rename is the one it reads next. No other worker and no other job is given it.

`mia up` checks the first two from the file's metadata and the layout, and refuses to start otherwise. The
operator writes the file with a shell whose history does not keep the key (`umask 077; cat > <path>`): the
admin guide says so.

### 5.2 What a job is given, and what it no longer has

**An agent job** (match, debugger, developer, judge, diagnosis):

- **The key's directory, mounted read-only, and the gateway's address in its command.** The command's first
  lines set the address and read the file into the variable Claude Code takes a key from. The worker names
  the mount and never reads the key. Everything else Claude Code is told (no requests beside those for the
  model, the cache's lifetime) stands in the command, as now. Tried in the sandbox, with the file itself
  mounted, past csub (§12).
- **The gateway's host**, added to the request last (§5.3), and no vendor's host.
- **Claude Code's program**, by its directory mounted read-only: the directory of the file
  `gateway.claude_code` names, which holds that one version's program and nothing else, installed by the
  operator with a release. So prod's jobs run the version that was tried on dev.
- **No Claude mode.** The request asks csub for no agent mode, and the policy's `[agents]` table is empty.
  It is that mode which binds the login and copies the account's configuration, so with the table empty no
  job and no job's child can be given either, whatever it asks for. The job's home is the empty directory
  csub makes for it.

**Where the key then is:** in the key file, and in the environment of the processes inside an agent job's
sandbox, which only the account's own processes can read. It is in no job request, no job script, no
command line, no activity's arguments or result and no worker but the buffers worker, which reads the file
when the repair agent asks its question.

**Scrubbed.** The secret pattern gains the shape of the gateway's keys and of OpenAI's. Beside the records
and posted texts it cleans today, it is applied where a job's words leave the job:

- to what a worker reads from a job's files (`read_untrusted`), before any of it is reduced to a result. So
  no activity result, history or ledger row takes a key from a reason, a draft or a message a job wrote;
- to a job record's keys as to its values;
- to a commit an agent made, before autodev publishes it: one whose changes hold a secret's shape is not
  pushed, and the round fails saying so.

Two things a job writes are acted on as written, so nothing in them is replaced; one that holds such a shape
is refused. A match's binding fails the match, which names the line: a file whose name has a key's shape is
never bound under another name. A record fix, which goes to the public catalog as the debugger wrote it, is
not filed.

A job that prints its environment into its transcript leaves no key in the record. A key that a job encoded
passes all three (§5.8).

**Every other job** (smoke, crop, verify, stage) gets neither the key nor the gateway's host.

### 5.3 Hosts and the policy

- **The gateway's host is no dataset's host, and it is not in the base policy.** Every host of the base
  policy is approved for every dataset (`HostCheck.base_patterns`). So the `gateway` block alone names the
  gateway's host, and the two writers of the generated policy add it there, as they add the package hosts.
  It is in no answer about a dataset's hosts: not usable for one, not approved as anything, not among the
  hosts a dataset waits for or a refused job notes. It is never approved, by a person or automatically, by
  its name, by a pattern over it or by a domain above it, and a row the ledger already holds for it
  approves nothing.
- **The worker adds it last.** An agent job's request gets the gateway's host after its dataset's hosts
  were checked, joined by the dataset's other usable hosts and counted for slots (`_given`, `_slot_hosts`).
  So it takes no slot and is outside the transfers, it is never refused as a dataset's host, and a judge,
  which is given no dataset's host, has the gateway's and no other. A crop job, which runs a snippet, is
  never given it. autodev's agent and judge jobs get it the same way.
- **The vendors' hosts are no job's hosts.** With a gateway, the API and login hosts of the vendors and
  every pattern that covers one are never approved either.
- **The policy that is generated is checked whole.** `mia up` and buffer-api both write it. Each refuses to
  write one that allows a vendor's host, or the gateway's by a pattern or from the base policy; an approval
  of such a host that the ledger already holds is left out and named.
- **No job on a node's own network.** A multi-node csub job runs outside the proxy. `mia up` refuses a
  policy with a queue that takes such jobs. Dev's policy has none; prod's is read at the rollout.

### 5.4 Cost and budgets

- **One budget per job, as now.** Claude Code is given the budget it is given today and stops itself at it:
  a dataset round's agents and judge the round's limits (`limits.agent_max_budget_usd`,
  `limits.judge_max_budget_usd`), autodev's developer and review judge `agent.max_budget_usd` and
  `judge.max_budget_usd`, which a gateway makes required. The judge's program makes one request with a
  limit on its output.
- **Reservations stay where they are.** A dataset round reserves its agents' and its judge's budget in the
  ledger. autodev's jobs reserve slots on hosts and no dollars, as today: bringing autodev's spend into the
  ledger is not part of this.
- **A cost is read in one way.** What a job cost is the `total_cost_usd` of its result, which the job's
  record keeps as the agent's cost. A round's settlement and the repair agent's closing of a slot book that
  figure times `autonomy.price_factor`, through one function. A job with no readable cost is booked at its
  reservation. The judge's program writes a result of the same shape, with the cost the gateway stated, so
  both read it as they read Claude Code's.
- **What Claude Code's figure is worth.** Claude Code knows a model by the vendor's name behind the
  gateway's prefix and counts at the vendor's list price, which is what the gateway counts, also for tokens
  written to and read from the cache; `--max-budget-usd` stops a job as it does on the login (§12). The
  gateway states no cost with a streamed answer, which every answer to Claude Code is, and it states one
  with the judge program's answer, which is not streamed.
- **`autonomy.price_factor`** is one number: what the installation pays for a counted dollar (§10). There
  is no factor per model.
- **What can be spent in all is bounded at the vendors.** Each of the two vendor accounts the gateway
  routes to has a spend limit, set by the user (2026-12-23). The vendor enforces it, for every request
  whatever road it took, so no budget and no limit on requests is set at the gateway: LiteLLM's budget is
  checked against spend it writes seconds late and would bound nothing the vendors' limits do not. The two
  accounts are spent from by everything that uses them, so an installation that reaches a limit also stops
  the operator's other use of that vendor until the limit is raised or renewed.
- **A key the gateway does not know is the installation's matter.** Before it looks at a subject, the
  repair agent asks the gateway for its model list with the key. The gateway answers that request for a
  good key and refuses it for a wrong one (§12); it refuses a key's question about itself, so nothing reads
  the key's budget or spend. A refusal, or no answer, is a finding about the installation, and every
  subject behind it is left alone. The finding ends when the gateway answers. A job's own word that its key
  was refused is never the finding: a job's output is untrusted.
- **What that finding does not see.** The model list is answered while a vendor is down, after a model
  was taken off the key and when a vendor's spend limit is reached. In each of these the jobs fail one by
  one, as they do today when the login lapses:
  Claude Code tries a request eleven times, the job ends as cut off, autodev runs its round once more and
  then stops, and a dataset round ends as it does today. The finding is not passed to autodev, whose one
  rerun is today's.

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

- Named judges need a gateway: the program calls it with the key. `mia up` refuses `judge.judges` and
  `judge.crops.by` in an installation without the block.
- A named judge is the program of §4.2 with a model. An entry sets the model and nothing else: the budget,
  the walltime and the least confidence are those the round's judge has today.
- `judge.crops.by` makes a named judge the crop judge of live rounds. Left out, nothing about who judges
  live rounds changes. The worker reads the setting when it submits the judge's job. The round issues the
  same steps and reserves the same budget either way, so the setting changes which command the next judge
  job runs and nothing that a history holds. No workflow code changes.
- The program writes its answer, the judge's name, the model that answered and the cost in the files and
  shapes the judge's reader and the job runner read today. An assessment records the name and the model as
  the program wrote them: what ran, whatever the configuration says later.

The program:

- sends the question as the instruction, then every other file the evidence list names, in the list's
  order: the list names the question too, and it is sent once. Each
  file is a part of the request of its own, after a part the program writes that names its path: text
  fenced as data (`fenced_text`), a PNG as an image, in the request itself. A file's text cannot pass for
  another file, or for the program's words;
- **sends a grey image of 16 bits as a copy of 8.** A crop's raw image is such a PNG, and one vendor's
  model reads it as white while another reads it right (§12). The copy holds each value divided by 256 and
  rounded down, and nothing is stretched; a test compares it with images of known values. Every judge of
  the program is sent the same copy, so two judges never differ by what their vendor made of a file;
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
  unknown, is recorded as an `escalate`. The worker checks it, outside the model. The parser's limit on
  findings, 64 today, is the set's size where the set is larger.
- **No words of the installation in the evidence.** The names of this installation's directories and hosts
  (`installation_words`) are replaced in the evidence's text before it is listed, whichever model judges. A
  round's id stays: a crop's id begins with it, and a verdict names crops by their ids.

### 5.6 Comparing judges

`mia-data judge-compare <set> --judge <name> …` runs each named judge over each item of an evaluation set and
writes a report. `current` names the judge of the `judge` block.

- **The set.** `collect-judge-set` builds it from the sets a person gave a verdict on. It gains
  `--judged <n>`: the newest n sets the live crop judge judged, with or without a person's verdict. It says
  how many of the set's items a person rejected, and of how many datasets the items are.
- **One builder of evidence.** The collector builds an item's evidence with the function a live round
  uses. Today it has its own, which lists the crops' ids where the round gives each crop's facts and its
  `crop.json`, so its digest never equals the round's. An item keeps two digests: the evidence's as built,
  and the presented one, over what a program sends after the 8-bit copies and the replaced words, with the
  version of that step. Beside an item's evidence the collector writes what the live judge said of exactly
  that evidence at the time, matched by the first digest, where an assessment has it.
- **The runs.** The command runs on the service host with the mia-data service's configuration: its csub
  broker, its worker token, and a budget root named after the set, reserved and settled like any root's.
  Every run is a job. Its workspace is a new directory that holds a copy of the item's `evidence/`, with
  the installation's words replaced, and nothing else; no job mounts an item, where the person's verdict
  and the other judges' answers are. The command, not the job, writes a run's verdict into the item,
  with the judge's model, the question's hash, the presented digest and the program's version. A second
  call runs what is missing and what no longer matches these four, and `--again` runs a judge anew.
- **Where it is.** Sets and their runs are under the work root, each a directory the layout names.
- **The report**, `report.md` in the set and printed:
  - per judge, in all and for each category (modality and label kind): sets and the datasets they are of,
    agreement with the person, false approvals, false rejections, abstentions, each as a count of its
    total, mean cost, mean time;
  - per pair of judges, over the sets with a person's verdict: the sets on which the two differ, and on how
    many of those each was right;
  - the live judge at the time against `current` run now: how often the same judge differs from itself,
    which is the least difference that means anything;
  - every item on which judges differ: with each judge's findings where a person's verdict is there, and
    with the item's directory alone where it is not.
- **What is right is written down first.** A judge is measured against a person's verdict, never against
  another judge. An item without one is listed until a person gives it: `judge-compare --expect <item>
  approve|reject` writes it, and the report is made again from the kept runs. A person gives it from the
  evidence, before any judge's answer on the item is shown.
- **The first comparison** has three judges: `current`, the same model through the program, and another
  vendor's model through the program. The second separates what the model changes from what the way of
  showing the evidence changes.

`mia judge eval` and its runner on the operator's host go: a judge is run in one way.

A candidate becomes the crop judge by a change of `judge.crops.by`, which is the user's decision after the
report. Proposed line for it, on the sets with a person's verdict:

- at least 30 of them are sets a person rejected. A hundred sets with a handful of rejected ones say little
  about the failure that matters, a defective set approved;
- the candidate approves at most a tenth of the rejected sets, however `current` does (*my call*, §10);
- the candidate approves no more of the rejected sets than `current`, in all and in no category by more
  than one;
- its false rejections and abstentions together are no more than `current`'s;
- on the sets where the two differ, the candidate is right at least as often.

The line is read only where the candidate and `current` each have a run on every set with a person's verdict,
made with the model, question, evidence and program as they are now. A kept run of anything else is in no
figure, and the report says how many it left out.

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
  deleted without the operator's own tools stopping. Until one is made the installation runs on the key it
  has, on dev and on prod; a new key is a new content of the key file and nothing else.
- **On that key:**
  - an exact list of models: the agents' and judges' Claude models and each model a judge is to be compared
    on. Claude Code called no other model in the trial;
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
  network, for the key's models and routes, within the vendors' limits, until the administrator deletes it. An
  encoded copy in a job's output is not found by the scrub.
- **One job can spend the month.** No limit outside the job is per job. Claude Code keeps its own budget; a
  job that means harm does not. The vendors' limits are the loss, and until one is raised or renewed no
  agent of that vendor's models runs.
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
  mode, the mounts of the program's and the key's directories, the gateway's host added last) and their
  commands (the address, the key read from the file); the two directories in the layout; the gateway's host
  in the generated policy and outside every answer about a dataset's hosts, the hosts never approved and
  the check of the generated policy; the scrub's three places; the function that books a cost; the repair
  agent's finding; the crop gate's coverage rule and the evidence without the installation's words; one
  builder of evidence for the round and the collector; named judges, the judge program,
  `collect-judge-set --judged`, `judge-compare`; the four documents of the page.
- **Gone:** `agent.api_key_env`, `mia judge eval`.
- **The operator's files:** the key file and Claude Code's program, each alone in a directory of the
  installation's share; the base policy (an empty `[agents]` table, and no host of the gateway or a vendor).
- **Unchanged:** every workflow, the stage tables, the harness, the judges' prompts and verdict format, what
  an agent job may do inside its sandbox, an installation with no `gateway` block.

## 7. Constraints

- **A job request is wire format.** Nothing new is added to one that a recorded history holds.
- **Nothing private in tracked files.** No path of a key file, no host, no account name.
- **A job request's environment is no place for a secret** (§12). The base policy's list of environment
  names stays as it is.
- **Dev is tried with the key prod will use, and goes back.** Each installation has the key in a file of
  its own share, which is the one its jobs may mount. Afterwards dev's `mia.yaml` holds no `gateway` block
  and the operator deletes dev's file.
- **Not yet tried (§12):** a job on a compute node. Everything else the design rests on was tried on the
  dev host, in the sandbox the jobs run in.

## 8. Tests and the trial

Tests, with no gateway, network or cluster:

- with a `gateway` block an agent job's request has no agent mode, the mounts of the program's and the
  key's directories and the gateway's host, and no key in its environment or its command; any other job's
  has neither the host nor the mounts; a judge's has the gateway's host and no other;
- the gateway's host is usable for no dataset: not from the base policy, not by a row the ledger already
  holds, not by a pattern or a domain above it, and it is in no refused job's note and takes no slot;
- a made-up key in a job's reason, in a nested draft, in an error's message, in a record's key and in an
  agent's commit reaches no activity result, no record and no push;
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
- the finding: a refused key holds the subjects, and ends when the gateway answers; a model list that is
  answered while requests for a model fail makes no finding, and the jobs end as cut off;
- the collector's evidence of a kept round has the digest the round's own evidence had; a kept run whose
  model, question, presented digest or program changed is run again.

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
7. A vendor's spend limit reached: not tried, it would stop the operator's other use. What a job then sees
   is written into §12 the first time it happens.
8. The judge's request to each model of the first comparison, and to a vision model the institution hosts.
   The gateway states a cost with its answer, or it does not.
9. A full round of a dataset and of a snippet issue on dev, through the gateway.
10. The key file replaced by a wrong key: jobs fail, the repair agent names the installation and holds the
    subjects; the right key back, the finding ends with no restart.

## 9. Build order

1. The gateway's host in dev's base policy, and one agent job on a compute node by hand: the node reaches
   the gateway, Claude Code's program runs there, csub mounts the two directories. The rest of lines 1
   and 2.
2. The `gateway` block, the checks of `mia up`, the job requests and commands, the scrub, the hosts and the
   policy check. Lines 3, 6 and 7, and lines 4 and 5 again whenever the installation is given another key.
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
7. **The gateway keeps requests and answers for 300 days** (§5.7). **Accepted: the log is the
   institution's own** / ask that this key's bodies are not kept.
8. **A vendor's web search and images by address pass the gateway** (§5.8). **Accepted, with the question
   put to the administrator** / not accepted, which is approach B (§4.1).
9. **The most rejected sets a new judge may approve** (§5.6). **A tenth** / another share.

## 11. Rollout

- Dev: the key file, written by the operator; Claude Code's program; the base policy; the `gateway` block;
  §9's steps 1 to 4.
- Prod: Claude Code's program at the version dev ran; the key file; the base policy; the release with the
  `gateway` block; `mia up` passes its checks; one restart. No job submitted after it has the login.
- A restart stops no job on the cluster. A job submitted before it keeps what it was given until it ends,
  at most its walltime later: the rollout is done when the last such job has ended, which the admin guide's
  checklist says how to see.
- Rounds open at the restart go on: their next job is submitted the new way.
- Dev stays on the gateway until prod has run on it without trouble (the user, 2026-12-26). Going back to the
  login is then, for dev as for prod: the `gateway` block and the policy's changes are taken out again, a
  restart, and the operator deletes the key file once the last job that was given its directory has ended.

## 12. What was tried

On 2026-12-22, from the dev host, with the key the gateway's administrator named (§5.7). Requests were sent
by hand and by Claude Code itself; Claude Code ran with an empty home and none of the account's settings,
first through a forwarder that wrote down every request, then inside the sandbox script the jobs run in.
The lines are §8's.

| | Tried | Result |
| --- | --- | --- |
| 1 | Claude Code from its program file alone, empty home, no agent mode | Answers through the gateway and asks nothing. Works with the file tools and with Bash, in the stream format the jobs use. One request per turn, to the model named, and no request to another model or address. |
| 1 | The same inside the sandbox script, with the program and the key file mounted read-only and only the gateway's host allowed | Works. The key is read from the file by the command. The two files were mounted themselves, by the sandbox script; csub mounts directories only, so a job is given their directories. |
| 2 | The login file, the account's configuration and the operator's other tools' settings, in that sandbox | Absent. A child job that asks for the Claude mode: not tried, it needs a job submitted through csub. |
| 3 | Cache through the gateway | Tokens written to the cache by one request are read from it by the next, by hand and in Claude Code's own turns. Against a job on the login: not tried. |
| 3 | Claude Code's cost figure | It names the model by the vendor's name behind the prefix and counts at list price. Its figure for a run equals the logged requests' tokens at the gateway's prices, cache writes and reads included. |
| 3 | `--max-budget-usd` | Stops the run after the request that passes it, with an error result that says so. |
| 4 | Management routes with the key: the key's own information, keys, users, teams, spend, health, settings | Each refused. |
| 4 | Other routes with the key | Files, batches and stored vectors answer with empty lists. Every model's description is readable. The pass-through reads a vendor's model list and refuses a message. A model named without the prefix is refused. Making a key: not tried, it would have changed the gateway. |
| 5 | A vendor's web search; an image given by an address | Both pass, for both vendors. |
| 6 | The vendors' hosts from the sandbox | Refused by the proxy. The gateway's host from a job that is not given it: by the same rule, not tried apart. |
| 7 | A spend limit reached | Not tried. No budget is set at the gateway; each vendor's account has its own limit. |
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

On 2026-12-24, on dev, with the build merged onto `dev`: the `gateway` block, the key file and Claude
Code's program in the installation's share, an empty `[agents]` table, one restart. Every job ran on a
compute node. Costs are the vendors' list prices, as Claude Code and the gateway state them.

| | Tried | Result |
| --- | --- | --- |
| 1 | A debugger, a match and a crop judge job, in each of two rounds | Each ends with exit 0 and a result of the kind it gives on the login. The request names no agent mode, the two directories read-only and the gateway's host last. The record holds the model by its name at the gateway, Claude Code's cost and the tokens. No key is in a request, a command or a record. |
| 1 | A snippet developer job | Not tried: no round of the trial asked for a new snippet (line 9). autodev's worker submits through the same job runner with the same `gateway` block, and its `check` passes. |
| 2 | A job with the two mounts and no agent mode | Its home is empty: no login file, no configuration of the account, nothing of the operator's home. The key's and the program's directories refuse a write. |
| 2 | A request that asks for the Claude mode | Refused by the broker: the policy permits no agent mode. |
| 3 | The cache, from the records of one dataset's round on the gateway and of its round on the login four days before | Read on both. Of the input tokens of the debugger, the match and the judge, 88%, 89% and 62% came from the cache on the gateway, 94%, 91% and 76% on the login. The inputs differ: the login's round ran 40 and 23 turns where the gateway's ran 18 and 16, and the judge's evidence is built another way since. The same inputs on both ways: not tried. |
| 6 | A request that names a vendor's host | Refused by the broker, for both vendors. |
| 6 | The vendors' hosts, from a job that is given the gateway's host | Refused by the proxy. The gateway is reached, and refuses a request that has no key. |
| 6 | The gateway's host and the vendors', from a job that is given no host | None is reached. |
| 8 | Three judges on three sets: today's judge (Claude Code through the gateway), its model through the program, the other vendor's model through the program | Nine jobs, nine verdicts, none abstains. Both vendors take the request as the program sends it, the limit of the answer's length and the required form included, and the gateway's cost and the token counts are in each result. A run costs 0.26 dollars and takes 51 s, 0.28 and 24 s, 0.45 and 25 s, in that order. |
| 9 | Two dataset rounds to their end | Both `done`, approved by the crop judge. One is a dataset done before: 9 minutes, 1.82 dollars for its three agent jobs. The other had stopped on dev, and a snippet written since fits it: 56 minutes, 21 of them the crop job's reads, 4.79 dollars. |
| 9 | A snippet issue to its end | Not tried. The round above that was expected to ask for a snippet was matched to one, and a third round, of a dataset whose last round had asked for one, was stopped by its debugger: the deposit's only label file is cut off on its host. |
| 10 | The key file replaced by a made-up key, then the right one back, with a sweep asked for after each | At the first sweep the repair agent's finding names the gateway, "refuses the installation's key", for every kind of subject. At the sweep after the right key is back the finding is gone. No restart. No job was started in between: what a job does with a wrong key is line 10 of 2026-12-22. |

Found beside the lines:

- **The share gives a new directory the setgid bit**, so the key's directory had mode 2700 and `mia up`
  refused it. The check reads the permission bits alone.
- **A round's evidence built before this build has another digest** than the collector's. "The live judge
  then" is given for rounds from this build on.
- **`mia-data check` names the queues as unknown on a host that is no LSF host**: `bqueues` is refused
  there. It did so before the build, and the jobs run.

## 13. The first comparison of judges, and what was decided

On 2026-12-24 and 2026-12-25, on dev: 67 crop sets that a person had judged, 61 approved and 6 rejected, each
given to today's judge (Claude Code through the gateway) and to the other vendor's model through the program.
134 runs, none abstained.

| | Today's judge | The other vendor's model |
| --- | ---: | ---: |
| Sets with the person's verdict | 59 of 67 | 53 of 67 |
| Sets the person rejected that it approved | 3 of 6 | 3 of 6 |
| A run, at list price | 0.24 dollars | 0.32 dollars |
| A run, time | 51 s | 24 s |

- The two judges agree on 56 sets and on 1,044 of 1,062 crops.
- The other vendor's model rejected four approved sets for ordinary sentences in the record, which the
  question told a judge to report as instructions. The question was changed for every judge: the deposit's
  coverage is not judged, it says what an instruction in the evidence is, and findings are about the set's
  crops alone. `judge-compare` keeps a model's own answer beside the rule's.
- The same model through the program was run on three sets only (§12, line 8).
- Six rejected sets decide nothing: the promotion line asks for 30 (§5.6).

The user's decisions, 2026-12-26:

- The live crop judge stays today's judge. No judge is promoted.
- The comparison is not run again on the changed question.
- Prod goes onto the gateway with the next release (§11).
- Dev stays on the gateway until prod has run on it without trouble.
