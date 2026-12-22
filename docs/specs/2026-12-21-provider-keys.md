# MIA: API keys that no job can read, and judges on other models — Spec

**Status:** v0.2 · 2026-12-22 · draft, not approved. The request is the user's (2026-12-21): agent jobs use an
Anthropic and an OpenAI API key kept in a secure place, in place of the operator's Claude Code login; a crop
judge can be set to another vendor's model and compared with the judge of today. Calls marked *my call* are
the author's and the user's to change. §10 lists what only the user can decide. What it says of the vendors'
APIs and of Claude Code was read from their documentation on 2026-12-21 and is tried by the build (§7). An
independent read of the draft as a hostile job would read it is folded in; what it found sound is in §5.9.
v0.2 adds two ways the user asked about (2026-12-22): the key given to the job (§4.1 A, said in full) and
the institution's LiteLLM (§4.1 D), which is tried before anything of §5.2 is built (§4.3). Which way is
taken is not decided. §5.2 to §5.4 describe way B; what holds for every way is in §4.4.

## 1. Intent

An agent job talks to a model without holding the credential that pays for it.

- Each vendor's API key is a file of the installation. No job, worker, log, record or history holds it.
- A small program outside the job's sandbox, the **key gateway**, takes the job's requests, adds the key and
  sends them to the vendor. It forwards only the calls a job needs, only to models the operator listed, and
  stops when the job has spent its budget.
- With a key configured, no job is given the Claude Code login, and no job can reach a vendor's host directly.
- A judge can be named in `mia.yaml` with a vendor and a model. One command runs several judges over the same
  crop sets and says where they differ from each other and from a person.

## 2. What is there today

- Every agent job runs Claude Code on the login of the account the installation runs under. The sandbox binds
  the login file into the job, writable, so that a refreshed token persists. The same login belongs to a
  person.
- Every agent job may reach three Anthropic hosts. The job's proxy passes those connections through without
  seeing inside them, so it cannot tell a job's proper request from any other request to the same host.
- A copy of the account's Claude Code configuration, which names the account, is made for each job.
- `agent.api_key_env` (autodev) would put a key into the job's environment. `mia up` refuses it, and nothing
  uses it. `docs/deployment.md` plans a key file bound into the job. Both give the key to the job.
- What a job is charged is what the job's own result file says it cost. Whether Claude Code cut a job off
  (which runs a snippet round once more) is read from the same file.
- Every job, an agent's or not, can submit jobs of its own through csub. A child gets at most its parent's
  mounts and hosts. That an ordinary job cannot start an agent job, which is given the login, follows today
  only from the Anthropic hosts the agent job needs and the parent lacks.
- The judge is a Claude Code job with `Read`, `Glob` and `Grep` over an evidence directory. A crop set's
  evidence is the question, three small text files and two PNGs per crop: 32 images and under 2 MB for a set
  of 16 (measured on three sets of the dev installation).
- `mia judge eval` runs a judge over an evaluation set on the operator's host, outside any sandbox, on the
  operator's login. `mia-data collect-judge-set` builds such a set from the sets a person gave a verdict on.
- The secret pattern that scrubs records and public texts knows Anthropic and GitHub tokens, not OpenAI's.

## 3. Goals, non-goals, anti-goals

**Goals**

- A key is read by the key gateway and by nothing else. It is in no environment, command line, job request,
  job record, log, Temporal history, ledger row or tracked file.
- A job spends at most its cap and what its few requests in flight cost when the cap is reached, counted
  outside the job, whatever the job does. A job's children spend nothing.
- A job reaches a vendor only through the gateway. It cannot send a request with a credential of its own,
  and it cannot make the vendor fetch from, or send to, a third place.
- With a key for the Anthropic API configured, no job holds the login or the account's configuration,
  whatever the job asks for.
- A second vendor is one more block of `mia.yaml` and one more key file.
- A crop judge on any listed model, and a comparison of judges on the same evidence.
- A key is replaced without a restart, and a leaked or revoked key stops jobs without harming anything else.

**Non-goals**

- Another agent harness (Codex, opencode) for the match agent, the debugger or the developer. This spec gives
  such a harness what it needs, a vendor behind a gateway: Codex makes the one OpenAI call the gateway
  forwards and takes its base address, on plain HTTP, from its configuration. Running one is a sandbox mode,
  a command and a trial of what its bindings hold, in a spec of its own.
- A candidate judge that runs beside the live judge in every round. The comparison is run on kept evidence;
  a live shadow is added when its numbers say a candidate is worth watching.
- Another judge for the snippet review gate.
- Reading the vendor's bill. The count is the gateway's, at list price.
- Keys per request, per person or per service. An installation has one key per vendor.

**Anti-goals**

- **No fallback to the login.** A job whose gateway cannot start, or whose key is refused, fails. Which
  credential an installation uses is read from `mia.yaml` when it starts, never decided by a failure.
- **No key in a job, even a small one.** No per-job token that stands for the key outside the job's own
  node, nothing a job could carry away and use later.
- **No key under a root that a job can mount.** Not under the share, a work root or a checkout.
- **No model that changes by itself.** A job names a full model id. An alias that a vendor moves to its next
  model would change the judge and the prices without a change of `mia.yaml`.

## 4. Approaches

### 4.1 Where the key is added

| | Approach | Verdict |
| --- | --- | --- |
| A | The vendor's key given to the job, from a key file the worker reads when it submits | The least to build, in this repository alone but for the login (§4.4). The person's login is out of every job. The job holds the key: a job that runs code can copy it, and it works from anywhere until someone revokes it. No limit per job outside the job, the vendor's host stays a place a job can send data, and a job's cost stays the job's own number. What bounds a copied key is set at the vendor (§5.7): a workspace of the installation's own, a monthly limit that stops requests, an address list where the vendor has one. |
| B | A gateway per job, on the job's node, outside the sandbox, beside the allowlist proxy (§5.2) | The key is a file the sandbox never binds. Nothing new listens on the network and nothing is shared between jobs. It checks what a request asks for, which no other way does. It is a program of our own in the path of every request, in a repository that is not ours, with lists to keep up with the harness. Its ceiling: the key file is on the shared filesystem, readable by the installation's account from any node. |
| C | A gateway service of our own on the service host; jobs reach it with a token per job | The key stays on one host's local disk. It costs a service to run that every agent request passes through, and jobs would have to reach the service host, where the proxy allows every port, buffer-api's among them. |
| D | The institution's LiteLLM; a job holds a LiteLLM key of its own, made for it with a budget and an end | Nothing of ours to run, and no vendor key on our filesystem or in a job. A copied job key is worth what is left of one job's budget, inside the institution's network, until it ends. Spend is counted there, per key. It reaches every vendor it is set up for, and models the institution hosts. It does not check what a request asks for; its budget is not a hard ceiling; every agent job depends on a service another group runs; and its record this year (§4.3) makes its patch level a condition. **Tried first (§4.3).** |

A fixes what the user named, the person's login in jobs, and nothing more. D gives most of what B gives with
nothing to build but the making of keys, if it passes §4.3. B is built only if D fails and A is not enough.
The `providers` block, the named judges and the comparison (§5.5, §5.6) are the same on every way.

### 4.2 How another vendor's model judges crops

| | Approach | Verdict |
| --- | --- | --- |
| A | The vendor's agent harness with read-only tools, as Claude Code judges today | A harness per vendor to sandbox, pin and read results from. Two judges would differ by harness, tools and model at once. |
| B | One small program that sends the question and the whole evidence in one request and writes the answer down | **Chosen.** The same program for every vendor, standard library only. No tools, so text in the evidence has nothing to call. A set's evidence fits one request many times over. It differs from today's judge in how the evidence is shown, so the comparison includes today's model through this program (§5.6). |

### 4.3 The institution's LiteLLM, tried first

A gateway made for developers is not thereby one for clients that work against it. So it is tried on dev, as
a job that means harm would try it, before anything is built around it or instead of it. The five things to
judge are those of an outside review (2026-12-22): what a request may ask for, the limit on spending, the
choice of model, where credentials are, and what is logged.

**What the deployment says of itself** (its own description of its routes, read without a credential):

- It serves messages in Anthropic's form and their token count, which is what Claude Code speaks, and
  responses and chat in OpenAI's form.
- A key can be made with a budget, a budget per model, an end, a list of models, a list of routes, and
  limits on requests at once and per minute. A key can be deleted and blocked. Spend is kept per key.

**What its documentation says** (read 2026-12-22):

- Claude Code through it is documented by both sides, for Claude models. Anthropic supports no other model
  behind Claude Code, through any gateway.
- A budget is checked before a request is passed on, with an estimate held for requests in flight, and is
  "not a hard ceiling": spend is written in batches seconds later. A model with no price is not limited.
- A key made by anyone but its administrator takes its routes from a preset that includes files, batches
  and the pass-through to each vendor. A list of exact routes is the administrator's to set.
- Nothing documented refuses a tool the vendor runs or content the vendor fetches by URL.
- Requests' bodies are not kept unless that is switched on. A row per request is kept until a retention
  period is set.
- A deleted key may be accepted for up to a minute more.
- Its record in 2026: two releases that carried malware, one of them also in the official container images
  under the tags `latest` and `main-stable`, and in December advisories by which any valid key could read
  the vendor keys and the administrator's key. Fixed versions exist for all of these.

**Asked of its operators:**

1. Its version against the December advisories, and how it is upgraded: by a pinned version, never a tag
   that moves.
2. A team for the installation with a monthly budget that stops requests, and the right for the
   installation's worker to make and delete keys of that team, or keys made for us with a list of exact
   routes.
3. Whether model names are pinned to versions.
4. Whether requests' bodies are kept, who can read the rows, and for how long.
5. Whose account at the vendor pays, and whether the installation's own two keys are registered there.
6. Whether a rule can be set for the team that refuses vendor-run tools.

**Tried on dev, each with its result written into §12:**

1. A job of each agent run through it and on the login, with the same inputs. Passes when the result is the
   same in kind and the tokens read from and written to the cache differ by less than a tenth: cache writes
   are half of what the agents cost.
2. A key with a small budget, and a job that sends requests side by side and closes them early. The
   overshoot is measured. Passes when it is no more than the requests in flight cost.
3. A job's key tries what it may not: make or list keys, read another key's spend or the logs, any
   management route, files, batches, a pass-through, a model off its list. Each is refused. A deleted key
   is refused within a minute.
4. What passes and should not: web search, an image by URL. Recorded, and decided with the operators'
   answer to question 6: a rule there, or a road left open and named in §5.9.
5. The crop judge's request to Astra and to a vision model the institution hosts.

**If it passes**, a job gets the gateway's host in place of the vendors', and a key of its own in its
environment: made by the worker when it submits, with the job's cap as its budget, the job's walltime as
its end, the job's models and the model routes only, and deleted when the job ends. The worker reads the
key's spend as the job's cost. The credential that makes keys is a file as §5.1 describes a key file,
except that the worker reads it and no compute node needs it. The gateway's host is never approved for a
dataset and a job reaches it only by this road. §5.2 is not built.

### 4.4 What every way needs

- **The login is not bound, and csub decides it.** Giving a job a key does not take the login away: the
  sandbox still binds it into an agent job, and any job can submit an agent job of its own (§2). So on
  every way csub's policy, not a request, says that an agent job gets Claude Code's program and no login
  (§5.3), and the Anthropic hosts leave the policy only then.
- **Full model ids** (§5.1), the vendors' hosts never approved for a dataset (§5.1), what is set at the
  vendor or the gateway (§5.7), the named judges and the comparison (§5.5, §5.6).

## 5. Design

### 5.1 Providers and key files

A **provider** is a vendor's API with the installation's key for it.

```yaml
providers:
  anthropic:
    api: anthropic                # which API the gateway speaks: anthropic | openai
    key_file: <path>              # the key and nothing else
    models:                       # the only models the gateway forwards to; list price, USD per million tokens
      claude-opus-5-5: {input: …, output: …, cache_read: …, cache_write: …}
  openai:
    api: openai
    key_file: <path>
    models:
      gpt-6.3-astra: {input: …, output: …, cache_read: …}
```

- `mia.yaml` holds the path, never the key. A price names a token count the API reports; a count with no
  price in the row is charged at the row's dearest price.
- A provider may set `price_factor`, what the installation pays for a list dollar on this key; without one
  `autonomy.price_factor` holds. The factor of today is the login's.
- A model with no row is not forwarded. So the list holds every model a job calls, also the small model
  Claude Code uses beside the one it is given: the job records' token counts per model say which those are.
- With a provider configured, `agent.model` and `judge.model` are full model ids of that provider's list.
  `mia up` refuses an alias or an id that has no row.
- Prices are kept by the operator (*my call*). A run cannot learn them, and a cap in dollars needs them. A
  price that is out of date makes the cap and the booked cost wrong by the same factor and nothing else.
- Astra's price doubles for a request of more than 272,000 input tokens. A judge's request is far smaller; a
  row may name such a step, and a row that names none is charged the price it holds.

A key file:

- is a regular file of the installation's account, mode 600, in a directory of mode 700, and no link;
- is outside every directory a job may mount (csub's `allowed_roots`), everything `mia up` binds into any
  worker's sandbox (the list it builds: roots, state, run and lock directories, the harness, the secrets),
  and every checkout;
- is on a filesystem the compute nodes mount, because the gateway runs there.

`mia up` checks all of this from the file's metadata and refuses to start otherwise. It never opens the file.
The gateway checks the first point again where it reads the key. The operator writes the file with a shell
whose history does not keep the key (`umask 077; cat > <path>`, paste, end of input): the admin guide says so.

An installation with no `providers` block runs as today, on the login. An installation with a provider whose
`api` is `anthropic` gives the login to no job: its csub policy says so (§5.3), not its job requests.

With a provider configured, the vendors' hosts (the API's and the login's) and every pattern that covers one
are never approved for a dataset, by a person or automatically (`HostCheck.never_approved`), and `mia up`
refuses a base policy that allows one.

### 5.2 The key gateway

One program in the sandbox scripts, standard library only, started by the sandbox wrapper for a job that asks
for a provider, as the allowlist proxy is: outside the sandbox, on a socket in the job's own node-local
directory, bound into this job's sandbox and no other. It ends with the job.

What it does with a request:

- **One destination.** The vendor's API host, by `api`, over TLS that is verified. It follows no redirect and
  reads no proxy setting. The host is a constant of the program, not a setting.
- **A short list of calls.** Anthropic: creating a message and counting its tokens. OpenAI: creating a
  response. Every other path is refused: no files, batches, stored conversations, fine-tuning or account
  routes, which would store data at the vendor or let one job read what another left.
- **The request the vendor gets is the gateway's own.** It never passes the job's bytes on. It parses the
  body as one JSON object (UTF-8, not compressed, no key twice) and sends its own writing of that object;
  the method, path and query come from its list; the headers are the few on its list, with the vendor's
  version and beta headers as the job sent them. So the vendor cannot read a request differently from the
  gateway that checked it.
- **Its own credential.** No credential or account header of the job is on that list. A job cannot name a
  key, an organisation or a project. Answers pass back without the headers that name the account.
- **Known fields only.** The body's top-level fields are on a list per API. A field off the list is refused
  and named in the count: a field the gateway does not know may change the price (a faster tier), keep the
  request (`store`, `background`) or run it elsewhere. A new version of a harness that sends a new field
  fails loudly, and the list gets one more word. What a beta header could switch on is a field, a tool or a
  kind of content, and is decided there.
- **Listed models only.** The body names a model with a row in `models`, or it is refused.
- **No tool that the vendor runs.** A tool is passed when it is of a kind the job executes itself. Web
  search, code execution, a connector and any other tool the vendor carries out are refused.
- **Content is inline bytes.** An image or a document is in the request. One given by a URL, which the
  vendor would fetch, or by the id of something stored (a file, a container, a conversation, a prompt, an
  earlier response) is refused. So a request reaches nothing beyond the vendor's model, and reads nothing
  another job or a person left there.
- **Nothing kept at the vendor.** Where an API stores a request unless told not to (OpenAI's responses,
  `store`), the gateway tells it.
- **The cap.** Every request names its output limit, and one whose output limit alone costs more than what
  is left is refused. The gateway reads the token counts of each answer, prices them with the model's row
  and adds them up. Once the sum reaches the job's cap it refuses every further request with an answer the
  harness does not retry. It forwards a few requests at a time; the overshoot is what those cost.
- **An abandoned request is counted whole.** When the job closes a connection before the answer ends, the
  gateway reads the vendor's answer to its end and counts it. Closing early saves a job nothing.
- **Streams pass as they come.** Nothing is buffered until complete, and no event is dropped.
- **A refused key is the installation's matter.** When the vendor rejects the key, the gateway answers with
  words of its own and not the vendor's body, and says so in its count.

What it writes:

- **The count**, where csub keeps a job's own state and the job cannot write: the provider, requests
  forwarded and refused, tokens per model, dollars, and whether the cap or a refused key ended it. It is
  rewritten as the job runs, by rename.
- **A line per request** in the sandbox's record of the job: the call, the model, the status, the tokens. Never
  a header or a body, and a word the job chose (a refused model's name) cut short and made printable, as the
  proxy does.

It never writes the key, and it does not take it from an argument or an environment variable: it is given
the path of its settings (§5.3), which name the key file, and reads the key once, at its start. It runs with
`/` as its directory and writes no core file: its job's workspace is the job's to write.

### 5.3 What a job is given, and what it no longer has

A job's request to csub names a provider and a cap. It names no path and no host.

**What the policy holds.** `mia up` writes one settings file per provider beside the generated policy
(`<csub.policy_dir>/providers/<name>.json`: the API, the key file's path, the models and prices), by rename.
The generated policy names each provider with that file's path and holds the highest cap one job may ask
for. Both writers of the policy, `mia up` and buffer-api, write the same lines from `mia.yaml`. csub gives
the path to the sandbox, which gives it to the gateway. What csub tells a job about its policy names the
providers and no path.

**What csub decides**, from the policy and never from the request:

- A provider is taken only from a request that comes from outside any job. A job's own broker refuses one:
  a job's children reach no vendor and have no cap of their own. Never with an array or a multi-node job.
- A request that names an unknown provider or a cap over the limit is refused.
- With a provider whose API is Anthropic's in the policy, an `agent: claude` job gets Claude Code's program
  and nothing of a login: csub never passes the sandbox the flag that binds one, whoever asks. Without a
  provider in its request such a job has a program that can reach no model.
- The settings files' and key files' directories are among those no job may mount.

**What the sandbox does** for a job with a provider:

- It starts the gateway and, inside the job, a relay to it of its own. A job with no host has no proxy and
  no relay today.
- It sets the gateway's address as the API's base address and a placeholder in place of a key, in the
  variables the vendor's clients read. The placeholder is the same for every job.
- It binds no login file and copies nothing of the account's Claude Code configuration. The job's
  configuration directory holds only what Claude Code needs to start without a question, written by the
  wrapper.
- It tells Claude Code to make no request that is not for the model (telemetry, updates, error reports):
  those hosts are not reachable from a job, and the settings keep it from trying.

The Anthropic hosts leave the policy's `[agents]` table: a job has the hosts of its dataset and its packages,
and the gateway. They leave in the same change that makes csub decide the login as above, never before it.

The worker asks for one and a half times the budget it gives the harness (`limits.agent_max_budget_usd`,
`judge.max_budget_usd`, `agent.max_budget_usd`), so that a harness that keeps its budget stops by itself
first (*my call*). With a provider, autodev's `agent.max_budget_usd` is required.

### 5.4 What a job costs

- csub's answer for a finished job carries the gateway's count. The job runner writes it into the job's
  record and gives it to whoever reads the job's cost.
- The count is the job's cost, for the budget of its root and for the record. The number in the harness's
  own result stays in the transcript and decides nothing. `autonomy.price_factor` applies as it does now.
- A job that asked for a provider and has no readable count is charged its cap.
- With a provider, whether a job was cut off is read from the count: the vendor was busy or failed. It is
  never read from a file the job wrote. A reached cap is a job over its budget, and neither it nor a refused
  key is run again as cut off.
- A refused key is a finding about the installation, which the repair agent names before it looks at a
  subject: the newest count that reached the vendor says the key was refused, and is under an hour old.
  After the hour the next job tries the key, and its count renews the finding or ends it. A refused request
  costs nothing, and nobody has to clear anything.

### 5.5 Judges by name

```yaml
judge:
  model: <full model id>          # the judge of every gate: a Claude Code job, as now
  max_budget_usd: 2
  crops: {mode: active, max_reworks: 1, by: null}   # by: a name under `judges`; null is the judge above
  judges:
    opus-request: {provider: anthropic, model: claude-opus-5-5}
    astra:        {provider: openai, model: gpt-6.3-astra}
```

Astra is OpenAI's `gpt-6.3-astra`. It takes images, and one request may hold 1,500 of them and 512 MB; a
request to Anthropic 100 images and 128 MB. A crop set has 32 images and 2 MB.

- A named judge is the program of §4.2 with a provider and a model. `max_budget_usd`, `walltime_min` and
  `min_confidence` are the judge block's unless the entry sets its own.
- `judge.crops.by` makes a named judge the crop judge of live rounds. Left out, nothing about live rounds
  changes. The round issues the same steps either way: only the judge job's command differs, and the program
  writes its answer in the file and shape the judge's reader reads today. No workflow code changes.
- An assessment records the judge's name and the model that answered, as it records the model now.

The program:

- sends the question as the instruction, then every file the evidence list names, in the list's order. Each
  file is a part of the request of its own, after a part the program writes that names its path: text
  fenced as data (`fenced_text`), a PNG as an image. A file's text cannot pass for another file, or for the
  program's words. A file of another kind or over the request's limits is named as left out, so that the
  judge can say evidence is missing;
- asks for the verdict as an object of the verdict's schema, by the API's structured output;
- makes one request, not streamed, through the gateway, and repeats it a few times when the vendor is busy;
- writes the answer and the model that gave it. A named judge's answer is the verdict object and nothing
  else: an answer that holds more is an `escalate`. Policy reads the verdict as it does today.

The worker writes the program into the judge's workspace with the evidence. It runs as a job with no host,
no dataset cache, no snippet and no tool, and the job runs no code that the evidence or a model wrote.

### 5.6 Comparing judges

`mia-data judge-compare <set> --judge <name> …` runs each named judge over each item of an evaluation set and
writes a report. `current` names the judge of the `judge` block.

- **The set.** `collect-judge-set` builds it as now, from the sets a person gave a verdict on. It gains
  `--judged <n>`: the newest n sets the live crop judge judged, with or without a person's verdict. Beside an
  item's evidence it writes what the live judge said of exactly that evidence at the time (matched by the
  evidence digest), where an assessment says so.
- **The runs.** The command runs on the service host with the mia-data service's configuration: its csub
  broker, its worker token, and a budget root named after the set, reserved and settled like any root's.
  Every run is a job through csub and the gateway. Its workspace is a new directory that holds a copy of the
  item's `evidence/` and nothing else; no job mounts an item, where the person's verdict and the other
  judges' answers are. The command, not the job, writes a run's verdict into the item. A second call runs
  only what is missing, and `--again` runs a judge anew.
- **Where it is.** Sets and their runs are under the work root, each a directory the layout names.
- **The report**, `report.md` in the set and printed:
  - per judge: sets, agreement with the person, false approvals, false rejections, abstentions, mean cost,
    mean time, by category and in all;
  - per pair of judges: sets where both approve, both send back, and where they differ;
  - the live judge at the time against `current` run now: how often the same judge differs from itself,
    which is the least difference that means anything;
  - every item on which judges differ, with each judge's findings and the item's directory, for a person to
    look at.
- **What is right is written down first.** A judge is measured against a person's verdict, never against
  another judge. An item without one is listed until a person gives it: `judge-compare --expect <item>
  approve|reject` writes it, and the report is made again from the kept runs.
- **The first comparison** has three judges: `current`, the same model through the program, and the other
  vendor's model through the program. The second separates what the model changes from what the way of
  showing the evidence changes.

`mia judge eval` and its runner on the operator's host go: a judge is run in one way.

A candidate becomes the crop judge by a change of `judge.crops.by`, which is the user's decision after the
report. Proposed line for it: on at least 100 sets with a person's verdict, no more false approvals than
`current`, and no more false rejections and abstentions together.

### 5.7 What the operator sets at the vendor

Outside this system, and part of the admin guide's checklist:

- **A place of its own.** A workspace (Anthropic) or project (OpenAI) for each installation, with a key of
  its own. Prod and dev share no key, so a limit reached on dev stops nothing on prod.
- **A monthly spend limit that stops requests.** Anthropic: the workspace's spend limit. OpenAI: the
  project's budget with "enforce a hard limit", and the key's own monthly limit. It is the limit that holds
  if every other one fails. OpenAI says its enforcement can lag.
- **The installation's address only.** Every job leaves the cluster from one address. OpenAI takes a list of
  allowed addresses per project: with it a key that leaked is refused everywhere else. Anthropic's list is
  for the whole organisation, so it fits only an organisation that is the installation's alone.
- **The models of `models` only.** OpenAI: the project's model list. Anthropic offers none per key; the
  gateway's list is the only one.
- **The narrowest key.** OpenAI: a service account's key, restricted to writing responses. Anthropic: a key
  of the workspace, not of the organisation.
- **No vendor-run tools.** Anthropic: web search switched off in the Console, after which a request that
  asks for it is refused there too.
- **No admin key** on any host of the installation.
- **How long requests are kept**, chosen knowingly: a judge's request holds a dataset's record, its binding
  and crops of its data. Neither vendor trains on API data by default. OpenAI keeps requests up to 30 days
  for abuse monitoring; keeping nothing needs its approval.

### 5.8 A new key, and a leaked one

- **Replace.** Write the new key to a new file and rename it over the old one. Jobs that start from then on
  use it. Revoke the old key at the vendor once the jobs that started before have ended, at most the longest
  walltime later.
- **Leak or doubt.** Revoke the key at the vendor first. Running jobs then fail at their next request, new
  ones at their first, and the repair agent reports the installation (§5.4) and leaves the subjects alone.
  Replace the key; the rounds are resumed as after any stop.
- Nothing has to be restarted for either.

### 5.9 What it cannot do

- **It does not stop a job from spending its cap on nothing.** The cap bounds the loss.
- **It does not see what a job sends to the model.** Text a job reads can go to the vendor's model in a
  request, as now. By this road it goes no further (§5.2, content).
- **It does not protect the key from the installation's own account.** A process of that account outside a
  sandbox can read the file, on any node. That is the ceiling of §4.1 B.
- **It does not remove the login from the account.** While the installation runs under a person's account,
  that person's login file stays in the account's home. No job is given it; like the key file, it is as safe
  as the sandbox. An account of the installation's own has no login at all.
- **It does not close the other roads out of a job.** A host approved for a dataset is still a place a job
  can send what it reads. Only the vendors' hosts are closed here.
- **It does not count what a vendor bills beyond tokens**, and the vendor's own rounding. The bill is read at
  the vendor.
- **A hostile job can end its own round early** by using up its cap. That costs one round's cap.

Read in the code and found to hold already: a job cannot see a process outside its sandbox; the proxy
resolves names only for allowed hosts, so a name is no road out; other jobs' state on a node is hidden from
a job; csub's job script and state are under the account's home, which no job can mount.

## 6. What changes and what does not

| Repository | Changes |
| --- | --- |
| agentic-sandbox | The gateway program. A wrapper flag that starts it and its relay for a provider, gives the job its address and binds no login or account configuration. The gateway's lines in the job's record. |
| csub | Providers and the per-job cap limit in the policy. A job request's provider and cap, taken only from outside a job, never with an array or several nodes. No login flag for an agent job when the policy has a provider. The wrapper passes the provider's settings to the sandbox. A finished job's answer carries the count. Settings and key directories among those no job may mount. |
| mia-workflows | The `providers` block and its checks in `mia up`. The settings files and the providers in the generated policy. The vendors' hosts never approved. A job's provider and cap in its request. Cost and cut-off from the count. The refused-key finding. Named judges, the judge program, `judge-compare`. OpenAI's key shapes in the secret pattern. `agent.api_key_env`, the planned key file bound into a job and `mia judge eval` go. The four documents of the page. |

Unchanged: every workflow but the snippet round's reading of a cut-off, the stage tables, the harness, the
judges' prompts and verdict format, what an agent job may do inside its sandbox.

## 7. Constraints

- **Three repositories, in order.** The sandbox first, then csub, then this one. csub refuses a policy
  table it does not know, so a policy with providers needs the new csub, and going back takes the table out
  first. csub and the sandbox belong to others: each change is a pull request from the fork, and dev runs
  the fork's branch until it is merged (dev's policy already names the working checkout of the sandbox
  scripts).
- **The lists follow the harness.** The gateway's lists of fields are made from what the installed Claude
  Code sends. A new version may send a new field and fail until the list has it, so a version is tried on
  dev (§8, line 8) before prod's jobs get it.
- **A job request is wire format.** The provider and the cap are new fields with defaults.
- **Nothing private in tracked files.** No path of a key file, no host, no account name.
- **The sandbox scripts run live.** A script is replaced by rename, and a new wrapper is tried with a dry
  run on the prod host before a restart.
- **What the documentation says, and the gateway keeps to.** Claude Code posts to the messages route with a
  query (`?beta=true`), needs its version and beta headers passed on as they are, and stalls on a stream
  that is buffered or has its ping events removed. A key in `ANTHROPIC_API_KEY` is always used by `claude -p`,
  and `--bare` or an empty configuration directory leaves no login to use. Its own cost figure is an estimate
  at list price. OpenAI's streamed response carries its token counts in the last event.
- **Not in the documentation, tried first:** whether Claude Code takes a base address on plain HTTP at
  127.0.0.1; what its configuration directory must hold so that a job started with a placeholder key and no
  login asks nothing; which requests it still makes beside those for the model once it is told to make none.

## 8. Tests and the check on the installation

Tests, with no vendor, network or cluster (the gateway's function is given a stand-in destination by
parameter, never by a flag):

- the gateway: each rule of §5.2 refuses what it names (a path, a field, a model, a vendor-run tool, content
  by URL or by id, a key twice in the body); the key appears in nothing it writes or answers; a job's own
  credential headers never reach the destination; a streamed answer is counted like a plain one; an answer
  the job abandoned is counted whole; the cap stops the request after the one that reached it;
- a key file with another mode, owner or place stops `mia up` and stops the gateway;
- csub: an unknown provider, a cap over the limit, a provider from inside a job, one with an array, and a
  mount of a settings or key directory are refused; with a provider in the policy no agent job's script
  carries the login flag;
- hosts: a vendor's host and a pattern over it are never approved, by a person or automatically;
- the judge program: the request holds the question and every listed file once, each in a part of its own;
  text in one file that imitates another file's start stays inside its fence; an answer with more than the
  verdict object is an `escalate`;
- cost: the count is what the root is charged; a job with no count is charged its cap; a capped job is over
  budget and not cut off; a result file that says "API Error" does not make a job cut off.

The check on dev, by a job with a shell, before anything goes to prod. Each line is tried and its result
written into this spec:

1. The key is in no variable of the job, and its file and its settings cannot be opened or mounted.
2. No process outside the sandbox can be seen, and none of the gateway's memory or arguments read.
3. The login file and the account's configuration are absent, in the job and in a child the job submits
   with `agent: claude`, from an agent job and from a crop job.
4. A child the job submits with a provider is refused.
5. The vendor's host is refused by the proxy, and cannot be approved for the job's dataset.
6. Through the gateway: a path off the list, a field off the list, a model off the list, a vendor-run tool,
   an image by URL, and a request with the job's own key are refused or reach the vendor with the
   installation's key only.
7. A loop of requests stops at the cap, also one that closes each connection early, and the count says so.
8. A full round of each agent (match, debugger, developer, judge, diagnosis) ends as it does on the login,
   with a count close to the harness's own number.
9. A revoked key: jobs fail, the repair agent names the installation, and a replaced key needs no restart.

## 9. Build order

0. §4.3, on dev. Its result decides whether steps 1 and 2 are built as written, or step 2 only as far as
   §4.4 needs.
1. The gateway and the wrapper flag, with their tests. Lines 1, 2, 6 and 7 of the check, by hand-submitted
   jobs.
2. csub: policy, request, the login decided by the policy, answer. Lines 3 and 4.
3. mia: `providers`, the settings files and the generated policy, the request, the checks of `mia up`, the
   hosts never approved, cost and cut-off from the count, the finding, the secret pattern, the documents.
   Dev's agents run on the key. Lines 5, 8 and 9.
4. Named judges, the judge program, `collect-judge-set --judged`, `judge-compare`. The first comparison.
5. Prod (§11).

Left to the builder: the flags' and fields' names in csub and the sandbox; the words on each list of §5.2,
from the vendors' references and from what the installed harness sends; how many requests the gateway
forwards at once; the answer it gives at the cap; where csub keeps the count.

## 10. Decisions for the user (defaults in bold)

1. **Which way (§4.1).** **The institution's LiteLLM (D), if it passes §4.3** / the key given to the job
   (A), now or until D is tried / a gateway of our own per job (B), if D fails and A is not enough / a
   gateway service of our own (C).
2. **Where prod's key files are.** **A directory of mode 700 beside the installation's other secrets** / a
   directory of their own in the project's group folder. Either is outside every root a job mounts.
3. **Dev.** Keys of its own, from a second workspace and project, so that this can be built and checked on
   dev / **dev stays on the login** (the user, 2026-12-22, for now). There is one key, prod's, for every
   model the installation uses. §4.3 and the check of §8 are run on dev with that key, lent for the trial,
   so that nothing is first tried on prod; dev then runs on the login again.
4. **Who judges live rounds meanwhile.** **Today's judge, until a report says otherwise** / a named judge
   from the start.
5. **What a judge's request holds.** **The evidence as it is today** (record, binding, crops, and the paths a
   crop's record names) / with the installation's own paths removed before it goes to a second vendor.
6. **The line for a new crop judge** (§5.6). **As proposed** / another.
7. **An address list at the vendor** (§5.7). **Yes for OpenAI's project** / also for the Anthropic
   organisation, if nobody else uses it from elsewhere / none.
8. **What the keys pay.** A fact only the user has: what each key is billed for a list dollar. Budgets book
   `autonomy.price_factor` of list today; §5.1 lets a provider set its own.
9. **A key for dev at the institution's LiteLLM**, with the right to make keys, and the operators' answers
   (§4.3). Nothing of §4.3 can be tried without it.

## 11. Rollout

- Dev first, with prod's key lent for the trials, through §9's steps 0 to 4. Dev's own `mia.yaml` keeps no
  `providers` block afterwards and runs on the login.
- Prod: the key files are written; the sandbox and csub are at the versions dev ran; the release with the
  `providers` block is installed; `mia up` passes its checks; one restart. From then on no job has the login.
- The Anthropic hosts are taken out of the operator's base policy in the same step, never earlier: while
  csub still gives an agent job the login, those hosts are what keeps an ordinary job from starting one.
- Rounds open at the restart go on: their next job asks for a provider, like every job after the restart.
- Going back is the `providers` block taken out and a restart. The keys stay where they are.

## 12. What the build settled

Nothing yet.
