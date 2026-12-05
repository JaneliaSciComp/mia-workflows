# MIA: the harness boundary — Spec

**Status:** v0.4 · 2026-12-05 · direction and decisions 1 to 8 (§7) approved 2026-12-05; nothing open. Built and live
on dev: everything of §4. The direction is the user's (2026-12-05): the harness is simple and low in complexity so
that it never causes a failure itself, since the workflows cannot develop it; special cases belong to the debugger and
the snippet. What is marked *call* is the author's. Harness paths are relative to
`mia-snippets/harness/src/mia_harness/`.

## 1. Intent

The harness is the one part of the system no agent can write or repair. Snippets are written, tested and
replaced by autodev; a binding is chosen by the match agent; a stopped round is read by the debugger. A defect in
the harness stops every dataset until a person fixes it.

It has grown by small fixes, each for one host or one file: a host that refuses HEAD, one that leaves the unit
out of `Content-Range`, one that publishes its rate limit, a parser in `describe` for one more format. Each was
small. Together they made the transport (`io.py` and `meter.py`, 788 of the harness's 4,285 Python lines, with
threads and locks) the riskiest code in it, and they taught every agent that a file the harness cannot read is a
reason to change the harness.

This spec draws the line between the harness and everything an agent can change, stops the growth, fixes two
promises the harness breaks today, and deletes what is dead. It does not make the harness smaller: **it is a
freeze, not a simplification.** About 130 lines go. The transport and the meter stay as they are.

## 2. Goals, non-goals, anti-goals

- **Goal:** one written rule says what goes into the harness and what goes to a snippet, a binding or the
  debugger, and every agent that could propose a harness change reads it.
- **Goal:** the harness keeps the promises the rule names. Two it breaks today are fixed (§4).
- **Goal:** what transport promises is a closed list that tests pin, so a new host cannot argue its way into
  `io.py`.
- **Goal:** dead code is deleted.
- **Non-goal:** fewer lines in `io.py` or `meter.py`.
- **Non-goal:** a metadata interface for snippets.
- **Anti-goal:** rewriting code that is complex but generic and working. A rewrite of the transport is the
  likeliest way for the harness to cause a failure, which is what the boundary is meant to prevent.
- **Anti-goal:** any change to what `harness stage` writes. No step here changes it; one that did would change
  `STAGE_VERSION` and restage every volume.

## 3. The boundary

**The harness keeps the promises made to every dataset; a snippet knows one source.**

- **Harness:** which pixels are needed (sampling, placement, splits, the stage plan), what is written (crops,
  pyramids, provenance, reports), the independent checks, the limits (byte cap, hosts, memory, validators, cache
  integrity) and generic transport.
- **Snippet:** what a format means, how its pixels are read (by range or whole, decoding, only the region asked
  for), every variant and quirk of its format and of one dataset's files.
- **Binding:** the choice of snippet and params. **Debugger:** the diagnosis and the advice for the next match.
- **A harness change needs all three:** every dataset needs it, or it keeps a promise; no snippet, binding or
  rerun can do it; it is small and testable without a real host.
- **A harness defect** is the harness breaking its own promise (asking a reader for more than it needs,
  reporting what it did not check, letting a limit through), not a file it cannot read.

It is written as mia-snippets `SPEC.md` §0, with pointers from the snippets README, autodev's `CLAUDE.md`, the
package docstring and `io.py`, and in this repository in `AGENTS.md` and the `match.md` and `debug.md` prompts.
§4.2 and §4.3 add what §0 does not say yet.

## 4. What changes

### 4.1 Two crop fixes (mia-snippets, `run.py`)

**Crop reads a whole plane however large it is.** `patch_of` reads the entire raw plane of any plane-access raw.
The pyramid writer and the stage filter do so only up to `WHOLE_PLANE_MAX` (`pyramid.reads_whole_planes`); this
is the one unguarded whole-plane read in the harness. A plane-access raw whose reader cannot serve a whole plane
passes smoke and stage and makes no crops. `patch_of` asks `reads_whole_planes` instead.

The cost is accepted (decision 3): a plane over 2^28 pixels that fits in memory today is read once and kept for
every draw on it. After the fix it is read by box once per candidate that passes the overlap test, up to
10 × n, and most plane snippets decode the whole page on each read. Stage makes the same trade, and reading only
the region asked for is the snippet's part. Only crop jobs of datasets with a raw plane over the limit change,
and of those only the ones read by plane. On dev, 2026-12-05, 26 of the 198 datasets whose row has shapes have
such a plane, most of them whole-slide images; the row does not say how a raw is read.

**`placement: annotation` can be false.** In `aimed()`, a search that raises keeps the candidate and marks it
`annotation`. A label that refuses a whole-plane read but returns an empty box gives a crop marked as aimed at an
annotation, with none in it and no error. The fix is in `aimed()` alone:

- a candidate whose search raised passes as drawn and is marked `random`: it was not chosen for an annotation.
  Placement says how a crop was chosen, so it is never derived from what the label patch holds;
- the raw is not searched again, so the whole-plane read is not asked for each aimed candidate, and every later
  crop of that raw is placed as drawn;
- `report.json` gets one warning naming the label and the error, so the next round's debugger sees why no crop
  was aimed.

Acceptance:

- a raw reader that serves a box but refuses a whole plane past the limit: crop makes its crops;
- a failed annotation search: the crop is `random`, whether its label patch is empty or holds a label, and the
  report has the warning once;
- a search that succeeds: `annotation`;
- a random draw whose patch happens to hold a label: `random`;
- the crop and stage tests there are pass.

### 4.2 What transport promises (mia-snippets, `SPEC.md` §0)

**A closed list** (decision 2). The harness's transport is the behaviours its mock-server tests pin
(`tests/test_io.py`), the same for every host. A host those behaviours cannot serve is the debugger's finding,
decided by a person: the dataset rests, or its files are dropped by hand. The list grows only by the three-part
test of §3. No sentence promises "whatever HTTP allows": that would oblige `io.py` to grow for every rare but
legal answer.

**The branches `io.py` has for single hosts stay, named as such** in §0 or `io.py`'s docstring, with "no further
ones". Each goes only when a defect forces a change to it, and is then removed, not extended:

- a refused HEAD (400, 403, 404, 405) is followed by a one-byte ranged GET (figshare, Dataverse, Kaggle, the GDC);
- a `Content-Range` without the `bytes` unit is read (the GDC);
- the pause before a request when few are left in a rate limit window (`x-ratelimit-remaining`; Zenodo).

**Generic policies stay, named as policies**, so that a change to one is not read as leave to delete it:

- a 4xx that names no wait is asked once more (the host-throughput spec);
- a wait a server names (Retry-After, and `X-RateLimit-Reset` on a 429, in seconds or as an epoch time) is
  honoured within the limits on one wait and on all of a request's waits;
- a small zip member is fetched in one request with a guessed header length: one request fewer per member on
  every host that counts requests.

**The wording is tried on three harness items that are open**, and the answer is written beside each. A wording
that does not decide them is not finished. *Call:*

- `describe` does not fall back to a whole fetch where a server ignores Range and its HEAD gives a length; the
  fallback exists and the error escapes it. The harness breaks its own promise: a defect, small.
- `describe` of a file url that ends in `/` reports an empty directory. One host's url form: a finding, and the
  binding names another url if the host has one.
- every ranged read goes back through the address that redirects, and one gateway refuses about one request in
  three. Not a defect, and not one host's quirk either: keeping a redirect target for the life of its link would
  serve every redirected dataset, nothing outside the harness can do it, and it is small and testable with the
  mock server. Not built (decision 8): a comment where `io.py` follows redirects says what it costs and what
  would cure it.

### 4.3 `describe`'s format parsers are deprecated (mia-snippets)

`describe`'s format parsers are the one place the harness reads what a format means. They exist for the match,
before a binding exists. They are deprecated (decision 6): all of them stay as a fallback, since the snippets
merged so far do not say what their files offer and cannot be changed, and they get no new format and no new
key. §0, §2 and §7 of `SPEC.md`, autodev's `CLAUDE.md` and `describe.py` say so. Bounded generic inspection,
`--text`, listing and the `describe --binding` measurements are not deprecated; the match and advice prompts use
them.

A new snippet does not rely on the parsers, and what replaces them needs no harness interface: a snippet given
a missing or wrong param fails with an error that names the choices (the channels, the object numbers), no param
of it needs a parser to be chosen, and its README does not send a reader to one. The match prompt tries a draft
binding first and reads the choices from `harness smoke`'s error; `describe` is where it looks when the snippet
does not say. Nothing checks a new snippet for this but its instructions and its review: the READMEs name
`describe` for what is not deprecated too, so a rule that matched the words would refuse those.

### 4.4 Dead code (mia-snippets)

| What | Why it can go | What it takes |
|---|---|---|
| `plan.derive_samples`, `Pyramid.factor_of`, `Pyramid.bbox_nm`, `LevelPlan.planned_planes` | No caller outside the tests in either repository. `planned_planes` is in no plan digest and nothing `stage` writes: nothing restages. | The test work below. |
| `harness add-provenance`, `provenance.upgrade_schema_1`, `add_convention`, `OLD_DEPENDENCY_KEYS` | The command would write nothing: no group has a `mia` with an `artifact` at a schema other than 2, and no `provenance:steps` entry has `modules`, `runtime_dependencies`, `runtime-dependencies` or `status`. Dev's and prod's staged roots, 2026-12-05, each: 13,066 `zarr.json`, 3,618 groups at schema 2, none to write; 54 groups carry a `mia` from before `artifact`, which the command skipped. The two roots are copies of one from before the installations were split, and neither has staged a volume since. | The check below on both staged roots, then deleted with its tests. |
| `harness fetch`, `fetch.py`, `IO.fetch_all`, `IO.note_fetched` | Not dead: `docs/development.md` keeps it as a person's way to fill a record's cache by hand, and `mia_core.assets.cache_missing` reads the rows it writes. | Kept. |

Test work for the first row: the 13 `derive_samples` calls in `test_plan.py` and `test_stage.py` become
`select_samples(...)[0]`; the round trip `test_pyramid.py` checks through `bbox_nm` (a located region's box in
nm against `raw_index_box`) moves onto `tensor_api.bbox_of`, the function tensorizers use, so the property keeps
its test; the `planned_planes` assertions and constructor arguments go; the one `factor_of` assertion reads the
level's `factor`.

The check for a staged root, read-only:

```python
import json, sys
from collections import Counter
from pathlib import Path

OLD = {"modules", "runtime-dependencies", "runtime_dependencies", "status"}
found = Counter()
for path in Path(sys.argv[1]).rglob("zarr.json"):
    attributes = json.loads(path.read_text()).get("attributes") or {}
    mia = attributes.get("mia")
    if not isinstance(mia, dict):
        continue
    if mia.get("schema") != 2:
        found["to upgrade" if "artifact" in mia else "skipped: no artifact"] += 1
    found["old step keys"] += sum(bool(step.keys() & OLD) for step in attributes.get("provenance:steps") or [])
print(dict(found))   # deletable when "to upgrade" and "old step keys" are absent or 0
```

### 4.5 Two transport tests, no rewrite (mia-snippets)

`tests/test_io.py` pins most of the list of §4.2 already: a refused HEAD, a server that ignores Range and
answers 200 without the probe reading the body, Retry-After and 429s, a dropped or truncated body, a wrong
`Content-Range`. Two cases have no test:

- **an empty file whose host answers 416 to a ranged GET.** Expected to fail only when the host also refuses
  HEAD, since the probe is then a ranged GET; with a HEAD that works the size is 0 and reads return nothing.
- **a host that rejects Range with a 4xx but serves a plain GET.** Expected to fail even with a HEAD that works:
  a whole-file fetch of a file over 8 MiB asks for ranged pieces, the 4xx is not the error the fallback to one
  plain GET catches, and a ranged read raises the same error where a snippet's own fallback waits for
  `NeedsFetch`. Tested with HEAD refused and with HEAD working, for a small file and for one over 8 MiB.

The tests are written first and what they show is recorded (decision 4). A failure is not pinned as wanted
behaviour: the user decides whether it is a defect to fix or a gap named in §0's list. The first would be small,
in the size probe. The second touches the ranged GET and the whole-file fetch and has to tell a refused Range
from every other 4xx, which argues for the gap.

What the tests show (2026-12-05; the mock server answers 416 to a range of an empty file, and 400 to a GET that
carries Range):

| Case | HEAD works | HEAD refused |
|---|---|---|
| An empty file, fetched whole and read | served | fails on the 416 |
| Range rejected, whole fetch of a file of one piece | served | fails on the 400 |
| Range rejected, whole fetch of a file of several pieces | fails on the 400 | fails on the 400 |
| Range rejected, a ranged read | raises the 400, not `NeedsFetch` | raises the 400, not `NeedsFetch` |

Decided on these results:

- **The empty file is fixed** (decision 5). Where the size is asked for by range, a 416 whose `Content-Range`
  names a length of 0 is the size; any other 416 stays the host's refusal.
- **A host that rejects Range is a snippet's to read** (decision 7), written for it case by case by autodev on
  the debugger's advice. `io` gets no rule for which 4xx means "no ranges". The tests pin what such a snippet
  builds on: the ranged read raises the host's answer, and `io.fetch` gets a file of one piece (8 MiB) whose size
  a HEAD gave. A longer file there, or one whose HEAD is refused as well, no snippet can get: that host is the
  debugger's finding, and the dataset rests or its files are dropped by hand. §0 says both.

No other change is made to `io.py`. One is made only when a defect demands it, one at a time (probe, retry, zip
separately), compared with current behaviour for completion, request counts and elapsed time before rollout.

`meter.py` is unchanged (decision 1). It is generic, and the ledger's per-host, per-minute rows (recovered and
final failures, bytes by minute, asked waits and backoff) cannot be rebuilt from one row per attempt, which
would also pass the job collector's 8 MiB cap (`mia_core/transfers.py`).

### 4.6 The prompts (mia-workflows)

`mia_data/prompts/advise.md`, the debugger that briefs the next match, gets the rule in the terms `debug.md` has:
a file the snippet cannot read is the snippet's problem; "a defect in the harness" is named only when the
harness broke one of its own promises, with the evidence.

## 5. What stays, and what was rejected

**Stays as it is:** the byte cap, the host check on every hop, the Content-Range and length checks, zip CRCs,
the 1 MiB block cache, four parallel pieces, the transport's retries and rate-limit handling with the host
branches of §4.2, the meter, the memory cap, the geometry check, `plan.py`, check-stage's schema and coverage
checks, the loader's refusals, reproducible sampling and provenance.

**Rejected:**

- **Rewriting the transport** (a ranged probe in place of HEAD, one retry rule, no one-request zip member) **and
  moving the meter's aggregation to the workflows.** A ranged GET is not always a substitute for HEAD, the
  changes together make a regression hard to attribute, and per-attempt rows cannot give what the ledger keeps.
- **One plane cache** for the stage filter, the pyramid writer and crop. With §4.1 the defect is fixed, and
  about 20 lines saved do not pay for the risk. If it comes back it needs a spec first: keys per array and
  channel, a lifetime of one command, a ceiling on the bytes held across keys, one limit constant, annotation
  search kept apart, and decode counts measured on two or three plane readers.
- **Retiring `describe`'s parsers on a schedule.** Each would need a match case that still succeeds without it,
  for isolated code that cannot spoil a stage. They stay as a deprecated fallback (§4.3).
- **Sharing `describe`'s report wrapper** with smoke, crop, stage and fetch: it bounds lists and nesting and
  would cut a stage's samples.
- **Moving check-stage's errors under `verification`:** `read_stage` reads the top-level `errors`, so it is a
  change in two repositories for a small gain.
- **Replacing crop's aimed placement with the `labelled` filter:** only with measured annotation hit rates on
  datasets with sparse labels.

**Later:** OME-Zarr 0.5 reading (`Pyramid`'s dense branch, `tensorize`'s older record fallbacks, the 0.5 cases
in the sampler, registration and buffer-api) goes when the last volumes from before schema 2 have restaged; dev
has 23 such raws.

## 6. Build and rollout

Both repositories have a branch `harness-boundary`; `dev` merges into each without conflicts. In order:

1. mia-snippets: the two crop fixes with their tests (§4.1).
2. mia-snippets: `dev` merged in; §0's additions on transport and `describe` (§4.2, §4.3); the line for
   snippets in `SPEC.md` §2 and autodev's `CLAUDE.md`.
3. mia-snippets: the dead code and its test work (§4.4); the provenance upgrader after the check on prod.
4. mia-snippets: the two transport tests (§4.5), and their result to the user.
5. mia-workflows: `dev` merged in; the rule in `advise.md` (§4.6).

The harness deploys first: the prompts cite `SPEC.md` §0, and an agent reads the `SPEC.md` of the snippets
commit its round pins. The snippets branch reaches the harness checkout through the fork's `main`; the
workflows branch is merged onto `dev` after it, followed by a restart, since the prompts are loaded by the
worker. `test_stage_version.py` in the harness guards that no step changed what `stage` writes.

## 7. Decisions

Approved by the user, 2026-12-05:

1. The freeze: the transport and the meter stay as they are.
2. Transport is a closed list of behaviours.
3. The cost of the crop fix for planes over the limit is accepted.
4. The two transport cases get their tests first; whether a failure is fixed or written down as a gap comes back
   to the user with what the tests show.
5. An empty file behind a refused HEAD is a defect, and is fixed.
6. `describe`'s format parsers stay as a fallback and are deprecated; newer snippets do not rely on them.
7. A host that rejects Range is developed for in the snippet, by autodev or the debugger, case by case.
8. Keeping a redirect target is not built; it is documented in the code.
