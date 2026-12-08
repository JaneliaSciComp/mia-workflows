# MIA: a host family is approved once — Spec

**Status:** v0.3 · 2026-12-08 · v0.2 approved 2026-12-08; v0.3 lets the match agent ask too. The direction is the user's (2026-12-08): approvals
may be wildcards; the agent determines when one is necessary and asks for that pattern specifically; the agent
that is refused asks in its own round, with no rerun; a pattern's domain has at least two labels and no further
width rule. Rests on the
[host approval](2026-11-12-host-approval.md) and [advice step](2026-12-04-advice-step.md) specs.

## 1. Intent

Some hosts send each download to a server whose name is made for that link. Dropbox answers a file's URL with
a redirect to `uc<random>.dl.dropboxusercontent.com`, another name every time. A dataset's jobs are granted
exact names only, so each round is refused a name nobody has seen, a person approves it, and the next round is
refused the next one. The dataset can never be read.

A person approves the family once, as `*.dl.dropboxusercontent.com`. The debugging agent is the one that
notices the family and asks for it; a person's click still approves it.

## 2. What happened

`figshare-24937092-linajea-drosophila-embryo-tracks`, files on `www.dropbox.com`. Three rounds were refused
three hosts that differ only in their first label. One was approved on 2026-12-08; the round after it was
refused another.

## 3. Goals, non-goals, anti-goals

- **Goal.** The match agent and the debugger can ask for `*.<domain>` for a dataset; a person approves it at
  the next Start like any host; from then on that dataset's jobs reach every host under the domain.
- **Non-goal.** No button that turns a host into a pattern, and no automatic rerun after a refusal: a refused
  host still stops the round. A refusal no agent saw (a reader's test job, a stage job) asks for the exact
  name, and the next round's debugger asks for the pattern: that case costs one extra Start.
- **Non-goal.** No change to csub. Patterns for every dataset stay a hand edit of the base policy.
- **Anti-goals.** A pattern that an agent asked for and nobody clicked reaches no job. A pattern never reaches
  a dataset that did not ask for it. Nothing accepts a pattern over a single label (`*.com`), a GitHub host, or one that covers the
  deployment's own host.

## 4. Approaches

1. **The agent that is refused asks (chosen).** The match agent meets the host first, in nearly every round,
   and already lists refused hosts: it runs its command once more and asks for the family in the same round.
   The debugger, which reads every refusal at the start of the next round, asks for what no agent saw. No
   workflow change.
2. **The round reruns itself after a refusal, and the debugger asks before a person is.** One ask instead of
   two, for a debugger job on every refused host, nearly all of which are plain redirects. Left out; it can be
   added on top of this.
3. **A button on the page beside a refused host.** Leaves the judgement to whoever clicks. Dropped for 1.
4. **The operator writes the pattern into the base policy.** Possible today for the policy, but no job is
   handed the pattern, and the harness refuses the new name anyway. The second half of that is built here.

## 5. Design

**A pattern** is `*.` followed by an exact host name as an approval takes one (`HOST_RE` in `mia_core.hosts`:
two labels or more). It covers every name that ends in `.<that name>`. How wide a pattern may be is decided
by the evidence rule below and by the person who approves it, not by a count of labels.

**Asking.** An agent's `blocked` outcome lists the pattern in `hosts`, where it lists refused hosts today, and
says which names it saw. The match agent (`prompts/match.md`), refused a host a redirect led to, runs the
command once more and asks when the second name differs in its first label only. The debugger
(`prompts/advise.md`) asks when the hosts this dataset was refused differ that way from round to round, or
from probe to probe. A name that stays the
same is asked for as it is.

**Noting.** `PUT /datasets/<record>/hosts` keeps a pattern only when the dataset's noted hosts, those of the
same call included, hold a name that is one label in front of the pattern's domain: an agent cannot ask for a
family none of its dataset's jobs ran into. It drops one over a single label, a GitHub host's, or one that covers
an own host. A kept pattern is one of the dataset's noted hosts.

**Approving.** `/hosts/missing` lists the pattern for that dataset's Start, and leaves out the noted names it
covers. The pattern travels in `approve_hosts` and goes into `approved-hosts.jsonl` as its own line. The
generated policy gets `*.<domain>` and `<domain>`: csub takes only exact names on a job, and its sandbox proxy
lets a job that names a domain reach every host under it.

**Granting.** Unchanged in rule: a dataset's noted hosts that the policy allows go to its jobs, the reader's
job and a buffer's stage job of it. A granted pattern is handed on in two forms, by one function every
submitter uses: `<domain>` in the job's csub hosts, `*.<domain>` in `MIA_HARNESS_ALLOWED_HOSTS`.

**The harness** (mia-snippets, deploys first) allows a host that is in its list or ends in the domain of a
`*.` entry, in the one place it checks a URL's and a redirect's host. A harness without this refuses as before.

**Reading on.** Every check that asks "does the policy allow this host" already matches patterns
(`missing_hosts`), so a request, the repair agent and `_next_job_reaches` need nothing.

## 6. Left to the builder

Build order: harness; pattern type and policy generation; noting and `/hosts/missing`; the two forms at
submission; the prompt; `AGENTS.md` (Only a person's click approves a host) and `docs/development.md`.

Tests, named after the incident: a pattern with no sibling name noted is dropped; `*.com` is dropped; an approved pattern renders both policy entries and reads back; a job of the dataset carries both
forms and a job of another dataset neither; the harness follows a redirect to a name under an allowed pattern
and refuses one beside it.

Live check on dev: Start the dataset of §2, see the match agent ask for the pattern, approve it, Start again, see
the files read.
