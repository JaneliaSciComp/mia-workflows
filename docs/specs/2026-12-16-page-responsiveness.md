# MIA: the page answers at once, on the server it has — Spec

**Status:** v0.5 · 2026-12-16 · approved by the user 2026-12-16; built, measured (§6), merged onto `dev` and live on the
dev installation since 2026-12-17. The report is the user's (2026-12-16): the page of the production installation lags,
and at times freezes for a few seconds. This spec records what was measured that day, the architectures that were
weighed against it (§4, kept so the question can be reopened with numbers), and the seven changes that were chosen (§5).
The user chose the direction on 2026-12-16: keep one process, threads and SQLite, fix the causes, add a log of slow
requests. Choices that are the author's and open to the user are marked *call* and gathered in §8. v0.2 takes in a
review against the code (Codex, 2026-12-16): what the Overview's timed refresh is for and what may and may not be taken
from it (§5.6), the approval checks that are named (§5.5), what the slow-request line holds and cannot see (§5.7), a
test of the whole sequence of requests and two more measurements (§6), and a rollout that is the installation's own
(§7). v0.3: the user left hidden tabs as they are (2026-12-16; §4.5). v0.4: the slow-request line holds the query as it
was sent (the user, 2026-12-16; §5.7). v0.5: what was measured after the build (§6), and §5.6 as built: a refresh that
waited for a load is held like any refresh the stream asks for, and the cases are kept, not a load of them.

## 1. Intent

A click on the page is answered in well under a second, every time, on the server the installation already
runs. Nothing is added that has to be operated: no second service, no database server, no new dependency.

When the page is slow again, the service's own log says which request was slow, so the next diagnosis starts
from a line in a log and not from a profiling session.

## 2. What was measured

On the production installation (release `v2026.12.15-1`), 2026-12-16. The ledger was 200 MB: 1,935 subjects
(1,904 datasets), 1,211 cases of the last week, 2,468 catalog records, 2,383 assets, 1,004 host approvals.
Route times are of one request alone unless said otherwise; "locally" means the same code over a copy of that
ledger.

| # | Cause | Evidence |
|---|---|---|
| 1 | buffer-api's listener queues 5 connections (the default of Python's `ThreadingHTTPServer`), and the proxy opens a connection per request. A burst overflows the queue; the kernel drops the attempt and tries again after 1 s, 2 s, 4 s. | Of 40 concurrent requests for `/meta` (10 ms alone), 15 to 19 needed over 0.9 s to connect, three rounds of three. The host's `TcpExtListenOverflows` stood at 2,959. In a browser, request times clustered at 1.04, 1.24, 1.45, 1.86, 2.70 and 4.6 s. |
| 2 | One Python core answers everything (one interpreter lock, one ledger connection behind one lock), and a list builds every row before it cuts to a page. | The Overview's requests take 0.22 s each alone and 2.0 to 2.3 s each when sent together (locally). `/subjects?status=needs human&limit=50` builds the full view of all 196 subjects of the status (6 queries and a catalog record each). `/catalog/datasets?limit=1` 0.9 s, `/assets/raw?limit=1` 0.5 s, `/decisions?limit=50` 0.44 s: in each, one query per asset for its references (2,383 queries). |
| 3 | `/cases?days=7` looks up the job records of every case on the shared filesystem. | 3,770 directory listings and 17,000 stats per request; 1 to 4 s; 2.5 MB. Without the lookups the same answer takes 37 ms. The Overview asks for it on every visit; the links it yields are shown only in an opened case. |
| 4 | The Hosts list compares every host with every dataset that needs it and every approval row. | 5.7 million row checks in `HostCheck.approved_as`; 2.6 s of CPU. `/health` went from 20 ms to as much as 1.1 s meanwhile. |
| 5 | The Overview loads everything twice when it is opened, and again every 10 s while rounds run. | Two of each request at boot and on each visit, `/cases` included: the stream's first open and any stream event start a second load before the first has filled the cases cache. Then five requests every 10 s per open tab, hidden or not. |

Looked at and ruled out: the browser's main thread (stalls of 100 to 160 ms, though the Overview holds 45,000
DOM nodes), the browser's connection limit (the proxy speaks HTTP/2), the ledger's backup (a connection of its
own), the crop images (12 ms, cached for an hour), the ledger's size (a query takes well under a millisecond).

Over the day before, buffer-api had used 5,223 CPU-seconds in 86,352 s: 6 % of one core. It ran 134 threads,
most of them open page streams. The lag is bursts that collide, not a server out of capacity.

## 3. Goals, non-goals, anti-goals

**Goals.** No request waits for a connection. A list route does work for the rows it returns. The Overview
asks once for what it shows. A slow request leaves a line in the log.

**Non-goals.** A different server, database or process layout (§4). Compression, cache validators for the
page's modules, a shorter `/cases` answer (§4.6, §8). Changing what any route answers beyond §5.4.

**Anti-goals.** A cache that can show a person a stale status or a stale approval: every change here makes a
request do less work, none remembers an answer across writes. A second vocabulary or a second source for a
status. A timing assertion in a test.

## 4. Architectures that were considered

Each with what it would have fixed on 2026-12-16 and what would make it worth another look.

### 4.1 One process, threads, SQLite; fix the causes (chosen)

All five causes are local: a default, three places where work is done for rows nobody asked for, and a page
that asks twice. After §5 a visit to the Overview costs the server a fraction of a second.

**Ceiling.** One Python core. **Look again when** buffer-api's CPU time stays above half a core over a day
(`ps -o etimes,cputimes`), or the slow-request log (§5.7) shows requests that are slow only in company. The
next step is then §4.4.

### 4.2 An async server

It would have fixed nothing that was measured. Async serves many connections that wait on something else; the
slow requests here compute in Python and call SQLite, which blocks an event loop exactly as it blocks a
thread, and the listen queue is one line in either. Cost: the wiring of about 90 routes, a new dependency, and
a blocked-loop failure mode the workers already know. **Look again when** open connections, not CPU, are the
limit: thousands of open streams, where 134 threads are today.

### 4.3 A database server

It would have fixed nothing that was measured. The time is spent in Python around the queries (decoding stored
JSON row by row, one query per row), and each of those queries would become a network round trip, so the same
code gets slower until it is rewritten, which is the work of §5 anyway. Cost: a server to install, operate
and back up on a host with a read-only image; a backup of the ledger is a file copy today. **Look again when**
more than one process or host must write the ledger, or the ledger outgrows what one file on host-local disk
serves well (200 MB today).

### 4.4 A second process for the page's reads, over the same ledger file

The upgrade path. SQLite in WAL mode on host-local disk serves readers in other processes, so the page's read
routes could run beside the process that serves trainers and workers, and a trainer's draws would never wait
behind a page (the busiest minute in the ledger held 8,576 draws). What it needs first: the state the service
keeps in memory and a read route uses must be in the ledger or stay with the first process. That is the
stream's announcements (`Changes`), the actions a workflow has not answered (`_asked`), the empty-draw times
(`_empty`), the per-buffer random state (`_rng`), and the caches (`_record_rows`, `_last_plan`, the ledger's
`_volumes`). **Take it when** §4.1's ceiling is reached, or a trainer's draws are measurably delayed by page
traffic.

### 4.5 Smaller steps that were not taken

- **A read connection per thread.** WAL would allow it. Measured: under the Overview's whole load a cheap
  ledger read waited at most 0.16 s for the lock; the rest of every delay was CPU. Not worth the second code
  path yet; it is the first half of §4.4.
- **A stored status with an index.** Every status list computes the status of all 1,935 subjects: 35 to 50 ms.
  Look again at tens of thousands of subjects.
- **A hidden tab that asks for nothing.** A tab nobody looks at refreshes like any other: the Overview five
  requests every 10 s while rounds run. Holding every background refresh (§5.6) while `document.hidden`, and
  refreshing once when the tab is shown, was specified in v0.2 and left out by the user: after §5.2 to §5.4 a
  refresh is cheap, and no measured freeze needs it. Look again when the slow-request log or buffer-api's CPU
  shows open tabs adding up. It then needs one entry of the page that every background refresh goes through,
  the Buffers list and a buffer's page included, which refresh by a redraw of their own.

### 4.6 At the proxy

Compression (the cases answer is 2.5 MB of JSON), kept-alive connections to buffer-api, and the page's files
served by the proxy itself. All three are configuration outside this repository, and none removes a measured
stall on the local network. **Look again when** a person uses the page over a slow link.

## 5. The changes

### 5.1 The listener queues 128 connections

`make_server`'s server class sets `request_queue_size = 128`. The kernel caps it at its own limit.

### 5.2 A status list builds the views of its page

`_by_status` sorts, searches and cuts by what a stored row and its status hold (`SUBJECT_SORTS` and
`_subject_haystack` read `key`, `kind`, `stage`, `status`, `updated`, `number`), then builds the full view
(`_subject_view`) of the rows it returns. A buffer keeps its full view before the cut: whether its round waits
for files (`drops`) is read from the view, and there are few buffers. `counts`, `kinds`, `failed` and `total`
are as they are. A request with no `limit` still answers every subject of the status, each with its view.

### 5.3 An asset list reads its references in one query

`Ledger.assets` reads every reference of the kind once, under the lock hold that reads the rows, and gives
each asset its own. `Ledger.refs` stays for a caller that asks about one key. This is the per-row query of
`/assets/<kind>`, `/catalog/datasets` and `/decisions`.

### 5.4 A case's job records are looked up when the case is opened

- `GET /cases` answers each case without `jobs`.
- `GET /cases/<id>` is a new read route: the one case, with `jobs` as `_case_jobs` finds them. 404 for an id
  the ledger does not hold.
- A subject's timeline (`GET /timeline/<kind>/<number>`) keeps `jobs` on its cases: they are the subject's own
  few.
- The page builds a case's detail (`caseDetail`) when the case is first opened, and loads its job links then
  through the new route. A closed case is its one row. This holds wherever a case is listed: the Overview's
  three sections, the "why" of a subject the repair agent gave up on, the Operations pages.

No worker reads `jobs` from `GET /cases` (the repair agent's own `jobs` are a sweep item's).

### 5.5 A host is checked against the rows that can approve it

A row approves a host for a dataset only when it is for all datasets or for that dataset. `HostFacts` holds
the approval rows by the dataset they are for. The checks about one dataset (`_waiting`, and the `state` of
each dataset in `_host_levels`) are given the rows for all datasets and the dataset's own; the check about all
datasets (`_host_entry`) is given the rows for all. Whether the base policy allows a host is asked once per
host. `HostCheck.approved_as` and what every route answers are unchanged. If `/hosts` still misses its target
(§6), the catalog's part of `_host_facts` (which hosts each record needs) is kept per catalog ref and
refused-hosts value, as the note in that function says.

### 5.6 The Overview asks once at a time

**What the timed refresh is for, and stays.** Once a minute the health check also refreshes the view on
screen. Two things reach the Overview only that way: a repair report grows overdue by time alone, which moves
subjects from `in repair` to `needs human` with no write (`_repairs`), and a new repair report announces
nothing on the stream (`_put_report`). So a visible Overview is refreshed once a minute, whatever the stream
said, and that refresh loads everything anew, the cases included. A visible Overview is then at most about a
minute behind what no stream event tells of.

**Two kinds of draw.** A draw a person asked for (a route, a button, the reload after an action) always loads
anew and is never held back. Every other refresh is a background refresh: a stream event, the stream's
reopening, the minute's refresh, the Overview's held-back stream refresh, the 30 s refresh of the Buffers list
and of a buffer's page, the retry of a subject's page that did not load, and the look when an asked action's
wait ends.

**One load of the Overview at a time.** A background refresh that arrives while the Overview is loading (its
tables included) starts no second load: it runs once when that load has ended, held like any refresh the
stream asks for (at most one in 10 s). This is what happens to a stream event during boot: the change it tells
of may be missing from the answers under way, so its refresh is owed, later and once.

**The cases.** A background refresh uses the cases the Overview last loaded while they are under 60 s old; the
minute's refresh and a person's draw load them anew. The cases are kept beside the view, not in what one draw
built. Until the next minute's refresh the case lists can be behind the counts and the tables next to them, as
they can today.

**The health check's answer.** When a health check answers, the Overview draws its System section again from
what it holds (the last report, the cases, the new health) and sends nothing. The check that the stream's
first open starts therefore costs the view no request, and System never says that all services run while the
banner names one that is away.

### 5.7 A slow request leaves a line

The handler times `service.handle` and the write of its answer on the monotonic clock, and prints one flushed
line for a request that took over 0.5 s: `slow GET /cases?days=7 200 2.31s 2516831B`. The line holds the path
and the query as they were sent, so it tells one status list from another; the log is the operator's. A
stream is not timed. The threshold is a constant beside the handler, not a setting. The line goes where the
service's output goes (`mia logs`). *call*

What the line cannot see: the time a request waits to be connected, which was the largest measured cause
(§2, cause 1), is over before the handler starts. `docs/deployment.md` therefore names the two checks of the
listener (Appendix) as what to look at when the page freezes and the log shows nothing slow.

## 6. How it is checked

Tests count work, never time (ruling of 2026-12-13): each change gets the test that fails without it.

- §5.1: the server's `request_queue_size`.
- §5.2: a status list of more subjects than its page builds as many views as it returns rows (buffers aside),
  and its rows, order, `total`, `counts` and `kinds` equal those of the unpaged list cut by hand.
- §5.3: `Ledger.assets` answers what it answered, in a fixed number of queries whatever the number of assets.
- §5.4: `GET /cases` has no `jobs` and lists no directory; `GET /cases/<id>` has them; the page test's list of
  read routes holds the new one; a closed case has no detail in the DOM.
- §5.5: the Hosts tests pass unchanged, and no check about a dataset is given another dataset's rows.
- §5.6, under node, with the requests the page sends recorded in order: opening the Overview sends each of
  its requests once; a stream event while that load is under way sends nothing until the load has ended, then
  one refresh whose cases come from the load before; a health answer sends nothing and draws System; the
  minute's refresh sends `/cases` again; a person's draw sends `/cases` again though a load is a second old.
- §5.7: a request over the threshold prints its line, one under it prints none (the clock is passed in).

Measured by hand over a copy of the production ledger (Appendix), each route alone, on 2026-12-16 before the
build and after it:

| What | Before | Target | After |
|---|---|---|---|
| 40 concurrent connections to `/meta`: connects over 0.9 s | 15 to 19 (production), 19 to 21 (locally) | 0 | 0 |
| `/subjects?status=needs human&limit=50` | 0.22 s | under 0.1 s | 0.08 s |
| `/cases?days=7` | 1 to 4 s | under 0.1 s | 0.03 s |
| `/hosts` | 2.2 to 2.6 s | under 0.5 s | 0.9 to 1.0 s: missed |
| `/catalog/datasets?limit=1`, `/assets/raw?limit=1`, `/decisions?limit=50` | 0.50, 0.28, 0.37 s | each at most 0.3 s | 0.19, 0.13, 0.23 s |
| Requests when the Overview opens, no stream event meanwhile | each of the view's 7 twice | each once: boot 2 (`/meta`, `/catalogs`), health 2 (`/health`, `/repair`), the view 7 | each once |
| The Overview's requests sent together, slowest | 2.3 s | under 0.5 s | 0.34 s |
| From a click on a tab to its last answer (headless browser, each view) | 3 to 5 s on the Overview and Datasets (production) | under 1 s | Overview 0.4 to 0.5 s, Datasets 0.9 s, Hosts 1.0 s, the others under 0.4 s |
| The Overview's DOM nodes | 45,000 | none set | 12,000 |
| A trainer's draw of 8 crops alone, and while the Overview's requests are sent in a loop | 5 ms, 12 ms | no target: for §4.4 | 6 ms, 10 ms |

Every answer measured has the size it had before, the cases' `jobs` aside. A trainer's draws are not measurably
delayed by page traffic, before or after: §4.4's trigger is not met.

**`/hosts` misses its target.** The approval checks went from 5.7 million to 74,000 and the catalog's part is
kept (§5.5). What is left is not the measured cause: each request reads the window's transfer rows (55,000 for
the default week), parses three JSON fields of each and adds them up by minute and host, which is most of
the 0.9 s. Summing them in SQL, or keeping a host's summary per minute as it is written, would remove it; neither
is in this spec.

## 7. Rollout

No change to the ledger's schema, to `mia.yaml`, to a workflow or to an activity's result, and nothing to
migrate. The change is under `mia_buffers/`, so it is built on a branch, merged onto `dev` and followed by
`mia restart` with the checks every restart gets: a restart of the service restarts its worker with
buffer-api, and a worker left on the code of before would be reported by the repair agent. Production gets it
with the next release, by the release procedure. A page open across the restart reconnects its stream; until
it is reloaded it runs the modules of before against the new server and shows a case without its job links,
and nothing else differs. Going back is the release before: it reads the same ledger.

## 8. Calls open to the user

1. **The slow-request threshold is 0.5 s and a constant (§5.7).**
2. **`GET /cases` keeps each case's whole data.** The answer stays near 2.2 MB. A short form for the page (what
   a row shows, the rest from `GET /cases/<id>`) is a small step from §5.4 and is left out until somebody
   uses the page over a slow link (§4.6).
3. **The targets of §6** are the author's reading of what each change removes, not requirements of the user.

## Appendix: measuring again

- **Routes.** Copy the newest ledger backup of the installation to scratch space, open it with a
  `BufferService` built from the installation's configuration with no token and no dispatcher, and run
  `service.handle("GET", path, query, b"", {})` under `cProfile` for each route. For requests in company,
  serve the same service with `make_server` on a local port and send the Overview's requests at once.
- **The listener.** Forty concurrent requests for `/meta` straight to buffer-api's port, reading each one's
  connect time; on the host, `nstat -az TcpExtListenOverflows` and the listener's queue in `ss -ltn`.
- **The page.** Headless Chromium driven by `playwright-core`: open the Overview, visit each view, and record
  per view the requests with their times, the main thread's long tasks (`PerformanceObserver`, `longtask`),
  and the time from the click to the view's last answer drawn.
- **A trainer beside the page.** Over the local copy served with `make_server`: register a consumer on a
  buffer the copy serves, time its draws alone, then again while the Overview's requests are sent in a loop.
