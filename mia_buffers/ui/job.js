// A job's record (`#job/<address>`): what ran and how it ended, an agent's prompt and conversation, the script,
// the directories it was given, what the cluster was asked and what it answered, and the ends of stdout and
// stderr. A record holds what a sandboxed job printed: every value of it is inserted as a text node, never
// parsed as HTML or as markdown.
import { $, ago, card, el, fmtBytes, KIND_WORDS, kv, link, num, SUBJECT_HASH } from "./dom.js";
import { api, banner, S } from "./api.js";

const STILL_RUNNING = "This job is still running, or its end was not recorded.";
const NO_RECORD = "No record for this job."; // a job that ran before records were kept has none
const NO_OUTPUT = "No output: the job printed nothing to stdout or stderr.";
const DIRECTORIES_SUB =
  "The directories the job was given, each with what it could do there (rw: read and write, ro: read), and " +
  "csub's own directory of the job, which holds its script, stdout and stderr.";
const PREVIEW_CHARS = 120; // how much of a tool call's input its one line shows
const TRANSFERS_SUB =
  "What the job fetched from each host, as its harness counted it per clock minute (UTC). A minute with no " +
  "request has no row, and a rate is over the minutes that have one.";
// what LSF says a job used, in the order shown
const USAGE_LABELS = [
  ["max_mem", "peak memory"],
  ["avg_mem", "average memory"],
  ["memlimit", "memory limit"],
  ["cpu_used", "CPU used"],
  ["run_time", "run time"],
  ["slots", "slots"],
];

// the counts a record keeps of an agent's tokens for one model, in the order shown
const TOKEN_LABELS = [
  ["input", "in"],
  ["output", "out"],
  ["cache_write", "written to the cache"],
  ["cache_read", "read from the cache"],
];

// a value of a record as text: a string as it is, anything else as JSON
const text = value => (typeof value === "string" ? value : JSON.stringify(value));
const shown = value => value != null && value !== "";
// a part of a record that should be an object, or {} when it is absent or anything else
const part = value => (value && typeof value === "object" && !Array.isArray(value) ? value : {});
const lastOf = address => address.split("/").pop();
function stamp(time) {
  // a time as the record has it, and how long ago that was
  if (!shown(time)) return null;
  const since = ago(time);
  return since ? `${text(time)} (${since})` : text(time);
}
// the fields of `object` that hold something, as rows of a key/value list
const rows = object =>
  Object.entries(object)
    .filter(([, value]) => shown(value))
    .map(([key, value]) => [key, text(value)]);
const block = value => el("pre", {}, text(value));

function tokenRows(agent) {
  // what each model of an agent's run read and wrote, as its record counts it; none for a record with no counts
  return Object.entries(part(agent.tokens)).map(([model, counts]) => [
    `tokens, ${model}`,
    TOKEN_LABELS.filter(([name]) => typeof part(counts)[name] === "number")
      .map(([name, label]) => `${num(part(counts)[name])} ${label}`)
      .join(" · "),
  ]);
}

function summaryRows(record) {
  // how the job ended and what it used; for an agent also its model, cost, number of turns and tokens
  const outcome = part(record.outcome),
    usage = part(record.usage),
    agent = part(record.agent);
  const state = shown(outcome.state)
    ? el("span", { class: "pill" + (outcome.state === "DONE" ? "" : " warn") }, text(outcome.state))
    : null;
  const found = [
    ["exit code", outcome.exit_code],
    ["ended by LSF", outcome.exit_reason],
    ["queue", outcome.queue ?? part(record.submit).queue],
    ["host", outcome.exec_host],
    ["job id", record.job_id],
    ["submitted", stamp(record.submitted_at)],
    ["finished", stamp(record.finished_at)],
    ...USAGE_LABELS.map(([name, label]) => [label, usage[name]]),
    ["model", agent.model],
    ["cost", typeof agent.cost_usd === "number" ? "$" + agent.cost_usd.toFixed(2) : null],
    ["turns", agent.num_turns],
    [
      "first request",
      typeof agent.first_request_tokens === "number" ? `${num(agent.first_request_tokens)} tokens` : null,
    ],
    ...tokenRows(agent),
  ];
  return [
    ...(state ? [["state", state]] : []),
    ...found.filter(([, value]) => shown(value)).map(([label, value]) => [label, text(value)]),
  ];
}

function turnNode(turn) {
  // one turn of an agent's conversation: what it said as it wrote it, its thinking folded, a tool call folded
  // to its name and one line of its input; a sub-agent's turn is indented
  const from = part(turn),
    sub = from.sub ? " subagent" : "";
  if (from.role === "assistant") return el("div", { class: "turn said" + sub }, text(from.text));
  if (from.role === "thinking")
    return el(
      "details",
      { class: "turn" + sub },
      el("summary", {}, "Thinking"),
      el("div", { class: "said" }, text(from.text)),
    );
  if (from.role !== "tool") return null;
  const line = JSON.stringify(from.input) ?? "";
  return el(
    "details",
    { class: "turn" + sub },
    el(
      "summary",
      {},
      el("b", {}, text(from.name)),
      " ",
      el("code", {}, line.length > PREVIEW_CHARS ? line.slice(0, PREVIEW_CHARS) + "…" : line),
      from.error === true ? " " : null,
      from.error === true ? el("span", { class: "pill warn" }, "failed") : null,
    ),
    el("pre", {}, JSON.stringify(from.input, null, 2) ?? ""),
  );
}

// ---- transfers: the rows the job runner read from the job's transfer files, one per host and clock minute
const count = value => (Number(value) > 0 && Number.isFinite(Number(value)) ? Number(value) : 0);
const added = (minutes, name) => minutes.reduce((sum, minute) => sum + count(minute[name]), 0);
const perSecond = (bytes, seconds) => (seconds > 0 ? fmtBytes(Math.round(bytes / seconds)) + "/s" : "—");
export const failedAnswer = outcome => !/^[23]\d\d$/.test(outcome); // anything but a 2xx or 3xx status
// a map of outcomes as "206 ×7, dropped ×1"; `only` picks the outcomes counted
const outcomes = (map, only = () => true) =>
  Object.entries(part(map))
    .filter(([outcome, times]) => only(outcome) && count(times))
    .map(([outcome, times]) => `${outcome} ×${num(count(times))}`)
    .join(", ") || "—";
function addedOutcomes(minutes, name) {
  const total = {};
  for (const minute of minutes)
    for (const [outcome, times] of Object.entries(part(minute[name])))
      total[outcome] = (total[outcome] || 0) + count(times);
  return total;
}
function minuteStamp(minute) {
  const at = new Date(count(minute) * 60000);
  return Number.isNaN(at.getTime()) ? text(minute) : at.toISOString().slice(0, 16).replace("T", " ");
}
const waited = minutes =>
  num(Math.round(added(minutes, "asked_wait_seconds") + added(minutes, "backoff_seconds"))) + " s";
// a table of text cells; `numeric` names the columns set as numbers
const grid = (heads, numeric, lines) =>
  el(
    "div",
    { class: "tablewrap" },
    el(
      "table",
      { class: "plain" },
      el("thead", {}, el("tr", {}, ...heads.map(head => el("th", { class: numeric.has(head) ? "num" : null }, head)))),
      el(
        "tbody",
        {},
        ...lines.map(line =>
          el("tr", {}, ...line.map((cell, at) => el("td", { class: numeric.has(heads[at]) ? "num" : null }, cell))),
        ),
      ),
    ),
  );
const HOST_HEADS = ["host", "minutes", "fetched", "per second", "per connection", "most connections", "requests"];
const MINUTE_HEADS = ["minute", "fetched", "", "connections", "requests", "answers", "waited"];
const NUMERIC = new Set([
  "minutes",
  "fetched",
  "per second",
  "per connection",
  "most connections",
  "connections",
  "requests",
  "waited",
]);

function transfersCard(record) {
  // per host what the job moved and how fast, which attempts failed and which requests were given up, then
  // each minute folded: its bytes as a bar against the host's best minute
  const found = Array.isArray(record.transfers) ? record.transfers.map(part).filter(row => shown(row.host)) : [];
  const left = count(record.transfers_dropped);
  const notes = [
    shown(record.transfers_refused)
      ? `The job's transfer files were not read: ${text(record.transfers_refused)}.`
      : null,
    left
      ? `${num(left)} line(s) of the job's transfer files were left out: not a row, or not of a host the job was allowed.`
      : null,
  ].filter(Boolean);
  if (!found.length && !notes.length) return null;
  const hosts = new Map();
  for (const row of found) hosts.set(text(row.host), [...(hosts.get(text(row.host)) || []), row]);
  const byBytes = [...hosts].sort(([, one], [, other]) => added(other, "bytes") - added(one, "bytes"));
  return card(
    "Transfers",
    TRANSFERS_SUB,
    ...notes.map(note => el("div", { class: "notice" }, note)),
    found.length
      ? grid(
          [...HOST_HEADS, "failed attempts", "given up", "waited"],
          NUMERIC,
          byBytes.map(([host, minutes]) => [
            host,
            num(minutes.length),
            fmtBytes(added(minutes, "bytes")),
            perSecond(added(minutes, "bytes"), 60 * minutes.length),
            perSecond(added(minutes, "bytes"), added(minutes, "connection_seconds")),
            num(Math.max(...minutes.map(minute => count(minute.peak)))),
            num(added(minutes, "requests")),
            outcomes(addedOutcomes(minutes, "answers"), failedAnswer),
            outcomes(addedOutcomes(minutes, "final")),
            waited(minutes),
          ]),
        )
      : null,
    ...byBytes.map(([host, minutes]) => {
      const most = Math.max(...minutes.map(minute => count(minute.bytes)), 1);
      return el(
        "details",
        { class: "turn" },
        el("summary", {}, `${host} by minute`),
        grid(
          MINUTE_HEADS,
          NUMERIC,
          minutes.map(minute => [
            minuteStamp(minute.minute),
            fmtBytes(count(minute.bytes)),
            el(
              "div",
              { class: "meter", "aria-hidden": "true" },
              el("i", { style: `width:${(count(minute.bytes) / most) * 100}%` }),
            ),
            num(count(minute.peak)),
            num(count(minute.requests)),
            outcomes(minute.answers),
            waited([minute]),
          ]),
        ),
      );
    }),
  );
}

function browse(path, meta) {
  // a directory as a link into the file browser when it is under a root, or the harness checkout, that `/meta`
  // gives a place and a URL for (the deepest such: the raw cache is under the work root), else its path as text
  const places = part(meta.root_paths),
    urls = part(meta.roots),
    at = text(path);
  const [under] = Object.keys(places)
    .filter(root => shown(urls[root]) && shown(places[root]) && (at + "/").startsWith(places[root] + "/"))
    .sort((one, other) => places[other].length - places[one].length);
  if (!under) return at;
  const below = at.slice(places[under].length).split("/").map(encodeURIComponent).join("/"); // "" or "/…"
  return link(text(urls[under]).replace(/\/$/, "") + below, at, "Opens this directory in the file browser.");
}

function directoriesCard(record, meta) {
  // the mounts csub answered with (what was asked for when the record has no answer), then csub's directory
  const submit = part(record.submit);
  const mounts = [submit.mounts, part(record.request).mounts].find(Array.isArray) || [];
  const found = [...mounts.map(part).map(mount => [text(mount.mode ?? ""), mount.path]), ["csub", submit.job_dir]];
  const lines = found.filter(([, path]) => shown(path)).map(([what, path]) => [what, browse(path, meta)]);
  return lines.length ? card("Directories", DIRECTORIES_SUB, kv(lines)) : null;
}

export function subjectOf(record, address, meta = {}) {
  // whose round a job ran in, from its address (`issue-<number>/<round>/…`, by the pattern `/meta` serves):
  // mia-data's rounds are a dataset's, of the others an `i…` round is a buffer spec's and a `p…` round a
  // preparation request's. null: no round's job
  const named = new RegExp(meta.address_pattern || "^issue-(\\d+)/").exec(address);
  const round = named ? address.slice(named[0].length)[0] : "";
  if (!named || !"ip".includes(round)) return null;
  const kind = part(record).service === "mia-data" ? "dataset" : round === "p" ? "prep" : "buffer";
  return { kind, number: Number(named[1]) };
}

export function jobView(record, address, subject, meta = {}) {
  // the nodes of a record's page, top to bottom; `subject` ({kind, key}) is whose round the job ran in, linked;
  // `meta` is what `/meta` answered: its roots turn the job's directories into links
  const whole = part(record),
    logs = part(whole.logs),
    agent = whole.agent ? part(whole.agent) : null;
  // the mounts and csub's directory are the Directories card's
  const { name, command, mounts: _asked, ...asked } = part(whole.request);
  const { mounts: _given, job_dir: _logs, ...answered } = part(whole.submit);
  const askedRows = rows(asked),
    answerRows = rows(answered);
  const outputs = ["stdout", "stderr"].filter(stream => shown(logs[stream]));
  return [
    el("h2", {}, shown(name) ? text(name) : lastOf(address)),
    el("div", { class: "small mono" }, address),
    subject &&
      el(
        "div",
        {},
        KIND_WORDS[subject.kind],
        " ",
        el("a", { href: SUBJECT_HASH[subject.kind](subject.key) }, subject.key),
      ),
    whole.outcome ? null : el("div", { class: "notice" }, STILL_RUNNING),
    kv(summaryRows(whole)),
    transfersCard(whole),
    agent &&
      card(
        "Conversation",
        "What the agent was asked and what it said, thought and called, in order. What a tool answered is not kept.",
        el("details", { class: "turn" }, el("summary", {}, "Prompt"), block(agent.prompt ?? "")),
        ...(Array.isArray(agent.turns) ? agent.turns : []).map(turnNode),
      ),
    shown(command) && card("Script", null, block(command)),
    directoriesCard(whole, meta),
    (askedRows.length || answerRows.length) &&
      card(
        "Cluster",
        null,
        askedRows.length ? el("div", { class: "sub" }, "What the job asked for.") : null,
        askedRows.length ? kv(askedRows) : null,
        answerRows.length ? el("div", { class: "sub" }, "What csub answered when it was submitted.") : null,
        answerRows.length ? kv(answerRows) : null,
      ),
    outputs.length
      ? card(
          "Output",
          "The end of what the job printed.",
          ...outputs.flatMap(stream => [el("div", { class: "sub" }, stream), block(logs[stream])]),
        )
      : "logs" in whole && card("Output", null, el("div", { class: "empty" }, NO_OUTPUT)),
  ].filter(Boolean);
}

export async function viewJob(address) {
  const root = $("jobBody"),
    hash = location.hash;
  root.replaceChildren(el("div", { class: "empty" }, "loading…"));
  const path = address.split("/").map(encodeURIComponent).join("/"); // an address is a path: its slashes stay
  let record = null,
    failure = null;
  try {
    record = await api(`/jobs/${path}`);
  } catch (e) {
    failure = e;
  }
  let subject = null;
  const whose = failure ? null : subjectOf(record, address, S.meta);
  if (whose) {
    try {
      const found = (await api(`/lookup?q=${whose.number}`))?.subjects || [];
      subject = found.find(s => s.kind === whose.kind && s.number === whose.number) || null;
    } catch {
      /* the record is shown without its link */
    }
  }
  if (location.hash !== hash) return; // the reader moved on while this loaded
  if (!failure) return root.replaceChildren(...jobView(record, address, subject, S.meta));
  if (failure.status !== 404) banner(`GET /jobs/${address} → ${failure.status || "network error"}: ${failure.message}`);
  root.replaceChildren(
    el("h2", {}, lastOf(address)),
    el("div", { class: "empty" }, failure.status === 404 ? NO_RECORD : "The record did not load."),
  );
}
