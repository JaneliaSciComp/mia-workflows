// DOM helpers and the page's presentation primitives: nodes built from text (never parsed HTML), numbers and
// times, links and addresses, pills with their help, the tooltip, cards, and a lifecycle's line.

export const $ = id => document.getElementById(id);
export const fmt = n =>
  n >= 1e6
    ? (n / 1e6).toFixed(n >= 1e7 ? 0 : 1) + "M"
    : n >= 1e3
      ? (n / 1e3).toFixed(n >= 1e4 ? 0 : 1) + "K"
      : String(n);
export const num = n => (n == null || n === "" ? "" : Number(n).toLocaleString());
export const plural = (n, one) => `${num(n)} ${Number(n) === 1 ? one : one + "s"}`; // "1 dataset", "2 datasets"
export const fmtBytes = b => {
  b = Number(b) || 0;
  for (const [s, u] of [
    [1e15, "PB"],
    [1e12, "TB"],
    [1e9, "GB"],
    [1e6, "MB"],
    [1e3, "KB"],
  ])
    if (b >= s) return (b / s).toFixed(1) + " " + u;
  return b + " B";
};
export const short = (s, n) => (s ? String(s).slice(0, n || 8) : "");
export const pct = x => (x * 100).toFixed(x && x < 0.001 ? 3 : 1) + "%";
// How reliable a host is, from the figure buffer-api gives with a host ({attempts, unanswered, percent}: the share
// of its attempts in seven days that it answered, rounded down; no percent under 20 attempts). The one place the
// page words it: the figure, and the numbers behind it as a sentence.
export const reliableWords = figure => (figure?.percent == null ? "—" : `${figure.percent}%`);
export const reliableHelp = figure =>
  !figure
    ? ""
    : figure.percent == null
      ? `${plural(figure.attempts, "attempt")} in seven days: too few for a figure`
      : `${num(figure.unanswered)} of ${plural(figure.attempts, "attempt")} in seven days got no answer`;
export const RELIABLE_HELP =
  "The share of its attempts in the last seven days that the host answered, rounded down. An attempt with no complete answer and a 5xx count against it; a 429 and every other status do not. No figure under 20 attempts.";
export const el = (tag, attrs, ...kids) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === "class") n.className = v;
    else if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
    else n.setAttribute(k, v === true ? "" : v);
  }
  for (const k of kids) if (k != null && k !== false) n.append(k);
  return n;
};
export const svgEl = (tag, attrs) => {
  const n = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs || {})) n.setAttribute(k, v);
  return n;
};
// a link to GitHub is never spelled out: it starts with the GitHub mark
const GH_MARK =
  "M8 0c4.42 0 8 3.58 8 8a8.013 8.013 0 0 1-5.45 7.59c-.4.08-.55-.17-.55-.38 0-.27.01-1.13.01-2.2 0-.75-.25-1.23-.54-1.48 1.78-.2 3.65-.88 3.65-3.95 0-.88-.31-1.59-.82-2.15.08-.2.36-1.02-.08-2.12 0 0-.67-.22-2.2.82-.64-.18-1.32-.27-2-.27-.68 0-1.36.09-2 .27-1.53-1.03-2.2-.82-2.2-.82-.44 1.1-.16 1.92-.08 2.12-.51.56-.82 1.28-.82 2.15 0 3.06 1.86 3.75 3.64 3.95-.23.2-.44.55-.51 1.07-.46.21-1.61.55-2.33-.66-.15-.24-.6-.83-1.23-.82-.67.01-.27.38.01.53.34.19.73.9.82 1.13.16.45.68 1.31 2.69.94 0 .67.01 1.3.01 1.49 0 .21-.15.45-.55.38A7.995 7.995 0 0 1 0 8c0-4.42 3.58-8 8-8Z";
const ghMark = () => {
  const svg = svgEl("svg", {
    class: "ghm",
    viewBox: "0 0 16 16",
    width: 14,
    height: 14,
    fill: "currentColor",
    "aria-hidden": "true",
  });
  svg.append(svgEl("path", { d: GH_MARK }));
  return svg;
};
// a link into this page (a job's record in a timeline: `<this origin>/#job/…`) opens here, any other in a new tab
const intoThisPage = href => typeof location !== "undefined" && String(href).startsWith(`${location.origin}/#`);
// `<file url>::<member or glob>` is the harness's address of a file inside a zip or a directory, which no host
// serves: its link opens the part before the `::` (the first one after the host, so an IPv6 host stays whole)
const served = href => String(href).replace(/^(https?:\/\/[^/]+\/.*?)::.*$/is, "$1");
// catalog records are untrusted: only an http(s) href becomes a link, anything else (javascript:, data:) stays text
export const link = (href, text, title) =>
  /^https?:\/\//i.test(String(href || ""))
    ? el(
        "a",
        intoThisPage(href) ? { href, title } : { href: served(href), target: "_blank", rel: "noopener", title },
        ...(/^https:\/\/github\.com\//i.test(href) ? [ghMark(), " "] : []),
        ...[].concat(text),
      )
    : text;
// what each pill means, by its text; the tooltip shows it (a decision pill adds the planner's exact reason)
export const PILL_HELP = {
  // the planner's decision for a dataset against the current spec
  "pool": "Fits the definition and is prepared: the dataset is in the plan's pool and would supply crops.",
  "path not selected": "The record's path in the catalog is not under the definition's select.paths globs.",
  "excluded by path": "The record's path matches one of the definition's exclude.paths globs.",
  "excluded by id": "The record's id is listed in the definition's exclude.ids.",
  "dims not selected": "The dataset's dimensionality (2D, 2D+t, 3D, 3D+t) is not in the definition's where.dims.",
  "modality": "None of the dataset's modalities is in the definition's where.modality.",
  "organism": "The dataset's organism is not in the definition's where.organism.",
  "licence unknown": "The record names no SPDX licence and the definition does not allow unknown licences.",
  "licence not allowed": "The record's licence is not in the definition's licence allowlist.",
  "annotations required": "The definition requires annotations and the record has none.",
  "annotation types":
    "The record's annotation types (masks, boxes, points, …) are not among those the definition asks for.",
  "annotation source":
    "The record's annotation source (manual, proofread, automatic, …) is not among those the definition asks for.",
  "array below minimum": "The record's largest array has fewer voxels than the definition's where.min_size_voxels.",
  "no mia-data folder":
    "The record names no modality the preparation pipeline knows, and a prepared dataset's folder is named after its modality family, so the pipeline cannot place it.",
  "duplicate DOI": "Another record with the same DOI is already in the pool; dedup keeps the first.",
  "record unreadable": "The record's YAML could not be parsed; the planner skipped it.",
  "no patch for dims":
    "The definition has no patch size for this dataset's dimensionality (sampling.patch has no entry for it).",
  "no array shape":
    "The catalog record does not give the shape of its largest array (y and x extents, and z for 3D), so the planner cannot tell whether a crop fits in it. Once the dataset is prepared, the plan takes the shapes of the arrays its reader measured.",
  "footprint too large":
    "The coarsest crop (patch size times the largest pyramid level) is bigger than the dataset's largest array.",
  "too few z slices": "The 3D patch's z extent is deeper than the dataset's largest array.",
  "no label":
    "The definition's labelled filter keeps only crops that hold annotation, and this dataset's binding pairs no label array with an array large enough for a crop.",
  "no voxel size":
    "The catalog record gives no voxel size. A buffer takes this dataset only when its definition allows assuming one (sampling.assume_voxel_size).",
  "no data URL": "The catalog record names no URL a job could fetch its files from, so no round can run.",
  "no readable record": "The catalog record could not be read.",
  "voxel size unknown":
    "The record gives no voxel size and the definition does not allow assuming one (sampling.assume_voxel_size).",
  "not prepared":
    "Fits the definition, but no reader exists for the dataset's files yet; prepare it, and a later round will pick it up.",
  // the preparation pipeline's view of a dataset
  "prepared": "An approved binding and verified crops exist: the dataset can be staged and served.",
  "in-progress": "A preparation round is open for it. The stage says where it is.",
  "unprepared": "Nobody has asked for this dataset to be prepared.",
  // who moves a subject next
  "needs human":
    "Nothing automatic will move it: a person has to look. The stage says why: a verdict or an approval is wanted, a step failed, or a decision is needed.",
  "in repair": "It stopped and the repair agent is working on it. Nothing here waits for a person.",
  "needs catalog":
    "A fix for its catalog record was proposed to the catalog, and it waits for that to be taken. Nothing here waits for a person.",
  "cannot start":
    "The dataset's catalog record lacks what a preparation round needs; the lines below say what. No round can be started for it. It can be started once a catalog sync brings a record that has it.",
  "revoked":
    "Withdrawn by a person after its crops were saved (Revoke): nothing is selected or reused from it; Restart on its page repairs it.",
  "shelved":
    "Set aside by a person, with a reason (Shelve): no preparation request starts it and no buffer plan takes it. Unshelve on its page takes it back.",
  // a cache directory or a staged pyramid
  "cached":
    "On disk, at rest. For a raw cache: the files a reader took whole; the keeper may evict it once nothing holds it.",
  "staging": "A stage job is reading what the planned crops need from the source and writing an OME-Zarr pyramid.",
  "waiting-drop":
    "The files cannot be fetched by a job; a person has to place them in the dataset's incoming/ directory.",
  "partial": "A stage job failed before its pyramid was complete; the keeper removes what it left.",
  "missing": "Expected on disk but not found by the last scan.",
  "evicted": "Removed by the keeper to stay under quota; a buffer that needs it stages again.",
  "staged": "At least one pyramid of this dataset exists in the staged cache.",
  "quarantined":
    "Kept on disk for autonomy.quarantine_days after a revocation; the keeper does not evict it while an investigation may need it.",
  // a buffer's stage
  "new": "Nothing has run yet.",
  "planning": "Resolving the definition against the catalog.",
  "plan-review": "The plan is in the timeline; the round waits here for Run, and no job has run yet.",
  "sourcing": "Staging the pool's datasets, several at a time.",
  "serving": "Consumers can draw crops from it. It serves until it is retired, also while nobody draws.",
  "retired": "Its references are released; consumers get 410, and the keeper may reclaim the space.",
  // a dataset of a buffer's pool during sourcing (the board)
  "pending": "Not started yet; waits for a sourcing slot.",
  "waiting-dataset": "No approved binding yet; the preparation pipeline is working on the dataset.",
  "waiting-lock": "Another job holds the dataset's raw-cache lock; this one waits for it.",
  "waiting-slot":
    "A host its stage job reads takes no more jobs right now, its budget runs as many jobs as it may, or the share is short of room (the Cache tab shows it). It holds nothing while it waits.",
  "waiting-host":
    "A host its stage job reads rests: its jobs have given up on it, and it takes one job at a time until one ends well. The dataset holds nothing, and the version can be approved and serve without it.",
  "waiting-retry":
    "Its stage job gave up on a request its host never served. It is staged again at the time its row names, from the blocks the attempt kept, and joins the version when it lands.",
  "blocked":
    "The raw cache is over its quota; the dataset is staged once the keeper frees space or the quota is raised.",
  "servable": "Its volumes are registered and the service can draw crops from them.",
  "failed": "The stage job failed; the reason is in the row and in the buffer's timeline.",
  "dropped": "Left out of the round: still waiting when the day limit passed.",
  // the preparation pipeline's stages (mia-data)
  "matching": "Looking for an existing reader snippet that fits the dataset's files.",
  "developing": "An agent is writing a reader snippet for the dataset.",
  "testing": "Making the sample crops a reviewer will look at.",
  "review": "Sample crops are ready; the dataset's page waits for a reviewer to approve or reject them.",
  "merging": "The crops were approved; the reader's pull request is being merged.",
  "debugging":
    "The round stopped. A new round starts shortly, and its debugging agent reads what happened first; nothing is needed from you.",
  "done": "The dataset is prepared: its crops and binding are saved.",
  // odds and ends
  "stale": "This consumer has not been seen for longer than expected.",
};
export function tipOn(node, lines) {
  // the page's tooltip on hover (no tab stop: tables hold hundreds of pills). A line is {k, b, t, img, full}:
  // a colour key, a bold word, text, a 256 px picture, a picture at its own size (as far as the window has room)
  node.tipLines = lines;
  return node;
}
// a pill explains itself on hover: PILL_HELP by its text, plus any extra lines (a count pill passes its own)
export const pill = (text, kind, extra) => {
  const node = el("span", { class: "pill" + (kind ? " " + kind : "") }, text);
  const help = PILL_HELP[text];
  const lines = [...(help ? [{ b: text, t: help }] : []), ...(extra || [])];
  return lines.length ? tipOn(node, lines) : node;
};
const GOOD = new Set(["prepared", "serving", "servable", "pool", "cached"]);
const BAD = new Set([
  "failed",
  "needs human",
  "stopped",
  "missing",
  "blocked",
  "evicted",
  "stale",
  "revoked",
  "quarantined",
]);
export const statePill = s => (s ? pill(s, GOOD.has(s) ? "pool" : BAD.has(s) ? "warn" : "") : "");
// a subject's stage as a pill. A stage that shares its name with another thing's state says what the stage means.
const STAGE_HELP = {
  "review": "The sample crops are ready and wait for a verdict.",
  "plan-review": "The plan is in the timeline and waits for an approval; no job has run yet.",
  "stopped": "The round stopped.",
  "staged":
    "Enough has finished to approve. The step lists what is on disk and what is still to be staged; the buffer reads needs human once nothing is.",
  "requested": "The request's datasets are handed to the preparation pipeline; it follows them until each has settled.",
  "cancelled": "A person cancelled the round.",
  "failed": "A step of the round failed.",
  "blocked": "The round stopped on something only a person can decide or change.",
};
// what a stage means, in a sentence
export const stageHelp = s => STAGE_HELP[s] || PILL_HELP[s] || "";
export const stagePill = s => {
  if (!s) return "";
  const node = el("span", { class: "pill" + (GOOD.has(s) ? " pool" : BAD.has(s) ? " warn" : "") }, s),
    help = STAGE_HELP[s] || PILL_HELP[s];
  return help ? tipOn(node, [{ b: s, t: help }]) : node;
};
// an asset's `ready` only says its directory is there, at rest: the page says "cached"
export const assetPill = s => statePill(s === "ready" ? "cached" : s);
// ---- times: the ledger stores epoch seconds; keep ISO strings working too
export function toEpoch(t) {
  if (t == null || t === "") return null;
  if (typeof t === "number") return t;
  const ms = Date.parse(t);
  return Number.isNaN(ms) ? null : ms / 1000;
}
export function ago(t) {
  const s = toEpoch(t);
  if (s == null) return "";
  const d = Date.now() / 1000 - s,
    a = Math.abs(d);
  if (a < 10) return "just now";
  const [v, u] = a < 60 ? [a, "s"] : a < 3600 ? [a / 60, "m"] : a < 86400 ? [a / 3600, "h"] : [a / 86400, "d"];
  return d >= 0 ? `${Math.round(v)}${u} ago` : `in ${Math.round(v)}${u}`;
}
export const when = t => {
  const s = toEpoch(t);
  return s == null ? "" : el("span", { title: new Date(s * 1000).toISOString() }, ago(t));
};
// ---- tooltip
const tip = $("tip");
function showTip(evt, lines) {
  tip.replaceChildren();
  for (const l of lines) {
    const d = el("div");
    if (l.k) d.append(Object.assign(el("span", { class: "k" }), { style: `background:${l.k}` }));
    if (l.b) d.append(el("b", {}, l.b), " ");
    if (l.t) d.append(l.t);
    if (l.img) d.append(el("img", { src: l.img, alt: "" }));
    if (l.full) d.append(el("img", { class: "full", src: l.full, alt: "" }));
    tip.append(d);
  }
  tip.hidden = false;
  moveTip(evt);
}
function moveTip(evt) {
  const x = Math.min(evt.clientX + 14, window.innerWidth - tip.offsetWidth - 8);
  tip.style.left = x + "px";
  tip.style.top = Math.max(8, Math.min(evt.clientY + 14, window.innerHeight - tip.offsetHeight - 8)) + "px";
}
export function hideTip() {
  tip.hidden = true;
}
// What the pointer is over says its tooltip: the nearest node with lines of its own (tipOn) or a `title`. So every
// `title` of the page shows here, never in the browser's own box: the pointer's first visit moves its text to
// `data-tip` (and to `aria-description`, which a screen reader still reads). A line of a title is a line here.
function tipLines(node) {
  const title = node.getAttribute?.("title");
  if (title) {
    node.dataset.tip = title;
    node.setAttribute("aria-description", title);
    node.removeAttribute("title");
  }
  return node.tipLines || (node.dataset?.tip ? node.dataset.tip.split("\n").map(t => ({ t })) : null);
}
let tipped = null; // the node whose tooltip the pointer brought up
document.addEventListener("pointerover", evt => {
  let node = evt.target,
    lines = null;
  for (; node; node = node.parentNode) {
    lines = tipLines(node);
    if (lines) break;
  }
  if (node === tipped) return;
  tipped = node;
  if (node) showTip(evt, lines);
  else hideTip();
});
document.addEventListener("pointermove", evt => tipped && moveTip(evt));
document.addEventListener("pointerout", evt => {
  if (evt.relatedTarget) return; // the pointer left the window
  tipped = null;
  hideTip();
});
document.addEventListener("pointerdown", hideTip); // a press may redraw the page under the pointer
// a mark that is reached by keyboard too (a chart's bar): its tooltip also shows while it has the focus
export function hoverable(node, lines) {
  tipOn(node, lines);
  node.setAttribute("tabindex", "0");
  node.addEventListener("focus", () => {
    const b = node.getBoundingClientRect();
    showTip({ clientX: b.left + b.width / 2, clientY: b.top }, lines);
  });
  node.addEventListener("blur", hideTip);
}
// ---- small helpers for the plain tables, tiles and cards
export const tile = (label, value, sub, kind) =>
  el(
    "div",
    { class: "tile" + (kind ? " " + kind : "") },
    el("div", { class: "label" }, label),
    el("div", { class: "value" }, value),
    sub ? el("div", { class: "sub" }, sub) : null,
  );
// A round "?" that opens the part of the docs about what it sits on; `text` says what the reader finds there.
export const helpLink = (href, text, attrs) =>
  el("a", { class: "btn help", href, title: text, "aria-label": text, ...attrs }, "?");
const isHelp = kid => kid?.getAttribute?.("class") === "btn help";
// A card: its title, the line under it and its content. A `helpLink` among the content sits in the upper right corner.
export const card = (title, sub, ...kids) =>
  el(
    "div",
    { class: "card" },
    kids.find(isHelp),
    el("h2", {}, title),
    sub ? el("div", { class: "sub" }, sub) : null,
    ...kids.filter(kid => !isHelp(kid)),
  );
export const kv = pairs =>
  el(
    "dl",
    { class: "kv" },
    ...pairs.filter(p => p).flatMap(([k, v]) => [el("dt", {}, k), el("dd", {}, v == null || v === "" ? "—" : v)]),
  );
export const code = (v, n) => (v ? el("code", { title: String(v) }, n ? short(v, n) : String(v)) : null);
export const bufferLink = id => el("a", { href: "#buffers/" + encodeURIComponent(id) }, id);
// a host's name, linked to its page (`#hosts/<host>`)
export const hostLink = host => el("a", { class: "mono", href: "#hosts/" + encodeURIComponent(host) }, host);
// a prepared dataset's first crop overlay, served by buffer-api from the dataset folder (`previews` lists the crops that have one); hover enlarges, click opens
export const cropPng = (d, id, name) => `/crops/${encodeURIComponent(d.folder)}/${encodeURIComponent(id)}/${name}.png`;
export const thumb = d => {
  if (!d?.folder || !d.previews?.length) return "";
  const src = cropPng(d, d.previews[0], "overlay");
  return tipOn(
    el(
      "a",
      { href: src, target: "_blank", rel: "noopener" },
      el("img", { class: "thumb", src, loading: "lazy", alt: "crop overlay" }),
    ),
    [
      { t: `${plural(d.crops || d.previews.length, "crop")} saved · overlay of ${d.previews[0]} · click to open it` },
      { img: src },
    ],
  );
};
// a browse link under one of the roots `/meta` names (each segment encoded), or nothing when that root has no URL
export const folderLink = (root, folder, text, title) =>
  root && folder
    ? link(
        `${root.replace(/\/$/, "")}/${String(folder).split("/").map(encodeURIComponent).join("/")}`,
        text || "files",
        title,
      )
    : "";
// how every table names a dataset: its id links to its page; its GitHub issue (a log that is no longer written) is a small mark
export const datasetLink = record =>
  record ? el("a", { href: "#datasets/" + encodeURIComponent(record) }, record) : "";
export function ghIcon(repo, n, numbered) {
  // in a table the mark alone; on a subject's own page the mark and the number
  if (!repo || !n) return "";
  return el(
    "a",
    {
      class: "gh",
      href: `https://github.com/${repo}/issues/${n}`,
      target: "_blank",
      rel: "noopener",
      title: `GitHub issue #${n}: a copy of the timeline that is no longer written`,
      "aria-label": `GitHub issue ${n}`,
    },
    ghMark(),
    numbered ? `#${n}` : null,
  );
}
export const bufferCount = ids => (ids?.length ? num(ids.length) : ""); // a table says how many buffers; the dataset's page lists them
export const bufferLinks = ids => {
  const span = el("span");
  (ids || []).forEach((b, i) => span.append(i ? " " : "", bufferLink(b)));
  return span;
};
// ---- a lifecycle as boxes and arrows: a kind's stages in order (`lines` of GET /meta), the current one filled.
// It shows where on the line the object is, not the path its round took: a round can skip a step or return to one.
// A stage off the line (failed, blocked, stopped, cancelled) hangs under the step the round stopped at, which is the newest
// stage of `history` (newest first) that is on the line; with none, it stands apart at the end.
// The line is named for what it is: the workflow that prepares a dataset, builds a buffer, or carries a request.
const FLOW_LABELS = {
  dataset: "Preparation workflow:",
  buffer: "Buffer workflow:",
  prep: "Preparation request workflow:",
};
export const flowRow = (kind, flow) =>
  flow && FLOW_LABELS[kind]
    ? el("div", { class: "flowrow" }, el("span", { class: "flowlabel" }, FLOW_LABELS[kind]), flow)
    : flow;
export function lifecycle(line, stage, history, busy) {
  // `busy`: a round is in progress at the current step
  if (!line || !stage) return null;
  const off = !line.includes(stage),
    at = line.indexOf(off ? (history || []).find(s => line.includes(s)) : stage);
  const hung = el("span", { class: "step off" + (BAD.has(stage) ? " stuck" : ""), "aria-current": "step" }, stage);
  const flow = el("ol", { class: "flow", "aria-label": "lifecycle" });
  const working = i => !!busy && !off && i === at;
  line.forEach((name, i) =>
    flow.append(
      el(
        "li",
        {
          class: i < at || (off && i === at) ? "past" : i === at ? (working(i) ? "now busy" : "now") : null,
          "aria-current": i === at && !off ? "step" : null,
          title: working(i) ? "a round is in progress" : null,
        },
        el("span", { class: "step" }, name),
        off && i === at ? hung : null,
      ),
    ),
  );
  if (off && at < 0) flow.append(el("li", { class: "apart" }, hung));
  return flow;
}

// a verdict's pill, by its word
export const VERDICT_KIND = { approve: "pool", reject: "warn", escalate: "" };

// ---- addresses: a subject's own page by kind, and the view and tab its address belongs to
export const SUBJECT_VIEWS = { datasets: "dataset", requests: "prep" }; // #datasets/<record>, #requests/<key>; a buffer: flow.js
export const SUBJECT_TAB = { datasets: "datasets", requests: "datasets" };
export const KIND_WORDS = { dataset: "dataset", buffer: "buffer", prep: "request" };
export const SUBJECT_HASH = {
  dataset: key => "#datasets/" + encodeURIComponent(key),
  buffer: key => "#buffer/" + encodeURIComponent(key),
  prep: key => "#requests/" + encodeURIComponent(key),
};
