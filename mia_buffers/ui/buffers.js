// The Buffers view: the list of buffers, and the page of one version of a buffer (a round's buffer, by its id).
import { STEP_TITLES, STEPS, statusWord, stepOf } from "./steps.js";
import {
  $,
  ago,
  assetPill,
  bufferLink,
  card,
  code,
  datasetLink,
  el,
  flowRow,
  fmt,
  folderLink,
  ghIcon,
  helpLink,
  hostLink,
  hoverable,
  kv,
  lifecycle,
  num,
  pct,
  pill,
  plural,
  short,
  statePill,
  SUBJECT_HASH,
  svgEl,
  thumb,
  when,
} from "./dom.js";
import { load, S } from "./api.js";
import { BUTTON_HELP } from "./actions.js";
import { pagedTable, pageOf, reloadTables, searching } from "./table.js";

// ---- buffers
const SPLIT_ORDER = ["train", "val", "test"]; // a split of another name follows them
export function servableText(servable) {
  const at = ([split]) => SPLIT_ORDER.indexOf(split) + 1 || SPLIT_ORDER.length + 1;
  const e = Object.entries(servable || {}).sort((a, b) => at(a) - at(b));
  return e.length ? e.map(([k, v]) => `${k} ${num(v)}`).join(" · ") : "none";
}
const issueOf = id => (/^i(\d+)-/.exec(id) || [])[1];
// A version's state: the kind of its newest event, one of the words a buffer's stage has
// (mia_buffers.config.VERSION_STATES). `version`: a row of GET /buffers.
export const stateOf = version => version?.latest_event?.kind || "";
export function viewBuffers(id, refresh) {
  const root = $("buffersBody");
  if (id) return viewBuffer(root, id, refresh);
  if (refresh) return reloadTables(root);
  root.replaceChildren(
    el(
      "div",
      { class: "viewhead" },
      el("h2", {}, "Buffers"),
      el(
        "a",
        {
          class: "btn primary",
          href: "#buffers/new",
          title: "Define a new buffer. Nothing is saved until its second step.",
        },
        "New buffer",
      ),
    ),
    el(
      "p",
      { class: "small" },
      "A buffer is defined, its datasets are prepared, and it is planned, sourced and served: five steps, and a row opens the buffer at the one it is on.",
    ),
    pagedTable("buffers", {
      source: pageOf("/subjects/buffer", "subjects"),
      sort: "updated",
      dir: "desc",
      empty: "No buffer yet: start with New buffer.",
      rowAttrs: x => ({
        class: "click",
        onclick: e => {
          if (!e.target.closest("a")) location.hash = SUBJECT_HASH.buffer(x.key);
        },
      }),
      cols: [
        {
          key: "key",
          label: "buffer",
          title: "The buffer's name and its key. A name may repeat; the key tells two apart.",
          // a name is a label and may repeat: the key beside it tells two apart
          cell: x =>
            el(
              "span",
              {},
              el("a", { href: SUBJECT_HASH.buffer(x.key) }, x.name || x.key),
              x.name && x.name !== x.key ? el("span", { class: "small mono" }, " " + x.key) : "",
            ),
        },
        { label: "issue", cell: x => ghIcon(S.meta.buffers_repo, x.issue) },
        {
          key: "stage",
          label: "step",
          title: "Which of its five steps the buffer is on.",
          cell: x => `${STEPS.indexOf(stepOf(x.stage)) + 1} · ${STEP_TITLES[stepOf(x.stage)]}`,
        },
        {
          key: "status",
          label: "status",
          title: "What the buffer is doing, or that it waits for a person. Hover a status for its stage.",
          cell: x => {
            const word = statusWord(x);
            return pill(word, word === "needs human" ? "warn" : "", [{ b: x.stage, t: " is its stage" }]);
          },
        },
        {
          label: "newest serving version",
          title: "The id of the buffer's newest version that serves: what a new training run names.",
          cell: x => (x.serving ? bufferLink(x.serving) : ""),
        },
        { key: "updated", label: "changed", cell: x => when(x.updated) },
      ],
    }),
  );
}
// The button of a failed row: one click sends the dataset back, and the row's change is the answer.
const tryAgain = (row, again) =>
  el(
    "button",
    {
      type: "button",
      class: "btn",
      title: BUTTON_HELP.tryAgain,
      onclick: e => {
        e.target.disabled = true;
        again(row);
      },
    },
    "Try again",
  );
// A version's datasets, one row each: on disk (`servable`), staging, blocked by quota, waiting for its files,
// failed with the reason; a row that is on disk or failed links the record of the dataset's last job. `levelsKey`: the folder of its staged pyramids (jobspec.levels_key).
// `again`: what sends a failed dataset back to be staged again (its row; the round's `retry`), where the version
// shown is the one a round works on: a failed row whose job left a record then has the button beside the job.
export const poolTable = (id, levelsKey, again) =>
  pagedTable("buffer-pool:" + id, {
    source: pageOf(`/buffers/${encodeURIComponent(id)}/datasets`, "datasets"),
    sort: "dataset",
    empty: "No dataset in the pool yet.",
    cols: [
      { key: "dataset", label: "dataset", cell: x => datasetLink(x.record) },
      { label: "issue", cell: x => ghIcon(S.meta.datasets_repo, x.issue) },
      {
        label: "files",
        title: "Opens the dataset's saved crops.",
        cell: x => folderLink(S.meta.roots?.storage_root, x.folder),
      },
      {
        label: "staged",
        title: "Opens the staged artifact this buffer draws from.",
        cell: x => folderLink(S.meta.roots?.staged_root, x.staged || (levelsKey && `${levelsKey}/${x.record}`)),
      },
      { label: "preview", cell: x => thumb(x) },
      {
        key: "status",
        label: "status",
        title: "Where the dataset stands in this version's sourcing. Hover a status for what it means.",
        cell: x => statePill(x.status),
      },
      {
        label: "reason",
        wrap: true,
        title: "Why the dataset is where it is. A row that waits for a host links the host's page.",
        cell: x => (x.host ? el("span", {}, x.reason, " · ", hostLink(x.host)) : x.reason || ""),
      },
      {
        key: "job",
        label: "job",
        title: "The record of the last job the dataset ran for this version, once it is on disk or failed.",
        cell: x => {
          const job = x.job ? el("a", { href: "#job/" + x.job }, x.job.replace(/^.*\//, "")) : "";
          return again && x.job && x.status === "failed" ? el("span", {}, job, " ", tryAgain(x, again)) : job;
        },
      },
      { key: "updated", label: "updated", cell: x => when(x.updated_at) },
    ],
  });
function sparkline(days) {
  if (!days.length) return el("div", { class: "empty" }, "No draw recorded yet.");
  const W = 560,
    H = 130,
    left = 40,
    right = 8,
    top = 10,
    bottom = 22,
    plotW = W - left - right,
    plotH = H - top - bottom;
  const max = Math.max(1, ...days.map(d => Math.max(d.draws || 0, d.empty || 0)));
  const svg = svgEl("svg", {
    viewBox: `0 0 ${W} ${H}`,
    role: "img",
    "aria-label": "Crops drawn per day, and requests answered empty per day",
  });
  svg.append(svgEl("line", { x1: left, x2: W - right, y1: top + plotH, y2: top + plotH, class: "base" }));
  const t = svgEl("text", { x: left - 6, y: top + 8, "text-anchor": "end", class: "tick" });
  t.textContent = fmt(max);
  svg.append(t);
  const slot = plotW / days.length,
    bw = Math.max(2, Math.min(18, slot * 0.7));
  days.forEach((d, i) => {
    const x = left + slot * i + (slot - bw) / 2,
      h = ((d.draws || 0) / max) * plotH,
      he = ((d.empty || 0) / max) * plotH;
    svg.append(svgEl("rect", { x, y: top + plotH - h, width: bw, height: h, fill: "var(--accent)", rx: 2 }));
    if (d.empty)
      svg.append(svgEl("rect", { x: x + bw / 2 - 1, y: top + plotH - he, width: 2, height: he, fill: "var(--warn)" }));
    const hit = svgEl("rect", { x: left + slot * i, y: top, width: slot, height: plotH + bottom, fill: "transparent" });
    svg.append(hit);
    hoverable(hit, [
      { b: d.day, t: "" },
      { k: "var(--accent)", b: num(d.draws || 0), t: " crops drawn" },
      {
        k: "var(--warn)",
        b: num(d.empty || 0),
        t: d.empty === 1 ? " request answered empty" : " requests answered empty",
      },
      { t: plural(d.consumers || 0, "consumer") },
    ]);
  });
  for (const [i, anchor] of [
    [0, "start"],
    [days.length - 1, "end"],
  ]) {
    const l = svgEl("text", { x: i ? W - right : left, y: H - 6, "text-anchor": anchor, class: "tick" });
    l.textContent = days[i].day;
    svg.append(l);
  }
  return el(
    "div",
    {},
    el(
      "div",
      { class: "legend" },
      el("span", {}, el("i", { style: "background:var(--accent)" }), "crops drawn"),
      el("span", {}, el("i", { style: "background:var(--warn)" }), "requests answered empty (204)"),
    ),
    svg,
  );
}
function healthLine(usage) {
  if (!usage) return el("div", { class: "small" }, "usage did not load");
  const h = usage.last_hour || {},
    total = (h.requests ?? h.draws ?? 0) + (h.empty || 0),
    limit = usage.max_empty_fraction ?? 0.05;
  if (!total)
    return el("div", { class: "health" }, `no requests in the last hour (degraded above ${pct(limit)} empty)`);
  const frac = (h.empty || 0) / total,
    bad = frac > limit;
  return el(
    "div",
    { class: "health " + (bad ? "bad" : "ok") },
    `${bad ? "degraded" : "healthy"}: ${pct(frac)} of the last hour's ${plural(total, "request")} ${total === 1 ? "was" : "were"} empty (limit ${pct(limit)})`,
  );
}
async function viewBuffer(root, id, refresh) {
  const hash = location.hash,
    e = encodeURIComponent(id);
  if (refresh && searching(root)) return reloadTables(root);
  if (!refresh) root.replaceChildren(el("div", { class: "empty" }, "loading…"));
  const n = issueOf(id);
  // status and usage exist from sourcing on (create_buffer writes the config); a planned buffer has only events
  const [status, events, usage, found] = await Promise.all([
    load(`/buffers/${e}/status`, true),
    load(`/buffers/${e}/events?limit=200`),
    load(`/usage/${e}`, true),
    n ? load(`/lookup?q=${n}`) : null,
  ]);
  if (location.hash !== hash) return; // a slow load of a buffer the reader already left
  const meta = S.meta,
    cfg = status?.config || {},
    evs = events?.events || []; // newest first
  const retired = evs.find(x => x.kind === "retired");
  const archive = retired && (/archive (\S+)/.exec(retired.detail || "") || [])[1];
  const roots = meta.roots || {},
    spec = (found?.subjects || []).find(x => x.kind === "buffer" && x.number === Number(n));
  const days = (usage?.days || []).slice().sort((a, b) => (a.day < b.day ? -1 : 1));
  // jobspec.levels_key; a buffer with a size keeps a folder per crop size, and each dataset's row links its own
  const sized = Object.keys(cfg.size || {}).length > 0;
  const levelsKey = !sized && cfg.patch && cfg.levels?.length ? `p${cfg.patch}-l${cfg.levels.join("-")}` : null;
  root.replaceChildren(
    ...[
      // filtered: a native replaceChildren would print a null as "null"
      el("h2", {}, id),
      el(
        "div",
        { class: "links" }, // its buffer and the buffer's issue, then this round's own folders
        spec
          ? el(
              "span",
              {},
              "buffer ",
              el(
                "a",
                {
                  href: SUBJECT_HASH.buffer(spec.key),
                  title: "the buffer this version belongs to: its steps and its timeline",
                },
                spec.name || spec.key,
              ),
            )
          : null,
        spec ? ghIcon(meta.buffers_repo, spec.issue, true) || null : null,
        n
          ? folderLink(
              roots.work_root,
              `issue-${n}/${id}`,
              "workspace",
              "this round's plan and the workspaces of its jobs",
            ) || null
          : null,
        folderLink(
          roots.staged_root,
          levelsKey,
          "staged pyramids",
          "the staged pyramids of this buffer's patch size and levels",
        ) || null,
      ),
      // a buffer starts at its plan (`new` is its spec's); the step is marked while its spec's round is working there
      flowRow(
        "buffer",
        lifecycle(
          meta.lines?.buffer.slice(1),
          evs[0]?.kind || "",
          evs.map(event => event.kind),
          spec?.phase === "working" && spec.stage === evs[0]?.kind,
        ),
      ),
      retired
        ? el(
            "div",
            { class: "notice" },
            `Retired ${ago(retired.at)}; the draws are archived at `,
            el("code", {}, archive || "none"),
            ".",
          )
        : null,
      status && evs[0]?.kind === "staged"
        ? el(
            "div",
            { class: "notice" },
            "Staged, waiting for ",
            el("b", {}, "Approve"),
            " on its buffer's page: the approve serves what the pool shows as servable, partial or not; consumers are refused until then.",
          )
        : null,
      !status && evs.length
        ? el(
            "div",
            { class: "notice" },
            "Not sourced yet: a buffer is registered when sourcing starts, after ",
            el("b", {}, "Run"),
            " on its buffer's page. Until then it has only its events.",
          )
        : null,
      !status && !evs.length ? el("div", { class: "notice" }, "No buffer with this id is registered.") : null,
      el(
        "section",
        { class: "grid2" },
        card(
          "Usage",
          "Crops drawn per day, and the requests answered empty (different units: one request draws n crops).",
          ...(status
            ? [healthLine(usage), sparkline(days.slice(-60))]
            : [el("div", { class: "empty" }, "Not sourced yet.")]),
          retired
            ? pagedTable("buffer-usage:" + id, {
                source: pageOf(`/usage/${e}`, "days", null, true),
                search: false,
                empty: "No usage yet.",
                cols: [
                  { key: "day", label: "day", title: "The day the numbers are for.", cell: d => d.day },
                  { key: "draws", label: "draws", title: "Crops drawn that day.", num: true, cell: d => num(d.draws) },
                  {
                    key: "consumers",
                    label: "consumers",
                    title: "Training jobs that drew that day.",
                    num: true,
                    cell: d => num(d.consumers),
                  },
                  {
                    key: "empty",
                    label: "empty",
                    title: "Requests answered with no crop that day.",
                    num: true,
                    cell: d => num(d.empty),
                  },
                ],
              })
            : null,
        ),
        card(
          "Recipe",
          "What this buffer was built with, and what it serves.",
          helpLink("#docs/guide/reproduce", "Can I reproduce a run with its buffer ID?"),
          status
            ? kv([
                [
                  "buffer",
                  spec ? el("a", { href: SUBJECT_HASH.buffer(spec.key) }, spec.name || spec.key) : cfg.spec_name,
                ],
                ["definition hash", code(cfg.spec_hash, 12)],
                ["catalog commit", code(cfg.catalog_ref, 12)],
                ["pyramid levels", (cfg.levels || []).join(", ")],
                ["patch size (px)", num(cfg.patch)],
                ...(cfg.size?.z ? [["crop depth (planes)", num(cfg.size.z)]] : []),
                ["axes", [...(cfg.tensorizer_params?.axes || "yx")].join(", ")],
                ["channels", String(cfg.channels ?? "")],
                [
                  "tensoriser",
                  cfg.recipe
                    ? `${cfg.recipe.tensorizer || cfg.tensorizer || ""} at harness ${short(cfg.recipe.harness_commit, 10)}`
                    : cfg.tensorizer,
                ],
                ["plan hash", code(cfg.plan_hash, 12)],
                [
                  "split fractions",
                  Object.entries(cfg.splits || {})
                    .map(([k, v]) => `${k} ${v}`)
                    .join(" · "),
                ],
                ["servable volumes", servableText(status.servable)],
                ["volumes registered", num(status.volumes)],
                ["empty answers allowed", cfg.max_empty_fraction != null ? pct(cfg.max_empty_fraction) : null],
                (status.quarantined || []).length
                  ? [
                      "quarantined",
                      el(
                        "span",
                        { class: "pills" },
                        assetPill("quarantined"),
                        " " + plural(status.quarantined.length, "volume"),
                      ),
                    ]
                  : null,
              ])
            : el("div", { class: "empty" }, evs.length ? "Not sourced yet." : "The buffer's status did not load."),
        ),
      ),
      card(
        "Events",
        "What happened to this buffer, newest first.",
        pagedTable("buffer-events:" + id, {
          source: pageOf(`/buffers/${e}/events`, "events"),
          empty: "No event yet.",
          cols: [
            {
              key: "seq",
              label: "#",
              title: "The event's number in this version's history.",
              num: true,
              cell: x => num(x.seq),
            },
            {
              key: "kind",
              label: "event",
              title: "What happened. Hover an event for what it means.",
              cell: x => statePill(x.kind),
            },
            { key: "at", label: "when", cell: x => when(x.at) },
            { label: "detail", title: "What the event recorded.", wrap: true, cell: x => x.detail || "" },
          ],
        }),
      ),
      status
        ? card(
            "Dataset pool",
            "One row per dataset of the plan's pool: servable, staging, blocked by quota, waiting for a drop, failed with the reason and its job.",
            poolTable(id, levelsKey),
          )
        : null,
      status
        ? el(
            "section",
            { class: "grid2" },
            card(
              "Volumes",
              `${num(status.volumes || 0)} registered, the most drawn from first.`,
              pagedTable("buffer-volumes:" + id, {
                source: pageOf(`/buffers/${e}/volumes`, "volumes"),
                sort: "draws",
                dir: "desc",
                empty: "No volume registered.",
                cols: [
                  {
                    key: "volume",
                    label: "volume",
                    title: "The volume's id. It starts with its dataset.",
                    cell: v => el("code", {}, v.id),
                  },
                  { key: "draws", label: "draws", title: "Crops drawn from it.", num: true, cell: v => num(v.draws) },
                  { key: "missing", label: "", cell: v => (v.missing ? pill("missing", "warn") : "") },
                ],
              }),
            ),
            card(
              "Consumers",
              "The training jobs registered with this buffer.",
              pagedTable("buffer-consumers:" + id, {
                source: pageOf(`/buffers/${e}/consumers`, "consumers"),
                sort: "last_seen",
                dir: "desc",
                search: false,
                empty: "No consumer has registered.",
                cols: [
                  {
                    key: "name",
                    label: "name",
                    title: "The name the training job registered under.",
                    cell: c => c.name,
                  },
                  { key: "host", label: "host", title: "The machine it runs on.", cell: c => c.host },
                  { label: "pid", title: "Its process id on that machine.", num: true, cell: c => String(c.pid ?? "") },
                  {
                    key: "rank",
                    label: "rank",
                    title: "Its rank among the processes of a distributed run.",
                    num: true,
                    cell: c => (c.rank == null ? "" : String(c.rank)),
                  },
                  {
                    key: "split",
                    label: "split",
                    title: "The split it draws from: train, val or test.",
                    cell: c => c.split,
                  },
                  {
                    key: "last_seen",
                    label: "last seen",
                    title: "When the service last heard from it.",
                    cell: c => when(c.last_seen),
                  },
                  { label: "", cell: c => (c.stale ? pill("stale", "warn") : "") },
                ],
              }),
            ),
          )
        : null,
    ].filter(Boolean),
  );
}
