// The hosts jobs may download from: on a dataset's page how each it needs stands, with the buttons that approve it
// for the dataset or for all datasets or take an approval back; the Hosts page, which lists every host the
// installation knows with what it carried; a host's own page; and the one call to the route that approves them.
import {
  $,
  ago,
  card,
  datasetLink,
  el,
  fmtBytes,
  helpLink,
  KIND_WORDS,
  num,
  pct,
  plural,
  RELIABLE_HELP,
  reliableHelp,
  reliableWords,
  statePill,
  when,
} from "./dom.js";
import { api, banner, JSON_HEADERS, load, S } from "./api.js";

// why a dataset needs a host, by the words of `needs`
const WHY_WORDS = { record: "record URL", refused: "refused by job" };
const whyWords = why => (why || []).map(word => WHY_WORDS[word] || word).join(", ");
// what each button of the card does, said on hover
const HOST_HELP = {
  "For this dataset":
    "Approve this host for this dataset's jobs only. Nothing is started: a round that stopped for it is resumed by the repair agent.",
  "For all datasets":
    "Approve this host for the jobs of every dataset, now and later. Nothing is started: a round that stopped for it is resumed by the repair agent.",
  "Withdraw":
    "Take back this dataset's approval of the host. A job that is running keeps it; the dataset's later jobs do not get it.",
};

// Who approved a row and when, as the card and the tables say it; a row may hold no date.
const approvedWords = row =>
  [String(row.at || "").slice(0, 10), row.by === "auto" ? "automatically" : `by ${row.by}`].filter(Boolean).join(" ");

// How an entry of `needs` stands, in words: who approved it and when, or that nobody did. Its `approval` is the row
// that makes it stand so: the system's, the dataset's own, or for a host that waits the dataset's withdrawn one.
export function standingWords(entry) {
  const row = entry.approval,
    by = row ? ` ${approvedWords(row)}` : "";
  if (entry.state === "base") return "allowed by the base policy";
  if (entry.state === "system") return "approved for all datasets" + by;
  if (entry.state === "dataset") return "approved for this dataset" + by;
  return row ? "withdrawn" + by : "not approved";
}

// The buttons an entry offers, in order; a system approval is withdrawn on the Hosts page, never here.
export function cardButtons(entry) {
  if (entry.state === "waiting") return ["For this dataset", "For all datasets"];
  if (entry.state === "dataset") return ["For all datasets", "Withdraw"];
  return [];
}

// Approve or withdraw hosts (`POST /hosts/actions`); true when done, false after the banner said why not.
async function sendHosts(body) {
  try {
    await api("/hosts/actions", { method: "POST", headers: JSON_HEADERS, body: JSON.stringify(body) });
    return true;
  } catch (e) {
    banner(`Hosts not changed (${e.status || "network error"}): ${e.message}`);
    return false;
  }
}

// A button that posts `body` to `/hosts/actions` and calls `reload` once that is done; a refusal goes to the banner.
function hostButton(word, help, body, reload) {
  return el(
    "button",
    {
      type: "button",
      class: "btn",
      title: help,
      onclick: async e => {
        e.target.disabled = true;
        if (await sendHosts(body)) reload();
        else e.target.disabled = false;
      },
    },
    word,
  );
}
// "(request 29457523)": the dataset, request or buffer an approval row was made on, linked; null when it names none
const madeOn = row =>
  row?.kind && row.number != null
    ? el(
        "span",
        {},
        " (",
        el("a", { href: `#find/${row.number}` }, `${KIND_WORDS[row.kind] || row.kind} ${row.number}`),
        ")",
      )
    : null;
const NO_BASE = "The csub base policy cannot be read.";
// a host's name, linked to its page (`#hosts/<host>`)
const hostLink = host => el("a", { class: "mono", href: "#hosts/" + encodeURIComponent(host) }, host);
// "2 of 3": the jobs that hold a slot on a host now and the most that may, from an entry's `slots`
// A host that rests (`slots.rest`: {since, until, jobs}, unix seconds): until when no job may start, when that is
// still ahead. It takes one job at a time whatever its limit.
const restWords = rest =>
  !rest ? "" : rest.until * 1000 > Date.now() ? `rests, next job ${ago(rest.until)}` : "rests, one job at a time";
const jobsWords = slots =>
  slots ? `${num(slots.held)} of ${num(slots.limit)}` + (slots.rest ? ` · ${restWords(slots.rest)}` : "") : "—";
const JOBS_HELP =
  "How many jobs read from it now, of how many may at once. The limit is the installation's for every dataset and round; the host's page says how it was learned.";

// a table of plain rows under headers that each say what they hold, a number's header set as its cells are. With
// `sort` ({column, dir, onsort}) a header that has an order (its fourth entry) is clicked to sort by it, and the
// header the table is sorted by says which way.
const table = (heads, rows, sort) =>
  el(
    "div",
    { class: "tablewrap" },
    el(
      "table",
      { class: "plain hosts" },
      el(
        "thead",
        {},
        el(
          "tr",
          {},
          ...heads.map(([label, help, numeric, order], column) =>
            el(
              "th",
              {
                title: help,
                class: [numeric && "num", sort && order && "sortable"].filter(Boolean).join(" ") || null,
                onclick: sort && order ? () => sort.onsort(column) : null,
              },
              label + (sort?.column === column ? (sort.dir > 0 ? " ▲" : " ▼") : ""),
            ),
          ),
        ),
      ),
      el("tbody", {}, ...rows),
    ),
  );
// The Hosts card of a dataset's page from `GET /datasets/<record>/hosts`: one row per host it needs, with its
// buttons, which call `reload` once their post is done. Null when there is nothing to show.
export function hostsCard(record, answer, reload) {
  const hosts = (...kids) =>
    card(
      "Hosts",
      "Each host this dataset's jobs download from or were refused, and whether they may reach it.",
      helpLink("#docs/guide/hosts", "Which hosts should I approve?"),
      ...kids,
    );
  if (!answer) return null; // the request failed: the banner says how
  if (answer.needs === null) return hosts(el("div", { class: "empty" }, NO_BASE));
  if (!answer.needs?.length) return null;
  const body = {
    "For this dataset": entry => ({ action: "approve", hosts: [entry.host], records: [record] }),
    "For all datasets": entry => ({ action: "approve", hosts: [entry.host], all: true }),
    "Withdraw": entry => ({ action: "withdraw", hosts: [entry.approval?.host || entry.host], records: [record] }),
  };
  const row = entry =>
    el(
      "tr",
      {},
      el("td", {}, hostLink(entry.host)),
      el("td", {}, whyWords(entry.why)),
      el("td", {}, standingWords(entry), madeOn(entry.approval)),
      reliableCell(entry.reliability),
      el("td", {}, jobsWords(entry.slots), entry.slots?.waiting ? " · this dataset waits for a slot" : null),
      el("td", {}, ...cardButtons(entry).map(word => hostButton(word, HOST_HELP[word], body[word](entry), reload))),
    );
  const head = [
    ["host", "The host, or a pattern *.<domain> that stands for every host under that domain."],
    [
      "needed because",
      "record URL: the dataset's catalog record names a file there. A job was refused it: csub refused one of its jobs a download from there.",
    ],
    ["status", "Whether the dataset's jobs may download from it, and who approved that and when."],
    ["reliable", RELIABLE_HELP, true],
    ["jobs", JOBS_HELP + " A job of this dataset that finds no slot free waits for one."],
    ["", "What can be done about it here."],
  ];
  return hosts(table(head, answer.needs.map(row)));
}

// ---- the Hosts page (`#hosts`) and a host's page (`#hosts/<host>`), from `GET /hosts` and `GET /hosts/<host>`

// what each button of the Hosts page does, said on hover
const PAGE_HELP = {
  "For its datasets":
    "Approve this host for the datasets that wait for it, and for no other. Nothing is started: a round that stopped for it is resumed by the repair agent.",
  "For all datasets": HOST_HELP["For all datasets"],
  "Withdraw":
    "Take back the approval of this host for all datasets. A dataset's own approval of it stays; a job that is running keeps it.",
  "Approve again": "Approve this host again for what it was approved for before it was withdrawn.",
  "Approve":
    "Approve the host or pattern typed here for the jobs of every dataset, now and later, whether or not a dataset needs it yet.",
};
const HOSTS_SUB = {
  waiting: "Hosts that datasets which were run need and nobody approved for them. Their jobs are refused these hosts.",
  system:
    "Hosts every dataset's jobs may download from: those the csub base policy allows and those approved for all datasets.",
  single: "Hosts approved for some datasets only. Approving one for all datasets lets every dataset's jobs reach it.",
  withdrawn: "Approvals that were taken back. A job that was running when it was withdrawn kept the host.",
};

// The entries of `GET /hosts` by the table each is listed in: Waiting holds every host that datasets which were run
// wait for, whatever else it is approved for, so a host approved for some datasets can be in two tables; a withdrawn
// table has one line per withdrawn row, and a host that only carried something is in none.
export function hostTables(answer) {
  const hosts = answer?.hosts || [];
  const scoped = (...scopes) => hosts.filter(entry => scopes.includes(entry.scope));
  return {
    waiting: hosts.filter(entry => entry.waiting?.length),
    system: scoped("base", "system"),
    single: scoped("datasets"),
    withdrawn: hosts.flatMap(entry => entry.withdrawn || []),
  };
}

// Hosts in domain order: every name of a top-level domain together, within it every name of a domain, and a
// domain before the names under it (zenodo.org, then sandbox.zenodo.org, before any .uk).
export function byDomain(left, right) {
  const [first, second] = [left, right].map(host => host.toLowerCase().split(".").reverse());
  for (let at = 0; at < Math.min(first.length, second.length); at++)
    if (first[at] !== second[at]) return first[at] < second[at] ? -1 : 1;
  return first.length - second.length;
}
// The order of two rows by a value of each, as a header's fourth entry: `dir` 1 puts the smaller first and -1 the
// larger, and a row without the value comes last either way.
const by = value => (one, other, dir) => {
  const [left, right] = [value(one), value(other)];
  if (left == null || right == null) return (left == null) - (right == null);
  return dir * (left < right ? -1 : left > right ? 1 : 0);
};

// Bytes per second over the minutes in which something was downloaded; null without a minute.
export const speed = summary => (summary?.minutes ? summary.bytes / (summary.minutes * 60) : null);
// The window of a host's levels as one summary: its minutes, bytes and requests given up added.
function levelsTotal(levels) {
  const total = { minutes: 0, bytes: 0, final: {} };
  for (const level of levels) {
    total.minutes += level.minutes;
    total.bytes += level.bytes;
    for (const [outcome, times] of Object.entries(level.final || {}))
      total.final[outcome] = (total.final[outcome] || 0) + times;
  }
  return total;
}
const givenUp = summary => Object.values(summary?.final || {}).reduce((sum, times) => sum + times, 0);
// A table cell with a host's reliability figure; hovering it gives the numbers behind it, and `lost` (the requests
// given up in the same window) is said beside it.
export function reliableCell(figure, lost = 0) {
  const words = reliableWords(figure) + (lost ? ` · ${num(lost)} given up` : "");
  return el("td", { class: "num", title: reliableHelp(figure) || null }, words);
}
// fetched, speed, reliable and last used, as the cells of a row
const carriedCells = summary => [
  el("td", { class: "num" }, summary ? fmtBytes(summary.bytes) : "—"),
  el("td", { class: "num" }, speed(summary) == null ? "—" : fmtBytes(Math.round(speed(summary))) + "/s"),
  reliableCell(summary?.reliability, givenUp(summary)),
  el("td", {}, summary?.last_minute != null ? when(summary.last_minute * 60) : "—"),
];
const CARRIED_HEADS = [
  ["fetched", "What jobs downloaded from it in the window.", true, by(entry => entry.summary?.bytes)],
  [
    "speed",
    "Bytes per second over the minutes in which something was downloaded from it.",
    true,
    by(entry => speed(entry.summary)),
  ],
  [
    "reliable",
    RELIABLE_HELP + " The requests that were given up are beside it.",
    true,
    by(entry => entry.summary?.reliability?.percent),
  ],
  ["last used", "The last minute in which a job downloaded from it.", false, by(entry => entry.summary?.last_minute)],
];

// The buttons of a host that datasets wait for.
const WAITING_BUTTONS = ["For its datasets", "For all datasets"];
// The buttons of a host by how it is approved for all datasets: only a system approval of the host itself is
// withdrawn here (the base policy's hosts are not), and one approved for single datasets can be widened.
function scopeButtons(entry) {
  if (entry.scope === "system") return entry.approval?.host === entry.host ? ["Withdraw"] : [];
  if (entry.scope === "datasets") return ["For all datasets"];
  return [];
}
// The buttons an entry of `GET /hosts` offers on the host's own page, in order: those for the datasets that wait for
// it, then those of how it is approved, each once.
export function hostButtons(entry) {
  return [...new Set([...(entry.waiting?.length ? WAITING_BUTTONS : []), ...scopeButtons(entry)])];
}
const entryBody = {
  "For its datasets": entry => ({ action: "approve", hosts: [entry.host], records: entry.waiting }),
  "For all datasets": entry => ({ action: "approve", hosts: [entry.host], all: true }),
  "Withdraw": entry => ({ action: "withdraw", hosts: [entry.host], all: true }),
};
const entryButtons = (entry, reload, words = hostButtons(entry)) =>
  words.map(word => hostButton(word, PAGE_HELP[word], entryBody[word](entry), reload));
// a withdrawn row approved again for what it was for: its dataset, or all datasets
const againButton = (row, reload) =>
  hostButton(
    "Approve again",
    PAGE_HELP["Approve again"],
    { action: "approve", hosts: [row.host], ...(row.record ? { records: [row.record] } : { all: true }) },
    reload,
  );

const HOST_HEAD = [
  "host",
  "The host, or a pattern *.<domain> that stands for every host under that domain. Sorted by domain.",
  false,
  (one, other, dir) => dir * byDomain(one.host, other.host),
];
const DATASETS_HEAD = [
  "datasets",
  "How many datasets of the newest catalog need it.",
  true,
  by(entry => entry.datasets),
];
const JOBS_HEAD = ["jobs", JOBS_HELP, true, by(entry => entry.slots?.held)];
// how each table of the Hosts page is sorted, by its name, for the session: {column, dir}; none: as the server gave it
const HOSTS_SORT = new Map();
const ACT_HEAD = ["", "What can be done about it here."];

// One table of the Hosts page by its name, or null when it has no row. A click on a header sorts it, a second one
// the other way: a number's largest first, anything else smallest first.
// ponytail: every row in one answer and one table, unpaged, which holds for some hundreds of hosts; page them by
// the server (`GET /hosts` with a page, as the datasets table is) when an installation lists thousands.
function hostsTable(name, items, reload) {
  if (!items.length) return null;
  const titles = {
    waiting: "Waiting for approval",
    system: "Approved for all datasets",
    single: "Approved for single datasets",
    withdrawn: "Withdrawn",
  };
  const shapes = {
    waiting: [
      [
        HOST_HEAD,
        ["datasets", "How many datasets that were run wait for it.", true, by(entry => entry.waiting.length)],
        ["why", "Why the datasets that wait for it need it.", false, by(entry => whyWords(entry.why))],
        ACT_HEAD,
      ],
      entry => [
        el("td", {}, hostLink(entry.host)),
        el("td", { class: "num" }, num(entry.waiting.length)),
        el("td", {}, whyWords(entry.why)),
      ],
    ],
    system: [
      [
        HOST_HEAD,
        ["approval", "Who approved it for all datasets and when.", false, by(entry => entry.approval?.at)],
        DATASETS_HEAD,
        JOBS_HEAD,
        ...CARRIED_HEADS,
        ACT_HEAD,
      ],
      entry => [
        el("td", {}, hostLink(entry.host)),
        el(
          "td",
          {},
          entry.approval && entry.approval.host !== entry.host ? `through ${entry.approval.host}, ` : null,
          entry.scope === "base" ? "base policy" : approvedWords(entry.approval),
          entry.scope === "base" ? null : madeOn(entry.approval),
        ),
        el("td", { class: "num" }, num(entry.datasets)),
        el("td", { class: "num" }, jobsWords(entry.slots)),
        ...carriedCells(entry.summary),
      ],
    ],
    single: [
      [
        HOST_HEAD,
        DATASETS_HEAD,
        ["approved by", "Who approved it, and for how many datasets.", false, by(entry => entry.rows)],
        JOBS_HEAD,
        ...CARRIED_HEADS,
        ACT_HEAD,
      ],
      entry => [
        el("td", {}, hostLink(entry.host)),
        el("td", { class: "num" }, num(entry.datasets)),
        el(
          "td",
          {},
          `for ${plural(entry.rows, "dataset")} ` +
            entry.by.map(by => (by === "auto" ? "automatically" : `by ${by}`)).join(", "),
        ),
        el("td", { class: "num" }, jobsWords(entry.slots)),
        ...carriedCells(entry.summary),
      ],
    ],
    withdrawn: [
      [
        HOST_HEAD,
        ["was for", "What the approval was for: one dataset, or all of them.", false, by(row => row.record)],
        ["withdrawn", "Who took it back and when.", false, by(row => row.at)],
        ACT_HEAD,
      ],
      row => [
        el("td", {}, hostLink(row.host)),
        el("td", {}, row.record ? datasetLink(row.record) : "all datasets"),
        el("td", {}, approvedWords(row)),
      ],
    ],
  };
  const [heads, cells] = shapes[name];
  const buttons =
    {
      waiting: entry => entryButtons(entry, reload, WAITING_BUTTONS),
      withdrawn: row => [againButton(row, reload)],
    }[name] || (entry => entryButtons(entry, reload, scopeButtons(entry)));
  const sort = HOSTS_SORT.get(name) || {};
  const box = el("div", {});
  const draw = () => {
    const order = heads[sort.column]?.[3];
    const sorted = order ? [...items].sort((one, other) => order(one, other, sort.dir)) : items;
    const rows = sorted.map(item => el("tr", {}, ...cells(item), el("td", {}, ...buttons(item))));
    box.replaceChildren(table(heads, rows, { ...sort, onsort }));
  };
  const onsort = column => {
    sort.dir = sort.column === column ? -sort.dir : heads[column][2] ? -1 : 1;
    sort.column = column;
    HOSTS_SORT.set(name, sort);
    draw();
  };
  draw();
  return card(
    titles[name],
    HOSTS_SUB[name],
    name === "waiting" ? helpLink("#docs/guide/hosts", "Which hosts should I approve?") : null,
    box,
  );
}

// The Hosts page (no `host`) or a host's page.
export async function viewHosts(host) {
  const root = $("hostsBody"),
    reload = () => viewHosts(host);
  root.replaceChildren(el("div", { class: "empty" }, "loading…"));
  const answer = await (host ? load(`/hosts/${encodeURIComponent(host)}`) : load("/hosts"));
  if (!answer) return root.replaceChildren(el("div", { class: "empty" }, "The hosts did not load."));
  const unread = answer.base_read === false ? el("div", { class: "notice" }, NO_BASE) : null;
  if (host) return root.replaceChildren(...hostPage(answer, reload, unread).filter(Boolean));
  const auto = S.meta.auto_approve
    ? "Hosts a dataset needs are approved automatically for that dataset."
    : "Hosts are not approved automatically: each waits for a person to approve it here or on its dataset's page.";
  const field = el("input", {
    type: "text",
    class: "mono",
    size: 30,
    placeholder: "host or *.domain",
    "aria-label": "the host or pattern to approve for all datasets",
  });
  const approve = el(
    "button",
    {
      type: "button",
      class: "btn",
      title: PAGE_HELP.Approve,
      onclick: async e => {
        const typed = field.value.trim();
        if (!typed) return;
        e.target.disabled = true;
        if (await sendHosts({ action: "approve", hosts: [typed], all: true })) reload();
        else e.target.disabled = false;
      },
    },
    "Approve",
  );
  const tables = hostTables(answer);
  root.replaceChildren(
    ...[
      el("div", { class: "viewhead" }, el("h2", {}, "Hosts"), el("span", { class: "small" }, auto)),
      unread,
      el("p", {}, el("label", {}, "Approve a host for all datasets ", field), " ", approve),
      ...["waiting", "system", "single", "withdrawn"].map(name => hostsTable(name, tables[name], reload)),
    ].filter(Boolean),
  );
}

// how a host stands for all datasets, in words
function scopeWords(entry) {
  if (entry.scope === "base") return "Allowed for all datasets by the csub base policy.";
  if (entry.scope === "system") return `Approved for all datasets ${approvedWords(entry.approval)}.`;
  if (entry.scope === "datasets") return `Approved for ${plural(entry.rows, "single dataset")}.`;
  if (entry.scope === "waiting")
    return `Not approved: ${plural(entry.waiting.length, "dataset")} that were run wait for it.`;
  return "Not approved for any dataset.";
}
// how the host stands for one dataset, by the words of `needs`
const STATE_WORDS = {
  base: "by the base policy",
  system: "for all datasets",
  dataset: "for this dataset",
  waiting: "not approved",
};

// What a level of a host's learned limit says: too few minutes of evidence, clean, full, or full and tried again.
const levelWords = level =>
  level.full == null ? "too few minutes" : level.again ? "full, tried again" : level.full ? "full" : "clean";

// The Jobs at once card of a host's page from the `slots` of `GET /hosts/<host>`: the slots held and the limit
// that holds, the limit learned with why, the levels it was read from, and the jobs that wait for a slot.
function slotsCard(slots) {
  if (!slots) return null;
  const holds = slots.learned === slots.limit;
  const levelRows = (slots.levels || []).map(level =>
    el(
      "tr",
      {},
      el("td", { class: "num" }, num(level.level)),
      el("td", { class: "num" }, num(level.minutes)),
      el("td", { class: "num" }, pct(level.wait_share)),
      el("td", {}, levelWords(level)),
    ),
  );
  const waitRows = (slots.waiting || []).map(wait =>
    el(
      "tr",
      {},
      el("td", { class: "mono" }, wait.reservation),
      el("td", {}, wait.number == null ? wait.root : el("a", { href: `#find/${wait.number}` }, String(wait.number))),
      el("td", {}, when(wait.at)),
    ),
  );
  return card(
    "Jobs at once",
    "How many jobs may read from this host at the same time, counted over every dataset and round.",
    helpLink("#docs/reference/a-hosts-limit", "How a host's limit is set"),
    el("p", {}, `${num(slots.held)} of ${num(slots.limit)} jobs hold a slot now.`),
    slots.rest
      ? el(
          "p",
          { class: "notice" },
          `This host rests: its last ${plural(slots.rest.jobs, "job")} that asked it gave up on it, the first of them `,
          when(slots.rest.since),
          ". It takes one job at a time until a job is served",
          ...(slots.rest.until * 1000 > Date.now()
            ? [", and the next may start ", when(slots.rest.until), "."]
            : ["."]),
        )
      : null,
    el(
      "p",
      {},
      `Learned limit ${slots.why}.`,
      holds ? null : ` The limit that holds is ${num(slots.limit)}: learned limits are shown and not yet applied.`,
    ),
    levelRows.length
      ? table(
          [
            ["jobs", "How many jobs held a slot at once, on average over the minute.", true],
            ["minutes", "The minutes at that many jobs in which every job has ended and delivered what it read.", true],
            [
              "waited",
              "The share of their time the jobs spent waiting in the newest 30 minutes at that many jobs.",
              true,
            ],
            ["", "Full: the jobs waited over 40% of their time. A full level is tried again after six hours."],
          ],
          levelRows,
        )
      : el("div", { class: "empty" }, "No minute of the last seven days says how the host took its jobs."),
    waitRows.length
      ? table(
          [
            ["waiting job", "A job that asked for a slot and found none free. It holds nothing while it waits."],
            ["of", "The dataset or buffer whose round the job is of."],
            ["last asked", "When the job last asked, or its round last looked for a free slot."],
          ],
          waitRows,
        )
      : null,
  );
}

// The nodes of a host's page: its approval and buttons, its jobs at once, its window in total and by level, and
// its datasets.
function hostPage(answer, reload, unread) {
  const entry = answer.approval,
    levels = answer.levels || [],
    total = levelsTotal(levels);
  const levelRows = levels.map(level =>
    el(
      "tr",
      {},
      el("td", { class: "num" }, num(level.level)),
      el("td", { class: "num" }, num(level.minutes)),
      el("td", { class: "num" }, fmtBytes(level.bytes)),
      el("td", { class: "num" }, fmtBytes(Math.round(level.bytes_per_second)) + "/s"),
      reliableCell(level.reliability, givenUp(level)),
    ),
  );
  const figure = answer.reliability,
    days = (answer.daily || []).map(
      day => `${new Date(day.day * 60000).toISOString().slice(5, 10)} ${reliableWords(day)}`,
    );
  const datasetRows = (answer.datasets || []).map(dataset =>
    el(
      "tr",
      {},
      el("td", {}, datasetLink(dataset.record)),
      el("td", {}, whyWords(dataset.why) || "—"),
      el("td", {}, STATE_WORDS[dataset.state] || dataset.state || "—"),
      el("td", {}, dataset.status ? statePill(dataset.status) : "never run"),
    ),
  );
  return [
    el("p", {}, el("a", { href: "#hosts" }, "← all hosts")),
    el("div", { class: "viewhead" }, el("h2", {}, answer.host)),
    unread,
    card(
      "Approval",
      null,
      el("p", {}, scopeWords(entry), madeOn(entry.scope === "system" ? entry.approval : null)),
      el("p", {}, ...entryButtons(entry, reload), ...(entry.withdrawn || []).map(row => againButton(row, reload))),
    ),
    slotsCard(answer.slots),
    card(
      `The last ${num(answer.days)} days`,
      "What jobs downloaded from it, in total and by how many connections were open at once.",
      levels.length
        ? el(
            "p",
            {},
            `${fmtBytes(total.bytes)} in ${plural(total.minutes, "minute")}, ${fmtBytes(Math.round(speed(total)))}/s` +
              (givenUp(total) ? `; ${plural(givenUp(total), "request")} given up.` : "."),
          )
        : el("div", { class: "empty" }, "Nothing was downloaded from it in this window."),
      figure?.attempts
        ? el(
            "p",
            { title: RELIABLE_HELP },
            figure.percent == null ? "No reliability figure: " : `${figure.percent}% reliable: `,
            reliableHelp(figure) + ".",
            days.length ? ` By day: ${days.join(" · ")}.` : null,
          )
        : null,
      levels.length
        ? table(
            [
              ["connections", "How many connections were open at once, on average over the minute.", true],
              ["minutes", "The minutes at that load.", true],
              ...CARRIED_HEADS.slice(0, 1),
              ["speed", "Bytes per second over those minutes.", true],
              CARRIED_HEADS[2],
            ],
            levelRows,
          )
        : null,
    ),
    card(
      "Datasets",
      "Every dataset that needs this host or holds an approval of it, and whether its jobs may reach it.",
      datasetRows.length
        ? table(
            [
              ["dataset", "The dataset; its page has its own Hosts card."],
              [
                "needed because",
                "record URL: its catalog record names a file there. A job was refused it: csub refused one of its jobs a download from there.",
              ],
              ["approval", "Whether the host is approved for this dataset, and how."],
              ["status", "The dataset's status; never run when it has not been started."],
            ],
            datasetRows,
          )
        : el("div", { class: "empty" }, "No dataset needs it."),
    ),
  ];
}

// The hosts a pool reads, from `POST /hosts/pool`: each with its datasets, their share of the sampling weight and
// how reliable it is, the least reliable first. It informs: no plan leaves a dataset out for its host. An empty
// node when the answer holds no host.
export function poolHosts(answer) {
  const hosts = answer?.hosts || [];
  if (!hosts.length) return el("div", { class: "empty" }, "No host to list.");
  return table(
    [
      ["host", "A host the catalog records of the pool's datasets name."],
      ["datasets", "How many datasets of the pool name it.", true],
      ["weight", "The share of the pool's sampling weight those datasets hold.", true],
      ["reliable", RELIABLE_HELP, true],
    ],
    hosts.map(entry =>
      el(
        "tr",
        {},
        el("td", {}, hostLink(entry.host), entry.rest ? ` · ${restWords(entry.rest)}` : null),
        el("td", { class: "num" }, num(entry.datasets)),
        el("td", { class: "num" }, pct(entry.share)),
        reliableCell(entry.reliability),
      ),
    ),
  );
}
// The pool's hosts of a definition (`{definition}`: its text) or of a buffer's plan under review (`{spec}`: its
// key), or null when the service could not say: the plan's own messages say what is wrong with a definition.
export async function loadPoolHosts(pool) {
  try {
    return await api("/hosts/pool", { method: "POST", headers: JSON_HEADERS, body: JSON.stringify(pool) });
  } catch {
    return null;
  }
}
