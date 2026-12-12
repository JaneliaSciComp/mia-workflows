// A subject's page (a dataset or a request: its state, buttons and timeline; a buffer's is flow.js) and the lookup
// box's results.
import {
  $,
  card,
  datasetLink,
  el,
  flowRow,
  ghIcon,
  lifecycle,
  link,
  stageHelp,
  statePill,
  SUBJECT_HASH,
  tipOn,
  toEpoch,
  when,
} from "./dom.js";
import { api, load, S } from "./api.js";
import { pagedTable, pageOf } from "./table.js";
import { cropsOf, gist, leadOf, markdown, mdInline, underHeading } from "./markdown.js";
import { actionBar, BUTTON_HELP, onScreen, undelivered } from "./actions.js";
import { datasetCards } from "./datasets.js";
import { caseDetail, caseRows, foundOf } from "./operations.js";
import { hostsCard } from "./hosts.js";

// ---- a subject's page
let subjectTurn = 0; // the newest load of a subject's page: one that started earlier never paints over it
// ponytail: a page whose load failed asks again this often for as long as it fails; back off if a route that
// stays broken ever makes that a load on the service
const RETRY_MS = 10000;
// the stream, and the end of an asked action's wait, redraw the subject's page, or the view that follows the
// stream (`onScreen.streams`), whichever is shown
onScreen.refresh = () => {
  if (onScreen.redraw) onScreen.redraw();
  else if (onScreen.subject) viewSubject(onScreen.subject.kind, onScreen.subject.key, "stream");
  else onScreen.streams[onScreen.view]?.();
};
// Every link of a subject stands in the row under its name: its GitHub issue, and for a dataset its workflow in
// Temporal and the crops of its newest round.
function subjectLinks(subject, entries) {
  const repo = subject.kind === "dataset" ? S.meta.datasets_repo : S.meta.buffers_repo,
    out = [];
  if (subject.issue) out.push(ghIcon(repo, subject.issue, true) || `#${subject.issue}`);
  if (subject.kind === "dataset" && S.meta.datasets_workflow_url)
    out.push(
      link(S.meta.datasets_workflow_url + subject.number, "temporal", "this dataset's workflow in the Temporal UI"),
    );
  const round = [...entries].reverse().find(e => e.round)?.round;
  if (subject.kind === "dataset" && round && repo && S.meta.gallery_branch)
    out.push(
      link(
        `https://github.com/${repo}/tree/${S.meta.gallery_branch}/galleries/${subject.key}/${round}`,
        "crops of this round",
        "the crop gallery of this round, on GitHub",
      ),
    );
  return out;
}
// A view a person is typing into (an edited spec, checked records) is not rebuilt under them: it says that
// something changed, and waits for them. Any input in the view sets `root.dataset.dirty` and the start of a redraw
// clears it, so a load that ends finds it set when someone typed while it ran. True when the view is to be kept.
export function keepTyping(root, reload) {
  if (!root.dataset.dirty) return false;
  if (!root.querySelector(".stale"))
    root.prepend(
      el(
        "div",
        { class: "notice stale" },
        "This changed while you were typing; what you typed is kept. ",
        el(
          "button",
          { type: "button", class: "btn", title: BUTTON_HELP.showChange, onclick: reload },
          "Show the change",
        ),
      ),
    );
  return true;
}
// A dataset whose catalog record lacks what a round needs (`gaps`, on its row and on its subject) cannot be started:
// the service offers no Start for it and refuses a go. The service reads the record from the synced catalog each
// time, so a record fixed in the catalog can be started after the next catalog sync.
const gapsNotice = gaps =>
  el(
    "div",
    { class: "notice" },
    el("b", {}, "Cannot be started. "),
    "Its catalog record lacks what a round needs: ",
    ...mdInline(gaps.join("; ")),
    ". Start is offered once a catalog sync brings a record that has it; nothing has to be done here.",
  );
// Hosts a job of the dataset was refused that nobody approved yet (`hosts` on its subject): a redirect target,
// mostly. The Hosts card further down (`hostsNode`) lists them with their buttons; the notice links to it.
const hostsNotice = hostsNode =>
  el(
    "div",
    { class: "notice" },
    el("b", {}, "A host is not approved. "),
    "Approve it below, ",
    el(
      "a",
      {
        href: location.hash,
        title: "Go to the Hosts card below.",
        onclick: event => {
          event.preventDefault();
          hostsNode.scrollIntoView({ behavior: "smooth" });
        },
      },
      "under Hosts",
    ),
    ".",
  );
// A shelved subject (spec shelved-subjects): who set it aside, when and why. Its only button is Unshelve.
export const shelvedNotice = hold =>
  el(
    "div",
    { class: "notice" },
    el("b", {}, "Shelved"),
    ` by ${hold.by}, `,
    when(hold.at),
    `: ${hold.reason} `,
    el(
      "span",
      { class: "small" },
      "Nothing is asked of it, and no request or buffer plan takes it, until it is unshelved.",
    ),
  );
export async function viewSubject(kind, key, refresh) {
  const root = $("subjectBody"),
    hash = location.hash,
    redraw = () => viewSubject(kind, key, true);
  if (refresh === "stream" && keepTyping(root, redraw)) return;
  delete root.dataset.dirty;
  if (!refresh) root.replaceChildren(el("div", { class: "empty" }, "loading…"));
  onScreen.subject = {
    kind,
    key,
    number:
      onScreen.subject && onScreen.subject.kind === kind && onScreen.subject.key === key
        ? onScreen.subject.number
        : null,
  };
  const turn = ++subjectTurn;
  // A request that failed says nothing about the subject: what is on screen stays (a first load says that it did
  // not load; the banner says how), and the page asks again for as long as it is the one shown.
  const failed = () => {
    if (!refresh)
      root.replaceChildren(
        el("div", { class: "empty" }, "This page did not load: the service did not answer. It is asked again shortly."),
      );
    setTimeout(() => {
      if (location.hash === hash && turn === subjectTurn) redraw();
    }, RETRY_MS);
  };
  // a failed load of the hosts leaves their card out: the banner says how, and the rest of the page is drawn
  const [subject, detail, hosts] = await Promise.all([
    load(`/subjects/${kind}/${encodeURIComponent(key)}`, true),
    kind === "dataset" ? load(`/catalog/datasets/${encodeURIComponent(key)}`, true) : null,
    kind === "dataset" ? load(`/datasets/${encodeURIComponent(key)}/hosts`) : null,
  ]);
  if (location.hash !== hash || turn !== subjectTurn) return; // the reader moved on, or a later load started, while this loaded
  if (subject === undefined || detail === undefined) return failed();
  if (keepTyping(root, redraw)) return; // someone typed while this loaded
  const about = detail ? datasetCards(detail) : [];
  const [links = null, ...cards] = about; // a dataset's links stand right under its name, its cards at the end
  const hostsNode = detail ? hostsCard(key, hosts, redraw) : null; // every dataset's, at every stage
  const again = !!detail && detail.row.state !== "unprepared"; // Start, or Start again: the same word before and after the click
  const gaps = (subject || detail?.row)?.gaps || [];
  if (!subject) {
    // nothing was ever asked of it on this page: the first Start creates it. One whose crops are saved all the same
    // stands at done: a round the timeline does not hold prepared it.
    const saved = detail?.row.state === "prepared";
    const fresh = {
      kind,
      key,
      stage: "new",
      status: "not started",
      revision: 0,
      actions: kind === "dataset" && !gaps.length ? ["go"] : [],
      again,
    };
    const missing =
      kind === "dataset"
        ? detail
          ? null
          : "No dataset with this id in the newest catalog or the registry."
        : "No such request.";
    root.replaceChildren(
      ...[
        el("h2", {}, key),
        links,
        missing
          ? null
          : flowRow(
              kind,
              lifecycle(S.meta.lines?.[kind], gaps.length ? "blocked" : detail?.row.stage || (saved ? "done" : "new"), [
                "new",
              ]),
            ),
        missing ? null : actionBar(fresh, redraw),
        saved
          ? el(
              "div",
              { class: "empty" },
              "Its crops were saved ",
              when(detail.dataset?.published_at),
              " by a round whose timeline is not kept here; a new round's will be.",
            )
          : null,
        gaps.length ? gapsNotice(gaps) : null,
        missing ? el("div", { class: "empty" }, missing) : null,
        ...cards,
        hostsNode,
      ].filter(Boolean),
    );
    return;
  }
  onScreen.subject.number = subject.number;
  subject.again = again;
  const [timeline, run] = await Promise.all([
    load(`/timeline/${kind}/${subject.number}`),
    api(`/run/${kind}/${subject.number}`).catch(() => null),
  ]);
  if (location.hash !== hash || turn !== subjectTurn) return;
  if (timeline === undefined) return failed();
  if (keepTyping(root, redraw)) return;
  const entries = timeline?.entries || [];
  const flow = lifecycle(
    S.meta.lines?.[kind],
    subject.stage,
    [...entries].reverse().map(e => e.stage),
    subject.phase === "working",
  );
  const more = subjectLinks(subject, entries),
    row = links || (more.length ? el("div", { class: "links" }) : null);
  if (row) row.append(...more);
  const parts = [el("h2", {}, subject.name || key), row, flowRow(kind, flow)].filter(Boolean);
  const needs = needsLine(subject, entries, entry => showEntry(log, entry));
  parts.push(needs);
  if (!needs || needs.entry !== entries.at(-1)) parts.push(latestLine(entries, () => log)); // never the same entry twice
  // "working" must be true: a round the registry calls in progress whose workflow is not running is said so
  if (subject.phase === "working" && run && run.status !== "RUNNING")
    parts.push(
      el(
        "div",
        { class: "notice" },
        `The registry says a round is in progress, but its workflow is ${(run.status || "not there").toLowerCase()}. Cancel the round to settle it.`,
      ),
    );
  parts.push(actionBar(subject, redraw), undelivered(subject, timeline?.actions || [], redraw));
  if (subject.shelved) parts.push(shelvedNotice(subject.shelved));
  if (gaps.length) parts.push(gapsNotice(gaps));
  if (subject.hosts?.length && hostsNode) parts.push(hostsNotice(hostsNode));
  parts.push(...cards, hostsNode);
  if (kind === "prep")
    parts.push(
      card(
        "Datasets of this request",
        "Each dataset the request names, with where its preparation stands.",
        pagedTable("request-datasets:" + key, {
          source: pageOf("/catalog/datasets", "rows", () => ({ request: subject.number })),
          sort: "dataset",
          empty: "This request names no dataset: one that selects by rule lists what it admitted in its timeline.",
          cols: [
            {
              key: "dataset",
              label: "dataset",
              cell: x => {
                const a = datasetLink(x.id);
                a.title = x.title || x.id;
                return a;
              },
            },
            { label: "issue", cell: x => ghIcon(S.meta.datasets_repo, x.issue) },
            {
              key: "state",
              label: "state",
              title: "Where its preparation stands. Hover a state for what it means.",
              cell: x => statePill(x.state),
            },
            { key: "stage", label: "stage", title: "The stage of its preparation round.", cell: x => x.stage || "" },
            { label: "reason", wrap: true, cell: x => x.reason || "" },
            { key: "updated", label: "updated", cell: x => when(x.updated_at) },
          ],
        }),
      ),
    );
  if (kind === "prep" && subject.data?.spec)
    parts.push(card("The request", "As it was filed.", el("pre", { class: "err" }, subject.data.spec)));
  const log = timelineCard(entries, null, timeline?.actions, timeline?.cases);
  parts.push(log);
  root.replaceChildren(...parts.filter(Boolean));
}
// The line at the top of a subject's page: what the newest of `entries` says, so that nobody scrolls to the
// timeline to see what is going on, and a link to that entry. `entries` are the ones the page's timeline shows,
// oldest first, so the entry is the first of the timeline (`timeline()`: its element), where it is whole. Null
// when there is nothing to say.
export function latestLine(entries, timeline) {
  const newest = entries.at(-1),
    said = gist(newest?.body);
  if (!said.text) return null;
  return el(
    "div",
    { class: "latest" },
    when(newest.at),
    " · ",
    ...mdInline(said.text),
    " ",
    el(
      "a",
      {
        href: location.hash,
        title: "Go to the timeline below, where this entry is the first.",
        onclick: event => {
          event.preventDefault();
          timeline().scrollIntoView({ behavior: "smooth" });
        },
      },
      said.cut ? "read it all" : "in the timeline",
    ),
  );
}
// why a subject needs a human: what it takes, when the repair agent gave up on it, else its stage's sentence
export const whyOf = subject =>
  subject.repair?.state === "gave-up" && subject.repair.needs ? subject.repair.needs : stageHelp(subject.stage);
// The first line under a subject's lifecycle while somebody has to act: what it takes from a person (`needs
// human`), or what the catalog has to take (`needs catalog`: the pull request with the fix of its record), and a
// link to the entry of the timeline that says it whole (`show(entry)` goes there). `.entry` is that entry. Null
// for any other status.
export function needsLine(subject, entries, show) {
  if (subject.status !== "needs human" && subject.status !== "needs catalog") return null;
  const gaveUp = subject.status === "needs human" && subject.repair?.state === "gave-up";
  const newest = test => [...entries].reverse().find(test);
  const entry =
    (gaveUp && newest(e => wordsOf(e).join(" ") === `repair ${subject.repair.id} needs`)) ||
    newest(e => e.stage === subject.stage) ||
    entries.at(-1);
  const pull = subject.data?.fix_pr,
    repo = S.meta.catalog_repo;
  const said =
    subject.status === "needs human"
      ? [el("b", {}, "Needs human: "), ...mdInline(whyOf(subject))]
      : [
          el("b", {}, "Waits for the catalog. "),
          ...(pull
            ? [
                "A fix of its record is ",
                repo
                  ? link(`https://github.com/${repo}/pull/${pull}`, `pull request #${pull}`)
                  : `pull request #${pull}`,
                " there. ",
              ]
            : []),
          "The dataset is started again once a catalog sync brings the corrected record; nothing has to be done here.",
        ];
  const line = el(
    "div",
    { class: "notice" },
    ...said,
    " ",
    entry
      ? el(
          "a",
          {
            href: location.hash,
            title: "Go to the entry of the timeline below that says this.",
            onclick: event => {
              event.preventDefault();
              show(entry);
            },
          },
          "in the timeline",
        )
      : null,
  );
  line.entry = entry;
  return line;
}

// ---- a timeline as rows: a stage pass is one row, and a round is one fold
// What an entry is, by the words of its marker (`<!-- mia-data: result <round> <stage> <n> -->`), its kind first.
// A request's stage entries say `prep` before theirs.
export const wordsOf = entry => {
  const words = (/^<!-- \S+ (.*) -->$/.exec(entry.marker || "")?.[1] || "").split(" ");
  return words[0] === "prep" ? words.slice(1) : words;
};
// what an action's entry says beyond who asked for what (`_action_entry` in `mia_buffers/api.py`)
const saysMore = ({ payload = {} }) =>
  !!(payload.note || payload.spec || payload.record || payload.records?.length || payload.plan_first);
// The rows of a timeline, oldest first, from its `entries` (oldest first) and the subject's `actions`. A stage
// pass is one row: its start (`stage <round> <stage> [n]`), its result (`result <round> <stage> <n>`) and, when
// the entry before its start is the action that started it, that action (`asked`) with the note of its resume
// (`before`: their entries). The row stands where its newest entry does. `next` is the stage the round went on
// to when the result names none. What the repair agent wrote about one of the subject's `cases` (`repair <case>
// …`) is one row too (`case`, `entries`), where the newest of it stands. Every other entry is a row of its own
// (`entries`: the one). An action waits for the start it leads to: one that ends a pass which another follows
// starts that one.
export function rowsOf(entries, actions = [], cases = []) {
  const asked = new Map(actions.map(action => [String(action.id), action])),
    repairs = new Map(cases.map(found => [String(found.id), { case: found, entries: [] }]));
  const rows = [],
    passes = new Map();
  let held = [];
  const flush = () => {
    rows.push(...held.map(entry => ({ entries: [entry] })));
    held = [];
  };
  for (const entry of entries) {
    const [kind, ...words] = wordsOf(entry);
    if (kind === "action" && asked.has(words[0])) {
      flush();
      held = [entry];
    } else if (kind === "resume" && held.length && wordsOf(held[0])[1] === words.at(-1)) held.push(entry);
    else if (kind === "stage" && words.length >= 2) {
      const [round, stage, pass = "1"] = words,
        last = rows.at(-1);
      if (last?.result && !last.result.stage && last.round === round) last.next = stage;
      const row = {
        round,
        stage,
        start: entry,
        before: held,
        asked: held.length ? asked.get(wordsOf(held[0])[1]) : null,
      };
      held = [];
      passes.set(`${round} ${stage} ${pass}`, row);
      rows.push(row);
    } else if (kind === "result" && passes.get(words.join(" ")) && !passes.get(words.join(" ")).result) {
      const row = passes.get(words.join(" "));
      if (entry.stage) flush(); // the subject rests there: no pass follows for a held action to start
      rows.splice(rows.indexOf(row), 1);
      rows.push(Object.assign(row, { result: entry }));
    } else if (kind === "repair" && repairs.has(words[0])) {
      const row = repairs.get(words[0]);
      flush();
      if (row.entries.length) rows.splice(rows.indexOf(row), 1);
      row.entries.push(entry);
      rows.push(row);
    } else {
      flush();
      rows.push({ entries: [entry] });
    }
  }
  flush();
  return rows;
}
// the entries of a row, oldest first
const entriesOf = row => row.entries || [...row.before, row.start, ...(row.result ? [row.result] : [])];
// The rounds of a timeline, oldest first: its rows in runs, a new run where a row names another round than the
// run it follows. A row that names none (an action, the repair agent's word) belongs to the round before it;
// `round` is null for what stands before the first.
export function roundsOf(rows) {
  const rounds = [];
  for (const row of rows) {
    const round = row.round || row.entries?.[0].round || null;
    if (!rounds.length || (round && round !== rounds.at(-1).round)) rounds.push({ round, rows: [] });
    rounds.at(-1).rows.push(row);
  }
  return rounds;
}
// how long something took, in the unit that fits
function took(from, to) {
  const seconds = Math.max(0, toEpoch(to) - toEpoch(from));
  const [value, unit] =
    seconds < 90
      ? [seconds, "s"]
      : seconds < 5400
        ? [seconds / 60, "min"]
        : seconds < 129600
          ? [seconds / 3600, "h"]
          : [seconds / 86400, "d"];
  return `${Math.round(value)} ${unit}`;
}
const folds = new Map(); // a round a person opened or closed stays so over the page's redraws: round -> open
// A subject's timeline as a card: what was asked and what each round did, the newest first. A round is a fold
// under one line that says how it ended, and only the newest starts open; a stage pass is one row (`rowsOf`),
// its start folded under its result, and a long result is its lead over a fold of the rest (`leadOf`). What the
// repair agent wrote about a case is one row that says the case as Overview does (`caseRows`), whole under a
// fold. `skips(entry)` (optional): the blocks of that entry to leave out, as `markdown` takes them. `actions`
// and `cases`: the subject's, which say who started a pass and what a case came to. `log.rows` maps an entry's
// `seq` to the row that shows it (`showEntry`).
export function timelineCard(entries, skips, actions, cases) {
  const log = el(
    "div",
    { class: "card" },
    el("h2", {}, "Timeline"),
    el(
      "div",
      { class: "sub" },
      "What was asked and what each round did, newest first: a round opens on a click. The issue on GitHub is a copy of this.",
    ),
  );
  log.rows = new Map();
  // entries are read oldest first, so a judge's findings get the pictures of the crops table before them, and shown
  // newest first; of the folds an entry wrote (crops tables, judges' findings) only the newest starts open
  const crops = {};
  const body = (entry, text = entry.body) => markdown(text, cropsOf(entry.body, crops), skips?.(entry));
  const mirrored = shown => (shown.every(entry => entry.mirrored_at) ? "" : " · not on GitHub yet");
  const drawn = row => {
    const shown = entriesOf(row);
    let node;
    if (row.case) {
      const [found] = caseRows([row.case]),
        // what it did to the subject: that it diagnosed or reported a defect says nothing without what it found
        did = found.did
          .filter(step => step.do !== "diagnose" && step.do !== "report_defect")
          .map(step => step.what)
          .join(", "),
        ended = found.did.find(step => step.do === "diagnose")?.result, // set when the diagnosis found nothing
        said = [
          foundOf(found) || (ended && `**Diagnosis:** ${ended}`),
          did && `**Did:** ${did}.`,
          found.needs && `**What it takes:** ${found.needs}`,
        ];
      node = el(
        "div",
        { class: "entry" },
        el(
          "div",
          { class: "at" },
          when(shown.at(-1).at),
          " · ",
          el("b", {}, "Repair agent"),
          ` · ${found.problem} · ${found.status}`,
          mirrored(shown),
        ),
        el("div", { class: "md" }, ...said.filter(Boolean).map(words => el("p", {}, ...mdInline(words)))),
        el("details", { class: "whole" }, el("summary", {}, "the whole case"), caseDetail(found)),
      );
    } else if (!row.start)
      node = el(
        "div",
        { class: "entry" },
        el("div", { class: "at" }, when(shown[0].at), mirrored(shown)),
        el("div", { class: "md" }, ...body(shown[0])),
      );
    else {
      const { start, result, asked } = row,
        ended = result && (result.stage || row.next),
        help = stageHelp(row.stage),
        stage = el("b", {}, row.stage),
        main = result || start,
        { lead, rest } = result ? leadOf(underHeading(result.body)) : { lead: underHeading(start.body), rest: "" },
        told = asked && !saysMore(asked), // the row's first line says all of the action's entry
        folded = [...row.before.slice(told ? 1 : 0), ...(result ? [start] : [])],
        blocks = folded.flatMap(entry => body(entry, underHeading(entry.body))); // oldest first, as `crops` is read
      node = el(
        "div",
        { class: "entry" },
        el(
          "div",
          { class: "at" },
          when((result || start).at), // the row stands where its newest entry does
          " · ",
          help ? tipOn(stage, [{ b: row.stage, t: help }]) : stage,
          asked ? ` (${asked.action} by ${asked.actor})` : "",
          result ? ` → ${ended ? ended + " " : ""}after ${took(start.at, result.at)}` : "",
          mirrored(shown),
        ),
        el("div", { class: "md" }, ...body(main, lead)),
        rest
          ? el("details", { class: "rest" }, el("summary", {}, "the rest of the result"), ...body(main, rest))
          : null,
        blocks.length ? el("details", { class: "started" }, el("summary", {}, "how it started"), ...blocks) : null,
      );
    }
    for (const entry of shown) log.rows.set(entry.seq, node);
    return node;
  };
  const rounds = roundsOf(rowsOf(entries, actions, cases)).map(({ round, rows }) => {
    const nodes = rows.map(drawn).reverse();
    if (!round) return nodes; // what stands before the first round is not folded
    // where the round left the subject (the stage of its newest entry that set one) and what its newest pass
    // said, without the stage's word when the pass leads with it
    const all = rows.flatMap(entriesOf),
      rested = [...all].reverse().find(entry => entry.stage),
      pass = [...rows].reverse().find(row => row.start),
      said = gist(leadOf(underHeading((pass?.result || pass?.start || rested)?.body)).lead, 140).text,
      lead = `**${rested?.stage}**: `;
    const fold = el(
      "details",
      { class: "round" },
      el(
        "summary",
        {
          onclick: () => folds.set(round, !fold.open), // a click toggles after this
        },
        when(all[0].at),
        ` · ${round}`,
        rested
          ? el(
              "span",
              { class: "said" },
              " · ",
              el("b", {}, rested.stage),
              " · ",
              ...mdInline(said.startsWith(lead) ? said.slice(lead.length) : said),
            )
          : null,
      ),
      ...nodes,
    );
    return [Object.assign(fold, { round })];
  });
  log.append(...rounds.reverse().flat());
  const own = [...log.querySelectorAll("details")];
  own
    .filter(fold => fold.round)
    .forEach((fold, n) => {
      fold.open = folds.get(fold.round) ?? n === 0;
    });
  own
    .filter(fold => !fold.getAttribute("class"))
    .forEach((fold, n) => {
      fold.open = n === 0;
    });
  if (!entries.length) log.append(el("div", { class: "empty" }, "Nothing yet."));
  return log;
}
// Go to the row of the timeline `log` that shows `entry`, opening its round when that is folded.
export function showEntry(log, entry) {
  const row = log.rows.get(entry.seq) || log;
  if (row.parentNode?.round) row.parentNode.open = true;
  row.scrollIntoView({ behavior: "smooth" });
}
export async function viewFind(text) {
  // the lookup box: an issue number, an issue URL, a record id or a buffer's name
  const root = $("subjectBody"),
    hash = location.hash;
  root.replaceChildren(el("div", { class: "empty" }, "looking…"));
  const found = (await load(`/lookup?q=${encodeURIComponent(text)}`))?.subjects || [];
  if (location.hash !== hash) return;
  if (found.length === 1) {
    location.replace(SUBJECT_HASH[found[0].kind](found[0].key));
    return;
  }
  const list = el("ul");
  for (const s of found)
    list.append(
      el(
        "li",
        {},
        `${s.kind} `,
        el("a", { href: SUBJECT_HASH[s.kind](s.key) }, s.name || s.key),
        ` · #${s.number} · ${s.stage}`,
      ),
    );
  // issue numbers repeat across the two repos, so a bare number can be a dataset and a buffer spec
  root.replaceChildren(
    el("h2", {}, `“${text}”`),
    found.length
      ? list
      : el(
          "div",
          { class: "empty" },
          "Nothing matches. Try an issue number (#234), a pasted issue URL, a record id or a buffer's name.",
        ),
  );
}
