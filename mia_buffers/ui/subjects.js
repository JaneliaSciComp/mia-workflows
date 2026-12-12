// A subject's page (a dataset or a request: its state, buttons and timeline; a buffer's is flow.js) and the lookup
// box's results.
import { $, card, datasetLink, el, flowRow, ghIcon, lifecycle, link, statePill, SUBJECT_HASH, when } from "./dom.js";
import { api, load, S } from "./api.js";
import { pagedTable, pageOf } from "./table.js";
import { cropsOf, gist, markdown, mdInline } from "./markdown.js";
import { actionBar, BUTTON_HELP, onScreen, undelivered } from "./actions.js";
import { datasetCards } from "./datasets.js";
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
  parts.push(latestLine(entries, () => log));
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
  const log = timelineCard(entries);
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
// A subject's timeline as a card: what was asked and what each round did, the newest entry first. `skips(entry)`
// (optional): the blocks of that entry to leave out, as `markdown` takes them.
export function timelineCard(entries, skips) {
  const log = el(
    "div",
    { class: "card" },
    el("h2", {}, "Timeline"),
    el(
      "div",
      { class: "sub" },
      "What was asked and what each round did, newest first. The issue on GitHub is a copy of this.",
    ),
  );
  // entries are read oldest first, so a judge's findings get the pictures of the crops table before them, and shown
  // newest first; of the folds (crops tables, judges' findings) only the newest starts open
  const crops = {};
  const shown = entries.map(e =>
    el(
      "div",
      { class: "entry" },
      el(
        "div",
        { class: "at" },
        when(e.at),
        e.round ? ` · ${e.round}` : "",
        e.mirrored_at ? "" : " · not on GitHub yet",
      ),
      el("div", { class: "md" }, ...markdown(e.body, cropsOf(e.body, crops), skips?.(e))),
    ),
  );
  log.append(...shown.reverse());
  log.querySelectorAll("details").forEach((fold, n) => {
    fold.open = n === 0;
  });
  if (!entries.length) log.append(el("div", { class: "empty" }, "Nothing yet."));
  return log;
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
