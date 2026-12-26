// A buffer's page: its name and state, the version shown, the strip of its five steps, the step being shown, and
// its timeline.
import { editable, ownButtons, STEP_TITLES, STEPS, stepOf, stepToShow, stripOf, versionReach } from "./steps.js";
import {
  $,
  card,
  datasetLink,
  el,
  fmtBytes,
  folderLink,
  ghIcon,
  helpLink,
  num,
  pill,
  plural,
  stagePill,
  statePill,
  SUBJECT_HASH,
  tipOn,
  when,
} from "./dom.js";
import { cropsLine } from "./spec.js";
import { api, banner, JSON_HEADERS, load, newKey, S } from "./api.js";
import { pagedTable, pageOf } from "./table.js";
import { cropsOf, markdown } from "./markdown.js";
import { actionBar, askHosts, askSure, BUTTON_HELP, onScreen, sendAction, undelivered } from "./actions.js";
import { poolTable, stateOf } from "./buffers.js";
import { chosenBox, datasetCols } from "./datasets.js";
import { peekPanel } from "./peek.js";
import {
  baseRevision,
  changed,
  definition,
  emptyPool,
  ensureDefinition,
  forgetNew,
  keepAsNew,
  planErrors,
  problem,
  setLocked,
  setOnDesign,
  showDesigner,
  startOver,
  unsavedFor,
} from "./designer.js";
import { latestLine, shelvedNotice, timelineCard } from "./subjects.js";
import { loadPoolHosts, poolHosts } from "./hosts.js";

let turn = 0; // the newest load of the page: one that started earlier never paints over it

// What the page shows of the buffer's versions, set by each load: the version steps 3 to 5 are about, whether the
// buffer's stage is about it (`live`: only then do those steps carry the round's buttons), the furthest step that
// version opens (`far`; undefined: the stage's) and the version the address names, which every step's address keeps.
const shown = { version: null, live: false, far: undefined, named: null };
// The id of the newest round a timeline names.
const newestRound = entries => [...entries].reverse().find(entry => entry.round)?.round;
// Which version a buffer's page shows. `versions`: the buffer's, newest first. `named`: the id the address names,
// if any. `round`: the newest round of the timeline. Named none, it is the version the stage is about (a round in
// progress, else the one being served), then the one being served, then the newest.
export function versionShown(subject, versions, named, round) {
  const at = stepOf(subject.stage),
    liveId = at === "prepare" ? null : at === "serve" ? subject.serving : round,
    pick = id => (id ? versions.find(version => version.id === id) : null),
    version = pick(named) || pick(liveId) || pick(subject.serving) || versions[0] || null,
    live = !!version && version.id === liveId;
  return {
    version,
    live,
    far: !version || live ? undefined : versionReach(stateOf(version), !!version.config),
    named: version && version.id === named ? named : null,
  };
}
// The address of a version of a buffer: the buffer's page with that version shown.
const versionHash = (subject, id) => `${SUBJECT_HASH.buffer(subject.key)}/${encodeURIComponent(id)}`;
// The address of a step: of a saved buffer under its key and the version the address names, of one that is not
// saved yet under New buffer.
const stepHash = (subject, step) =>
  subject
    ? `${shown.named ? versionHash(subject, shown.named) : SUBJECT_HASH.buffer(subject.key)}/${step}`
    : `#buffers/new/${step}`;
const goTo = (subject, step) => {
  location.hash = stepHash(subject, step);
};
// Why a saved buffer's definition cannot change now, or null when it can (one that is not saved always can).
function lockReason(subject) {
  if (editable(subject)) return null;
  if (subject.shelved) return "This buffer is shelved: unshelve it, under Actions, to change it.";
  if (stepOf(subject.stage) === "serve") return "This buffer is serving, so its definition is fixed.";
  return "A round is in progress: the definition cannot change until the round ends or is cancelled.";
}
// Going on from step 1: a buffer that is not saved is saved, a changed one is edited, and then `step`
// opens. A refusal stays on the step, with what was entered.
async function leave(subject, step, button) {
  if (button) button.disabled = true;
  let saved = subject;
  try {
    if (!subject) {
      const out = await api("/specs", {
        method: "POST",
        headers: JSON_HEADERS,
        body: JSON.stringify({ spec: definition() }),
      });
      forgetNew();
      saved = out.subject;
    } else if (changed() && !lockReason(subject)) {
      // the revision the change was made at: an edit over someone else's newer one is refused
      const edit = { action: "edit", spec: definition(), revision: baseRevision(), key: newKey() };
      await api(`/specs/${encodeURIComponent(subject.key)}/actions`, {
        method: "POST",
        headers: JSON_HEADERS,
        body: JSON.stringify(edit),
      });
    }
  } catch (e) {
    banner(
      e.status === 422
        ? `The definition was refused: ${e.message}`
        : e.status === 409
          ? `Not saved. ${e.message}`
          : `Not saved (${e.status || "network error"}): ${e.message}`,
    );
    if (button) button.disabled = false;
    return;
  }
  goTo(saved, step);
}

// The menu under Actions…: Clone, which asks nothing of the service, then the actions the buffer accepts now.
function menu(subject, redraw, skip) {
  const bar = actionBar(subject, redraw, skip);
  bar.prepend(
    el(
      "button",
      {
        type: "button",
        class: "btn",
        title: BUTTON_HELP.clone,
        onclick: async () => {
          await ensureDefinition(subject);
          keepAsNew();
          location.hash = "#buffers/new";
        },
      },
      "Clone",
    ),
  );
  return bar;
}

// ---- the heading: the name, the version shown, its links, and what can be asked of it that is not a step
// A version as a list names it: its id, its state, and when it came to that state.
const versionLine = version => [
  "Version: ",
  el("span", { class: "mono" }, version.id),
  ...(version.latest_event
    ? [statePill(stateOf(version)), when(version.latest_event.at)]
    : [el("span", { class: "small" }, "no events")]),
];
// The buffer's versions, newest first, as a menu that says which one is shown: picking one shows it.
const versionMenu = (subject, versions) =>
  el(
    "details",
    { class: "more versions" },
    el("summary", { class: "btn", title: BUTTON_HELP.versions }, ...versionLine(shown.version), "▾"),
    el(
      "div",
      { class: "actions" },
      ...versions.map(version =>
        el(
          "a",
          { href: versionHash(subject, version.id), "aria-current": version === shown.version ? "true" : null },
          ...versionLine(version),
        ),
      ),
    ),
  );
function head(subject, versions, redraw, skip) {
  const name = subject ? subject.name || subject.key : "New buffer";
  const parts = [
    el(
      "div",
      { class: "viewhead" },
      // the state beside the name is the buffer's own only while it has no version: the menu says a version's
      el("h2", {}, name, " ", !subject ? pill("not saved", "") : shown.version ? null : stagePill(subject.stage)),
      subject
        ? el(
            "div",
            { class: "headright" },
            shown.version ? versionMenu(subject, versions) : null,
            el(
              "details",
              { class: "more" },
              el("summary", { class: "btn", title: BUTTON_HELP.more }, "Actions…"),
              menu(subject, redraw, skip),
            ),
          )
        : null,
    ),
    subject
      ? el(
          "div",
          { class: "links" },
          // a name is a label and may repeat: the key is what tells two buffers apart
          subject.name && subject.name !== subject.key ? el("span", { class: "mono" }, subject.key) : null,
          subject.issue ? ghIcon(S.meta.buffers_repo, subject.issue, true) || `#${subject.issue}` : null,
          shown.version
            ? el(
                "a",
                { href: "#buffers/" + encodeURIComponent(shown.version.id), title: BUTTON_HELP.versionDetails },
                "version details",
              )
            : null,
        )
      : null,
  ];
  $("bufferHead").replaceChildren(...parts.filter(Boolean)); // a null would be printed as "null"
}

// ---- the strip: the step shown, the steps that can be opened, the steps not reached
function strip(subject, step) {
  $("bufferSteps").replaceChildren(
    ...stripOf(subject?.stage, step, shown.far).map(item =>
      el(
        "li",
        { class: item.state, "aria-current": item.state === "here" ? "step" : null },
        item.state === "done"
          ? el(
              "a",
              {
                href: stepHash(subject, item.step),
                // leaving step 1 for a later one saves a changed definition first
                onclick: e => {
                  if (item.step === "define" || !subject || !changed() || lockReason(subject)) return;
                  e.preventDefault();
                  leave(subject, item.step);
                },
              },
              STEP_TITLES[item.step],
            )
          : STEP_TITLES[item.step],
      ),
    ),
  );
}

// ---- what a person should know before the step: the newest entry, a round that is not running, a hold
function notes(subject, entries, run, actions, redraw) {
  const parts = [latestLine(shownEntries(entries), () => $("bufferTimeline"))];
  // "working" must be true: a round the registry calls in progress whose workflow is not running is said so
  if (subject.phase === "working" && run && run.status !== "RUNNING")
    parts.push(
      el(
        "div",
        { class: "notice" },
        `The registry says a round is in progress, but its workflow is ${(run.status || "not there").toLowerCase()}. Cancel the round (under Actions) to settle it.`,
      ),
    );
  parts.push(undelivered(subject, actions, redraw));
  if (subject.shelved) parts.push(shelvedNotice(subject.shelved));
  $("bufferNotes").replaceChildren(...parts.filter(Boolean));
}

// ---- the version shown and its datasets
// the folder of a version's staged pyramids (jobspec.levels_key), or null when its config does not say: a version
// with a size keeps a folder per crop size, and each dataset's row links its own
const levelsKeyOf = version => {
  const cfg = version?.config || {};
  if (Object.keys(cfg.size || {}).length) return null;
  return cfg.patch && cfg.levels?.length ? `p${cfg.patch}-l${cfg.levels.join("-")}` : null;
};
const boardOf = async version =>
  version ? (await load(`/buffers/${encodeURIComponent(version.id)}/datasets`, true))?.datasets || [] : [];
// a dataset whose files a person copies in by hand: the round waits until it is told they are in place
const droppedNotices = (subject, board, redraw) =>
  !subject.actions.includes("dropped")
    ? []
    : board
        .filter(d => d.status === "waiting-drop")
        .map(d =>
          el(
            "div",
            { class: "notice" },
            el("b", {}, d.record),
            " waits for its files to be copied into its incoming/ folder. ",
            el(
              "button",
              {
                type: "button",
                class: "btn",
                title: BUTTON_HELP.dropped,
                disabled: !!subject.asked,
                onclick: e => {
                  e.target.disabled = true;
                  sendAction(subject, { action: "dropped", record: d.record, key: newKey() }, redraw);
                },
              },
              "Files are in place",
            ),
          ),
        );
// ---- step 5's datasets: what the version serves and what a person took out of it. The checked can be revoked:
// the box of what can be done with them shows only while something is checked.
const picked = { key: null, chosen: new Set() }; // the checks of the version shown: they outlast the page's redraws
function includedCard(subject, version, redraw) {
  if (picked.key !== version.id) Object.assign(picked, { key: version.id, chosen: new Set() });
  const chosen = picked.chosen,
    levelsKey = levelsKeyOf(version),
    count = el("b");
  const revoke = el(
    "button",
    {
      type: "button",
      class: "btn danger",
      title: BUTTON_HELP.revokeTicked,
      disabled: !!subject.asked,
      onclick: e => {
        const text = `Revoke the ${plural(chosen.size, "checked dataset")}? Their staged pyramids are quarantined. All versions sharing them lose those samples and may stop serving. Nothing is deleted.`;
        askSure({ text, word: "Revoke", help: BUTTON_HELP.revokeTicked }, () => {
          e.target.disabled = true;
          const records = [...chosen];
          chosen.clear();
          sendAction(subject, { action: "revoke", records, key: newKey() }, redraw);
        });
      },
    },
    "Revoke",
  );
  const box = el("span", { class: "chosen", hidden: true }, count, revoke);
  const show = () => {
    box.hidden = !chosen.size;
    count.textContent = `${plural(chosen.size, "dataset")} selected`;
  };
  show();
  return card(
    "Included datasets",
    "The datasets this version serves, and those a person revoked from it. Check any that are included to revoke them: their volumes are unregistered and their staged pyramids quarantined.",
    helpLink("#docs/guide/choose-the-action-at-the-right-scope", "How far does a revoke reach?"),
    el("div", { class: "actions" }, box),
    pagedTable("buffer-included:" + version.id, {
      source: pageOf(`/buffers/${encodeURIComponent(version.id)}/datasets`, "datasets", () => ({ included: 1 })),
      sort: "dataset",
      empty: "No dataset is being served.",
      select:
        shown.live && subject.actions.includes("revoke")
          ? { chosen, id: x => x.record, onchange: show, can: x => x.status === "servable" }
          : null,
      cols: [
        { key: "dataset", label: "dataset", cell: x => datasetLink(x.record) },
        {
          key: "status",
          label: "state",
          title: "included: this version serves it. revoked: a person withdrew it from this version.",
          cell: x =>
            x.revoked
              ? tipOn(el("span", { class: "pill warn" }, "revoked"), [{ t: x.reason || "revoked from this version" }])
              : x.status === "servable"
                ? pill("included", "pool")
                : statePill(x.status),
        },
        {
          label: "stage dir",
          title: "Opens the staged pyramids this version draws from.",
          cell: x => folderLink(S.meta.roots?.staged_root, x.staged || (levelsKey && `${levelsKey}/${x.record}`)),
        },
        {
          key: "bytes",
          label: "size",
          num: true,
          title: "Its size upstream, as the catalog record gives it.",
          cell: x => (x.bytes ? fmtBytes(x.bytes) : ""),
        },
        {
          key: "raw",
          label: "raw cache",
          num: true,
          title: "What its raw cache holds on disk now: the files a reader took whole.",
          cell: x => (x.raw_bytes ? fmtBytes(x.raw_bytes) : ""),
        },
        {
          key: "staged",
          label: "staged",
          num: true,
          title: "The size of its staged pyramids on disk.",
          cell: x => (x.staged_bytes ? fmtBytes(x.staged_bytes) : ""),
        },
        {
          label: "splits",
          title: "The crops the plan gave it, per split.",
          cell: x =>
            Object.entries(x.planned || {})
              .map(([split, crops]) => `${split} ${num(crops)}`)
              .join(" / "),
        },
        {
          label: "notes",
          title: "What the planner remarked about the dataset.",
          wrap: true,
          cell: x => (x.notes || []).join("; "),
        },
      ],
    }),
  );
}
// ---- the steps. Each draws its pane; `wanted()` tells a step that loaded something whether it is still the one to draw.
// the footer of a step: on the left the way back, on the right a line on where things stand and the way forward.
// `bar`: where it is drawn; a step whose pane ends in a long table gives one of its own, above that table.
function foot(back, hint, forward, bar = $("bufferFoot")) {
  bar.replaceChildren(
    back || el("span"),
    el("div", { class: "right" }, hint ? el("span", { class: "small" }, hint) : null, forward),
  );
  if (bar.classList.contains("above")) return;
  // the bar at the window's lower edge brings up no tooltip: one would lie over its buttons. What a button does
  // stays its description for a screen reader
  for (const node of bar.querySelectorAll("[title]")) {
    node.setAttribute("aria-description", node.title);
    node.removeAttribute("title");
  }
}
const savedHint = subject =>
  lockReason(subject) ||
  problem() ||
  (!subject
    ? "Saving creates the buffer and runs nothing; the next step prepares its datasets."
    : changed()
      ? "Changed: it is saved when you go on."
      : "Saved.");
function defineFoot(subject) {
  const saves = !subject || (changed() && !lockReason(subject));
  foot(
    subject
      ? null
      : el(
          "button",
          { type: "button", class: "btn", title: BUTTON_HELP.startOver, onclick: () => startOver() },
          "Start over",
        ),
    savedHint(subject),
    el(
      "button",
      {
        type: "button",
        class: "btn primary",
        ...(!subject
          ? { title: BUTTON_HELP.save }
          : saves
            ? { title: BUTTON_HELP.saveChanges }
            : { title: BUTTON_HELP.nextPrepare }),
        disabled: !!problem(),
        onclick: e => leave(subject, "prepare", e.target),
      },
      !subject ? "Save buffer and continue" : saves ? "Save changes and continue" : "Next: prepare",
    ),
  );
}
// Step 1 is the definition and its plan: it makes sure the controls hold this buffer's definition, says whether
// it can change, and draws the footer again whenever it or its plan changes.
async function defineStep(_pane, subject, _redraw, wanted) {
  await ensureDefinition(subject);
  if (!wanted()) return;
  setLocked(!!lockReason(subject));
  setOnDesign(() => {
    if (wanted()) defineFoot(subject);
  });
  showDesigner();
  defineFoot(subject);
}
// What follows the action of a step's own button, which moves the buffer's stage: the address names the buffer
// alone from then on, so the page shows the step of the stage and goes on to the next one when the stage does.
export const onward = subject => () => {
  history.replaceState(null, "", SUBJECT_HASH.buffer(subject.key));
  viewFlow(subject.key, [], true);
};
// The go that plans a buffer. It always stops at its plan: the Run there starts the jobs.
function planRound(subject) {
  const go = { action: "go", plan_first: true, revision: subject.revision, key: newKey() };
  sendAction(subject, go, onward(subject));
}
// On a step the buffer has passed: the way on is the furthest step of the version shown, which is the step of
// the buffer's stage when the stage is about that version.
function nextLink(subject) {
  const far = shown.far || stepOf(subject.stage);
  return el(
    "a",
    { class: "btn primary", title: BUTTON_HELP.nextStep, href: stepHash(subject, far) },
    `Next: ${STEP_TITLES[far].toLowerCase()}`,
  );
}
const backLink = (subject, step) =>
  el("a", { class: "btn", title: BUTTON_HELP.backStep, href: stepHash(subject, step) }, `← ${STEP_TITLES[step]}`);
// The way back from a round in progress: it asks, then cancels the round, and the buffer rests where it can change.
const cancelBack = (subject, redraw) =>
  el(
    "button",
    {
      type: "button",
      class: "btn",
      title: BUTTON_HELP.back,
      disabled: !subject.actions.includes("cancel") || !!subject.asked,
      onclick: e => {
        const text =
          "Go back to change the buffer? The round in progress is cancelled: its cluster jobs are killed and the work so far is not kept.";
        askSure({ text, word: "Cancel the round", help: BUTTON_HELP.back, stay: "Keep the round" }, () => {
          e.target.disabled = true;
          sendAction(subject, { action: "cancel", key: newKey() }, redraw);
        });
      },
    },
    "← Change the buffer (cancels this round)",
  );
const approval = subject => ({ action: "approve", revision: subject.revision, key: newKey() });

// ---- step 2: the datasets that fit, listed and checked as on the Datasets list, the requests this buffer filed,
// and the way on.
// The buffer waits here for as long as the person likes; the way on takes what is prepared at that moment.
const ticked = { key: null, chosen: new Set() }; // the checks of the buffer shown: they outlast the page's redraws
// Why the planner would refuse this plan (`plan`: what POST /plan answered), or null when a round of it would run.
function planRefusal(plan) {
  const errors = planErrors(plan);
  return errors.length ? "the plan has errors: " + errors.join("; ") : emptyPool(plan);
}
// `plan`: the plan of the definition as the step last read it; null while it is being read.
function prepareFoot(subject, plan) {
  const prepared = plan?.summary?.prepared || 0,
    resting = stepOf(subject.stage) === "prepare";
  const blocker = !plan
    ? "planning…"
    : !subject.actions.includes("go")
      ? lockReason(subject) || "Nothing can be planned at this stage."
      : planRefusal(plan);
  foot(
    el(
      "button",
      { type: "button", class: "btn", title: BUTTON_HELP.toDefinition, onclick: () => goTo(subject, "define") },
      "← Definition",
    ),
    resting ? blocker || "You can come back and prepare more later." : null,
    resting
      ? el(
          "button",
          {
            type: "button",
            class: "btn primary",
            title: BUTTON_HELP.plan,
            disabled: !!blocker || !!subject.asked,
            onclick: e => {
              e.target.disabled = true;
              planRound(subject);
            },
          },
          subject.asked?.action === "go"
            ? "Planning…"
            : `Continue with ${num(prepared)} prepared ${prepared === 1 ? "dataset" : "datasets"}`,
        )
      : nextLink(subject),
  );
}
// What step 2 lists of the datasets that fit: all of them, or those at one point of their preparation. The choice
// lasts the session.
const PREPARATIONS = [
  ["", "All", "List every dataset that fits."],
  [
    "unprepared",
    "Unprepared",
    "List only the datasets that are neither prepared nor being prepared: never started, stopped, shelved or revoked.",
  ],
  ["in-progress", "Being prepared", "List only the datasets whose preparation is under way."],
  ["prepared", "Prepared", "List only the prepared datasets."],
];
let preparation = "";
const ASK = 200; // the most rows one page of a list may ask for (mia_buffers.explore.PAGE_LIMIT)
// The id of every dataset that fits the definition `spec` and is unprepared, whatever the table lists: the plan is
// asked for them a page at a time.
export async function unpreparedIds(spec) {
  const ids = [];
  for (let total = 1; ids.length < total; ) {
    const page = { limit: ASK, offset: ids.length, sort: "dataset", preparation: "unprepared" };
    const out = await api("/plan", { method: "POST", headers: JSON_HEADERS, body: JSON.stringify({ spec, page }) });
    if (!out.rows.length) break; // the list shrank while it was read
    total = out.total;
    ids.push(...out.rows.map(row => row.id));
  }
  return ids;
}
function prepareStep(pane, subject, redraw, wanted) {
  if (ticked.key !== subject.key) Object.assign(ticked, { key: subject.key, chosen: new Set() });
  const chosen = ticked.chosen;
  const counts = el("p", {}, "planning…"),
    bar = el("i");
  const { box, show } = chosenBox(chosen, redraw, subject.number);
  const checkAll = el(
    "button",
    {
      type: "button",
      class: "btn",
      title: BUTTON_HELP.checkUnprepared,
      disabled: true,
      onclick: async () => {
        checkAll.disabled = true;
        try {
          for (const id of await unpreparedIds(subject.data.spec)) chosen.add(id);
        } catch (e) {
          banner(`The unprepared datasets were not read (${e.status || "network error"}): ${e.message}`);
        }
        table.reload();
      },
    },
    "Check all unprepared",
  );
  box.append(
    el(
      "button",
      {
        type: "button",
        class: "btn",
        title: BUTTON_HELP.uncheckAll,
        onclick: () => {
          chosen.clear();
          table.reload();
        },
      },
      "Uncheck all",
    ),
  );
  const fitting = async state => {
    // the plan of the stored definition, which is what a round runs, narrowed to the datasets that fit; its
    // summary is over the whole plan
    let out = null;
    const page = {
      limit: state.limit,
      offset: state.offset,
      dir: state.dir,
      q: state.q,
      ...(state.sort ? { sort: state.sort } : {}),
      ...(preparation ? { preparation } : {}),
    };
    try {
      out = await api("/plan", {
        method: "POST",
        headers: JSON_HEADERS,
        body: JSON.stringify({ spec: subject.data.spec, page }),
      });
    } catch (e) {
      banner(`The plan of this definition failed (${e.status || "network error"}): ${e.message}`);
    }
    return { rows: out?.rows || [], total: out?.total || 0, out };
  };
  const seen = page => {
    const m = page.out?.summary;
    if (m) {
      const crops = cropsLine(page.out);
      counts.replaceChildren(
        el("b", {}, `${num(m.prepared || 0)} of ${num(m.fitting || 0)}`),
        ` datasets that fit are prepared; ${num(m.in_progress || 0)} are being prepared now.`,
        crops ? ` Crops: ${crops}.` : "",
      );
      bar.style.width = `${m.fitting ? (100 * (m.prepared || 0)) / m.fitting : 0}%`;
      checkAll.textContent = `Check all ${num(m.unprepared || 0)} unprepared`;
      checkAll.disabled = !m.unprepared;
    }
    show();
    if (wanted() && page.out) prepareFoot(subject, page.out);
  };
  const toggles = el(
    "div",
    { class: "toggles", role: "group", "aria-label": "Show" },
    ...PREPARATIONS.map(([value, word, title]) =>
      el(
        "button",
        {
          type: "button",
          class: "btn",
          "aria-pressed": String(value === preparation),
          "data-value": value,
          title,
          onclick: () => {
            preparation = value;
            for (const button of toggles.children)
              button.setAttribute("aria-pressed", String(button.dataset.value === value));
            table.reload(true);
          },
        },
        word,
      ),
    ),
  );
  const table = pagedTable("to-prepare:" + subject.key, {
    source: fitting,
    onPage: seen,
    sort: "state",
    search: "search id, title, modality, licence",
    tools: [toggles],
    empty: () => (preparation ? "No dataset that fits stands there." : "No dataset fits this definition."),
    select: { chosen, id: x => x.id, onchange: show },
    cols: datasetCols(),
  });
  pane.replaceChildren(
    unsavedFor(subject.key)
      ? el(
          "div",
          { class: "notice" },
          "Step 1 holds a change of this buffer that is not saved. What is shown here, and what Continue plans, is the saved definition. ",
          el("a", { href: stepHash(subject, "define") }, "Go to the change"),
        )
      : "",
    counts,
    el("div", { class: "progress" }, bar),
    card(
      "Datasets that fit",
      "Every dataset that fits this definition. Check any of them, or all the unprepared at once. Resume prepares the checked in one request, filed for this buffer, and leaves a prepared one as it is; Restart runs each from scratch. The buffer waits here meanwhile.",
      helpLink("#docs/guide/stopped", "Should I resume or restart?"),
      el("div", { class: "actions" }, checkAll, box),
      table,
    ),
    card(
      "Preparation requests",
      "The preparation requests filed from this step, newest first. Open one for its datasets.",
      pagedTable("buffer-requests:" + subject.key, {
        source: pageOf("/subjects/prep", "subjects", () => ({ buffer: subject.number })),
        sort: "updated",
        dir: "desc",
        search: false,
        empty: "This buffer has asked for no preparation yet.",
        cols: [
          { key: "key", label: "request", cell: x => el("a", { href: SUBJECT_HASH.prep(x.key) }, x.key) },
          { key: "status", label: "stage", cell: x => stagePill(x.stage) },
          { key: "updated", label: "changed", cell: x => when(x.updated) },
          { label: "", wrap: true, cell: x => actionBar(x, redraw) },
        ],
      }),
    ),
  );
  show();
  prepareFoot(subject, null);
}
// An entry's kind is the first word of its marker.
const entryKind = entry => /^<!-- \S+ (\S+)/.exec(entry.marker || "")?.[1];
// The plan of a round (`round`: its id; none: the newest round), whose every stage write names it: the newest
// plan entry of that round, and none when it has not planned (an earlier round's plan is not this round's).
export const roundPlan = (entries, round = newestRound(entries)) =>
  [...entries].reverse().find(entry => entry.round === round && entryKind(entry) === "plan");

// ---- step 3: the plan as the round wrote it, and the Run that starts the jobs
function planStep(pane, subject, redraw, _wanted, entries) {
  const here = shown.live && stepOf(subject.stage) === "plan",
    planning = here && subject.stage === "planning";
  const plan = planning ? null : roundPlan(entries, shown.version?.id);
  // the hosts of the plan a round waits at for its approve, filled in once the service answered
  const hosts = here && subject.stage === "plan-review" ? el("div", { class: "empty" }, "loading…") : null;
  if (hosts) loadPoolHosts({ spec: subject.key }).then(answer => hosts.replaceChildren(poolHosts(answer)));
  pane.replaceChildren(
    planning
      ? el(
          "div",
          { class: "notice" },
          "The definition is being resolved against the catalog and the prepared datasets. The plan appears here when it is ready.",
        )
      : plan
        ? card(
            "The plan",
            "As the version's round wrote it: the datasets in this version, their weights and crops.",
            helpLink("#docs/guide/check-plan", "How to check this plan"),
            el("div", { class: "md" }, ...markdown(plan.body, cropsOf(plan.body, {}))),
          )
        : el("div", { class: "empty" }, "This version's plan is not in the timeline."),
    hosts
      ? card(
          "Hosts",
          "The hosts the plan's datasets are read from, the least reliable first. It informs: the plan leaves no dataset out for its host.",
          helpLink("#docs/guide/hosts", "Which hosts should I approve?"),
          hosts,
        )
      : "",
  );
  let checking = false; // a click while the host check or its dialog is open starts nothing
  foot(
    here ? cancelBack(subject, redraw) : backLink(subject, "prepare"),
    here ? (planning ? "Planning…" : "Nothing is staged until you press Run.") : null,
    here
      ? el(
          "button",
          {
            type: "button",
            class: "btn primary",
            title: BUTTON_HELP.run,
            disabled: subject.stage !== "plan-review" || !!subject.asked,
            onclick: e => {
              if (checking) return;
              checking = true;
              askHosts({ spec: subject.key }, (hosts, approveFor) => {
                e.target.disabled = true;
                const run = {
                  ...approval(subject),
                  ...(hosts.length ? { approve_hosts: hosts, approve_for: approveFor } : {}),
                };
                sendAction(subject, run, onward(subject));
              }).finally(() => {
                checking = false;
              });
            },
          },
          subject.asked?.action === "approve" ? "Starting…" : "Run: stage",
        )
      : shown.far === "plan"
        ? null
        : nextLink(subject),
  );
}
// ---- step 4: the datasets of this version as they are staged, then the approve that serves it
// What a dataset that is not on disk does, by its status on the board and in the order a round passes them.
const DOING = {
  staging: "being staged",
  pending: "waiting for their turn",
  "waiting-slot": "waiting for a slot on their host",
  "waiting-host": "waiting for a host that rests",
  "waiting-retry": "waiting for their next attempt",
  "waiting-lock": "waiting for a lock on the raw cache",
  blocked: "waiting for room in the raw cache",
  "waiting-drop": "waiting for their files",
  "waiting-dataset": "waiting for their dataset",
  failed: "failed",
  dropped: "left out",
};
// The datasets of a board that are not on disk, counted by what they do: with those on disk they add up to the
// board. `limits`: the jobs a round runs at once (`sourcing` of /meta), named where datasets wait for their turn.
export function restLine(board, limits) {
  const rest = board.filter(dataset => dataset.status !== "servable"),
    counts = {};
  for (const dataset of rest) counts[dataset.status] = (counts[dataset.status] || 0) + 1;
  const slots = limits?.parallel ? ` (${num(limits.parallel)} jobs at once in a round)` : "",
    parts = [...new Set([...Object.keys(DOING), ...Object.keys(counts)])]
      .filter(status => counts[status])
      .map(status => `${num(counts[status])} ${DOING[status] || status}${status === "pending" ? slots : ""}`);
  return rest.length ? ` ${parts.join(", ")}.` : "";
}
// At the staged gate a round may still have datasets to stage: enough of the sampling weight in play has
// finished, and the rest joins the version as it lands. In play is a dataset that waits for nothing outside the
// round; one that waits for a slot on a host is still to be staged, as one with a job is. One that waits for a
// host that rests or for its next attempt (`AGAIN`) is outside too, and is staged whatever the round does next.
const RUNNING = new Set(["staging", "pending", "waiting-slot"]),
  AGAIN = new Set(["waiting-host", "waiting-retry"]),
  OUTSIDE = new Set(["blocked", "waiting-lock", "waiting-drop", "waiting-dataset", ...AGAIN]);
const stillRunning = board => board.filter(dataset => RUNNING.has(dataset.status));
const weightOf = rows => rows.reduce((sum, dataset) => sum + (dataset.weight || 0), 0);
// `rows`' share of the board's weight in play as a percentage, or "" for a board whose plan gives no weights
const shareOf = (rows, board) => {
  const inPlay = weightOf(board.filter(dataset => !OUTSIDE.has(dataset.status)));
  return inPlay ? `${Math.round((100 * weightOf(rows)) / inPlay)}%` : "";
};
// What becomes of a version's sampling weight, in the order a round passes it: every dataset is in one part
const WEIGHT_PARTS = [
  ["is on disk", dataset => dataset.status === "servable"],
  ["failed", dataset => dataset.status === "failed"],
  ["was left out", dataset => dataset.status === "dropped"],
  ["is still to be staged", dataset => RUNNING.has(dataset.status)],
  [
    "waits for files, a lock or room in the raw cache",
    dataset => OUTSIDE.has(dataset.status) && !AGAIN.has(dataset.status),
  ],
  ["waits for a host that rests or for its next attempt", dataset => AGAIN.has(dataset.status)],
];
// What an approve at the gate serves: how the version's sampling weight is split (a few datasets may hold most
// of it, so the shares are not those of the counts before them), and how many datasets are still to be staged.
// A board whose plan gives no weights names the datasets alone.
export function gateLine(board) {
  const running = stillRunning(board).length,
    total = weightOf(board),
    parts = WEIGHT_PARTS.map(([what, has]) => [what, board.filter(has)])
      .filter(([, rows]) => rows.length)
      .map(([what, rows]) => `${Math.round((100 * weightOf(rows)) / total)}% ${what}`),
    one = running === 1;
  return (
    (total ? ` By sampling weight: ${parts.join(", ")}.` : "") +
    (running
      ? ` The ${plural(running, "dataset")} still to be staged ${one ? "joins" : "join"} the buffer as ${one ? "it lands" : "they land"}.`
      : " All staging jobs done.")
  );
}
// What the approve leaves to land, beside what it serves.
export const joinLater = board => {
  const running = stillRunning(board).length;
  return running ? ` ${plural(running, "dataset")} ${running === 1 ? "joins" : "join"} later.` : "";
};
// What a version that serves still lacks: how many datasets are still being staged, with their share of the weight
// in play. The step's table names them; when one landed is not stored, so the line says nothing of those on disk.
export function stagingLine(board) {
  const running = stillRunning(board),
    one = running.length === 1,
    share = shareOf(running, board);
  return running.length
    ? `${plural(running.length, "dataset")}${share ? ` with ${share} of the sampling weight in play` : ""} ` +
        `${one ? "is" : "are"} still being staged and ${one ? "joins" : "join"} this version as ` +
        `${one ? "it lands" : "they land"}. A validation or test list read before then is drawn without ` +
        `${one ? "it" : "them"}.`
    : "";
}
const stagingShown = { id: null, line: "" }; // the line of the last draw, so a redraw of the same version paints it at once
async function sourceStep(pane, subject, redraw, wanted) {
  const version = shown.version,
    board = await boardOf(version);
  if (!wanted()) return;
  const here = shown.live && stepOf(subject.stage) === "source",
    count = status => board.filter(d => d.status === status).length,
    onDisk = count("servable"),
    share = status => `${board.length ? (100 * count(status)) / board.length : 0}%`,
    bar = el("i"),
    failedBar = el("i", { class: "bad" }), // the failed datasets, after those on disk
    buttons = el("div", { class: "stepfoot above" }); // above the datasets, where a long table cannot hide them
  bar.style.width = share("servable");
  failedBar.style.width = share("failed");
  pane.replaceChildren(
    helpLink("#docs/guide/coverage", "How to assess coverage before approval"),
    el(
      "p",
      {},
      el("b", {}, `${num(onDisk)} of ${num(board.length)}`),
      " datasets of this version are on disk.",
      restLine(board, S.meta.sourcing),
      here && subject.stage === "staged" ? gateLine(board) : "",
    ),
    el("div", { class: "progress" }, bar, failedBar),
    ...(here ? droppedNotices(subject, board, redraw) : []),
    buttons,
    version
      ? card(
          "The datasets of this version",
          "One row per dataset of the plan: on disk (servable), staging, blocked by quota, waiting for its files, its host or its next attempt, or failed with the reason and its job.",
          poolTable(
            version.id,
            levelsKeyOf(version),
            // the round's own version: a failed dataset can be sent back to be staged again
            shown.live && subject.actions.includes("retry")
              ? row => sendAction(subject, { action: "retry", record: row.record, job: row.job, key: newKey() }, redraw)
              : null,
          ),
        )
      : el("div", { class: "empty" }, "Sourcing has not started."),
  );
  foot(
    here ? cancelBack(subject, redraw) : backLink(subject, "plan"),
    here
      ? subject.stage === "staged"
        ? "Approval serves what is on disk now." + joinLater(board)
        : `Sourcing: ${num(stillRunning(board).length)} datasets to go.`
      : null,
    here
      ? el(
          "button",
          {
            type: "button",
            class: "btn primary",
            title: BUTTON_HELP.serve,
            disabled: subject.stage !== "staged" || !!subject.asked,
            onclick: e => {
              e.target.disabled = true;
              sendAction(subject, approval(subject), onward(subject));
            },
          },
          subject.asked?.action === "approve" ? "Approving…" : "Approve and serve",
        )
      : shown.far === "source"
        ? null
        : nextLink(subject),
    buttons,
  );
}
// ---- step 5: a version that serves, by the id a training run names. The step opens only for such a version
// (`versionShown`): a newer round that is not approved yet leaves it serving, and so does a newer version.
function serveStep(pane, subject, redraw, wanted) {
  const version = shown.version,
    newer = version && subject.serving && subject.serving !== version.id ? subject.serving : null;
  const url = S.meta.service_url || location.origin,
    buttons = el("div", { class: "stepfoot above" }), // above the cards, where a long table cannot hide them
    staging = el("p", { class: "small" }, stagingShown.id === version?.id ? stagingShown.line : "");
  staging.hidden = !staging.textContent;
  if (version)
    boardOf(version).then(board => {
      Object.assign(stagingShown, { id: version.id, line: stagingLine(board) });
      if (!wanted()) return;
      staging.textContent = stagingShown.line;
      staging.hidden = !stagingShown.line;
    });
  const parts = [
    buttons,
    version
      ? card(
          "This version",
          "A training run names this id. The buffer's name is a label: nothing looks a buffer up by it.",
          el(
            "p",
            {},
            "id ",
            el("code", {}, version.id),
            " · ",
            el(
              "a",
              { href: "#buffers/" + encodeURIComponent(version.id) },
              "its events, datasets, volumes, consumers and usage",
            ),
          ),
          el(
            "p",
            { class: "small" },
            ...(version.consumers_seen
              ? ["A training run last drew from it ", when(version.consumers_seen), "."]
              : ["No training run has drawn from it yet."]),
            ...(newer
              ? [
                  " The buffer has a newer serving version: ",
                  el("a", { href: versionHash(subject, newer) }, el("span", { class: "mono" }, newer)),
                  ".",
                ]
              : []),
          ),
          staging,
          el(
            "pre",
            { class: "snippet" },
            `# pip install mia-buffers\nfrom mia_buffers.client import BufferDataset\ntrain = BufferDataset("${url}", buffer="${version.id}", split="train", n_samples=4000)`,
          ),
          el(
            "p",
            { class: "small" },
            "Run it where this service and the staged storage are reachable. Validation, batches and what a sample holds: the ",
            el("a", { href: "#docs/guide/6" }, "user guide"),
            ".",
          ),
          helpLink("#docs/guide/missing", "Troubleshoot missing samples or training errors"),
          peekPanel(version.id),
        )
      : null,
    version ? includedCard(subject, version, redraw) : null,
  ];
  pane.replaceChildren(...parts.filter(Boolean));
  foot(
    backLink(subject, "source"),
    "Serving.",
    shown.live && subject.actions.includes("go")
      ? el(
          "button",
          {
            type: "button",
            class: "btn",
            title: BUTTON_HELP.planAgain,
            disabled: !!subject.asked,
            onclick: e => {
              const text =
                "Plan a new version of this buffer? It is planned over the datasets that are prepared now. Existing versions can keep serving alongside the new one.";
              askSure({ text, word: "Plan a new version", help: BUTTON_HELP.planAgain, look: "btn primary" }, () => {
                e.target.disabled = true;
                e.target.textContent = "Planning…";
                planRound(subject);
              });
            },
          },
          subject.asked?.action === "go" ? "Planning…" : "Plan a new version",
        )
      : null,
    buttons,
  );
}
const STEP_VIEWS = {
  define: defineStep,
  prepare: prepareStep,
  plan: planStep,
  source: sourceStep,
  serve: serveStep,
};

// ---- the timeline of a buffer says what each round did and how many datasets it concerned, never which: the step
// above lists them. So an entry about one dataset is left out, the plan and the staged board lose their table, and
// a result its fold of jobs and its list of what is servable.
const DATASET_ROWS = {
  plan: new Set(["table"]),
  stage: new Set(["table"]),
  result: new Set(["table", "fold", "list"]),
};
export const shownEntries = entries => entries.filter(entry => entryKind(entry) !== "dataset");
export const bufferTimeline = (entries, actions, cases) =>
  timelineCard(shownEntries(entries), entry => DATASET_ROWS[entryKind(entry)], actions, cases);

function draw(subject, step, entries, run, actions, redraw, versions = [], cases = []) {
  head(subject, versions, redraw, ownButtons(subject?.stage)); // each has its own button on a step
  strip(subject, step);
  if (subject) notes(subject, entries, run, actions, redraw);
  else $("bufferNotes").replaceChildren();
  for (const pane of document.querySelectorAll('[data-view="buffer"] [data-step]'))
    pane.hidden = pane.dataset.step !== step;
  $("bufferFoot").replaceChildren();
  const drawn = turn; // a step that loads something paints only while this draw is the newest
  STEP_VIEWS[step](
    document.querySelector(`[data-view="buffer"] [data-step="${step}"]`),
    subject,
    redraw,
    () => drawn === turn,
    entries,
  );
  $("bufferTimeline").replaceChildren(...(subject ? [bufferTimeline(entries, actions, cases)] : [])); // under every step
}

// `key`: the buffer's, or null for one that is not saved yet. `rest`: what the address says after it, a version's
// id, a step, both in that order, or neither.
export async function viewFlow(key, rest = [], refresh) {
  const hash = location.hash,
    mine = ++turn,
    redraw = () => viewFlow(key, rest, true),
    named = rest.length && !STEPS.includes(rest[0]) ? rest[0] : null,
    asked = named ? rest[1] : rest[0];
  onScreen.redraw = redraw;
  if (!key) {
    onScreen.subject = null;
    Object.assign(shown, { version: null, live: false, far: undefined, named: null });
    return draw(null, stepToShow(null, asked), [], null, [], redraw);
  }
  // what the stream refetches: this buffer's changes
  const known = onScreen.subject?.kind === "buffer" && onScreen.subject.key === key ? onScreen.subject.number : null;
  onScreen.subject = { kind: "buffer", key, number: known };
  if (!refresh) $("bufferNotes").replaceChildren(el("div", { class: "empty" }, "loading…"));
  const subject = await load(`/subjects/buffer/${encodeURIComponent(key)}`, true);
  if (location.hash !== hash || mine !== turn) return; // the reader moved on, or a later load started
  if (subject === undefined) return; // the request failed (the banner says how): what is shown stays, the page's poll asks again
  if (!subject) {
    $("bufferHead").replaceChildren(el("h2", {}, key));
    $("bufferSteps").replaceChildren();
    $("bufferNotes").replaceChildren(el("div", { class: "empty" }, "No such buffer."));
    return;
  }
  onScreen.subject.number = subject.number;
  const [timeline, run, listed] = await Promise.all([
    load(`/timeline/buffer/${subject.number}`),
    api(`/run/buffer/${subject.number}`).catch(() => null),
    // ponytail: the 200 newest versions; page the menu when a buffer has more
    load(`/buffers?limit=200&spec=${subject.number}`),
  ]);
  if (location.hash !== hash || mine !== turn) return;
  const entries = timeline?.entries || [],
    versions = listed?.buffers || [];
  Object.assign(shown, versionShown(subject, versions, named, newestRound(entries)));
  // a buffer opens at the step of its stage; a version picked from the menu at the furthest step of its own
  const step = stepToShow(subject.stage, asked || (shown.named ? null : stepOf(subject.stage)), shown.far);
  draw(subject, step, entries, run, timeline?.actions || [], redraw, versions, timeline?.cases);
}
