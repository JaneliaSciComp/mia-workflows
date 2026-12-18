// The shell: the Docs view, health, the stream, hash routing, the top bar, the theme and boot.
// The page holds no token. It reads with GETs (and with POST /plan and POST /hosts/missing, which write nothing)
// and asks for things through the action routes, which take none. All hosts and repos come from GET /meta.
import { $, el, hideTip, SUBJECT_HASH, SUBJECT_TAB, SUBJECT_VIEWS, toEpoch } from "./dom.js";
import { downLines, HttpError, load, S, send } from "./api.js";
import { onScreen } from "./actions.js";
import { bindControls } from "./designer.js";
import { viewBuffers } from "./buffers.js";
import { viewDatasetList } from "./datasets.js";
import { viewCache, viewDecisions, viewPreparation } from "./operations.js";
import { viewJob } from "./job.js";
import { viewFind, viewSubject } from "./subjects.js";
import { overviewHealth, overviewMinute, viewOverview } from "./overview.js";
import { viewFlow } from "./flow.js";
import { viewHosts } from "./hosts.js";

// ---- the Docs view
// Static: show one of the four documents and mark its sub-tab. A document is a file of the page (guide.html,
// architecture.html, admin.html, reference.html), read when first shown or searched. It is this package's own HTML, so it is parsed into nodes;
// nothing a job or a record wrote is ever shown this way. A guide's contents stand to the left of its text and stay
// there while the text scrolls, with the chapter on screen marked; the sub-tabs stay under the top bar.
const docsLoads = new Map();
function readDoc(article) {
  const doc = article.dataset.doc;
  if (!docsLoads.has(doc)) docsLoads.set(doc, loadDoc(doc, article));
  return docsLoads.get(doc);
}
async function viewDocs(arg) {
  const [name, chapter] = arg.split("/");
  const doc = ["architecture", "admin", "reference"].includes(name) ? name : "guide";
  const routeHash = location.hash;
  document.querySelectorAll("[data-doc]").forEach(a => {
    a.hidden = a.dataset.doc !== doc;
  });
  document.querySelectorAll("[data-doc-tab]").forEach(a => {
    if (a.dataset.docTab === doc) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  const article = document.querySelector(`[data-doc="${doc}"]`);
  await readDoc(article);
  if (location.hash === routeHash) {
    const target = chapter && ($(`chapter-${doc}-${chapter}`) || $(`${doc}-${chapter}`));
    if (target && article.contains(target)) target.scrollIntoView();
    else window.scrollTo(0, 0);
    markChapter();
  }
}
// The chapter on screen is the last one whose heading has passed under the top bar; at the foot of the page it is
// the last chapter, whose heading may never get that far. Its link in the guide's contents says so.
function markChapter() {
  const article = document.querySelector('[data-view="docs"]:not([hidden]) [data-doc]:not([hidden])');
  if (!article) return;
  const headings = [...article.querySelectorAll("h2[id]")];
  const line = document.querySelector(".docs .subtabs").getBoundingClientRect().bottom + 24;
  const atFoot = window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 2;
  const current = atFoot ? headings.at(-1) : headings.findLast(heading => heading.getBoundingClientRect().top <= line);
  for (const link of article.querySelectorAll(".contents ol > li > a")) {
    // #docs/<guide>/<n> is the chapter whose heading is chapter-<guide>-<n>
    const id = link.getAttribute("href").replace("#docs/", "chapter-").replace("/", "-");
    if (current && id === current.id) link.setAttribute("aria-current", "true");
    else link.removeAttribute("aria-current");
  }
}
// Keep section addresses independent of heading text and order. Build the index before adding controls.
function indexDoc(doc, body, contents) {
  const sections = [];
  let chapter, list;
  for (const node of body.children) {
    if (node.matches("header,h2,h3")) {
      const title = node.querySelector("h1")?.textContent || node.textContent;
      const part = node.id.replace(/^chapter-/, "").slice(doc.length + 1);
      const href = `#docs/${doc}${part ? "/" + part : ""}`;
      sections.push({ title, href, text: "" });
      if (node.matches("h2")) {
        chapter = contents.querySelector(`a[href="${href}"]`).parentElement;
        list = null;
      } else if (node.matches("h3")) {
        if (!list) {
          list = el("ul");
          chapter.append(el("details", {}, el("summary", {}, "Sections"), list));
        }
        list.append(el("li", {}, el("a", { href }, title)));
      }
      if (part) {
        const copy = el(
          "button",
          {
            type: "button",
            class: "btn copy-link",
            title: "Copy link to " + title,
            onclick: async () => {
              const url = new URL(href, location.href).href;
              try {
                await navigator.clipboard.writeText(url);
                copy.textContent = "Copied";
                setTimeout(() => {
                  copy.textContent = "Copy link";
                }, 1800);
              } catch {
                window.prompt("Copy this section link:", url);
              }
            },
          },
          "Copy link",
        );
        node.append(copy);
        continue;
      }
    }
    const text = node.matches("table")
      ? [...node.querySelectorAll("th,td")].map(cell => cell.textContent).join(" ")
      : node.textContent;
    if (sections.length) sections.at(-1).text += " " + text.replace(/\s+/g, " ").trim();
  }
  for (const table of body.querySelectorAll("table")) {
    const scroll = el("div", { class: "table-scroll" });
    table.replaceWith(scroll);
    scroll.append(table);
  }
  return sections;
}

export function docMatches(sections, query) {
  const terms = query.trim().toLowerCase().split(/\s+/);
  if (!terms[0]) return [];
  const matches = [];
  for (const { title, href, text } of sections) {
    const heading = title.toLowerCase(),
      body = text.toLowerCase();
    if (!terms.every(term => heading.includes(term) || body.includes(term))) continue;
    const start = Math.max(0, body.indexOf(terms[0]) - 52);
    matches.push({
      title,
      href,
      excerpt: (start ? "…" : "") + text.slice(start, start + 175) + (text.length > start + 175 ? "…" : ""),
      rank: terms.filter(term => heading.includes(term)).length,
    });
  }
  return matches.sort((a, b) => b.rank - a.rank);
}

function bindDocSearch() {
  const dialog = $("docSearch"),
    query = $("docQuery"),
    results = $("docResults"),
    count = $("docCount");
  const articles = [...document.querySelectorAll("[data-doc]")];
  const labels = new Map(
    [...document.querySelectorAll("[data-doc-tab]")].map(tab => [tab.dataset.docTab, tab.textContent]),
  );
  async function search() {
    const value = query.value;
    count.textContent = "Searching…";
    results.replaceChildren();
    const docs = await Promise.all(articles.map(readDoc));
    if (value !== query.value || !dialog.open) return;
    const matches = docMatches(docs.flat().filter(Boolean), value);
    const unavailable = docs.flatMap((sections, i) => (sections ? [] : [labels.get(articles[i].dataset.doc)]));
    count.textContent =
      (value.trim() ? `${matches.length} matching sections` : "Enter a word, phrase or setting.") +
      (unavailable.length ? " Unavailable: " + unavailable.join(", ") : "");
    for (const { title, href, excerpt } of matches) {
      results.append(
        el(
          "a",
          {
            href,
            onclick: () => {
              dialog.close();
              if (location.hash === href) route();
            },
          },
          labels.get(href.split("/")[1]) + " · " + title,
          el("span", {}, excerpt),
        ),
      );
    }
  }
  $("searchDocs").addEventListener("click", () => {
    dialog.showModal();
    query.select();
    search();
  });
  query.addEventListener("input", search);
}
async function loadDoc(doc, article) {
  article.replaceChildren(el("div", { class: "empty" }, "loading…"));
  try {
    const [res, text] = await send(`/ui/${doc}.html`);
    if (!res.ok) throw new HttpError(res.status, res.statusText);
    const body = el(
      "div",
      { class: "doc-body" },
      ...new DOMParser().parseFromString(text, "text/html").body.childNodes,
    );
    const contents = body.querySelector("nav.contents");
    contents.remove();
    const sections = indexDoc(doc, body, contents);
    article.replaceChildren(contents, body);
    return sections;
  } catch (e) {
    // the next visit asks again
    docsLoads.delete(doc);
    article.replaceChildren(
      el("div", { class: "empty" }, `The document did not load (${e.status || "network error"}): ${e.message}`),
    );
  }
}

// ---- health and the stream
const HEALTH_MS = 60000; // how often the page asks whether Temporal and every worker are still there
async function checkHealth() {
  // so that "working" is true: these lines stay until a later check finds everything back
  const [health, sweep] = await Promise.all([load("/health"), load("/repair", true)]);
  if (!health) return;
  $("down").replaceChildren(...downLines(health, sweep?.findings).map(line => el("div", {}, el("span", {}, line))));
  // the Overview also says what is away, from what it holds: an answer here starts no load of the view
  onScreen.health = health;
  if (onScreen.view === "overview") overviewHealth();
}
export function followStream() {
  // told what changed, the page refetches it; a lost stream reconnects by itself, and what it may have missed
  // while it was away is read then: boot loads the view, so the first open reads nothing
  const stream = new EventSource("/stream");
  let timer = 0,
    opened = false;
  const refresh = onScreen.refresh;
  stream.onopen = () => {
    checkHealth();
    if (opened) refresh();
    opened = true;
  };
  stream.onmessage = e => {
    let change;
    try {
      change = JSON.parse(e.data);
    } catch {
      return;
    }
    if (onScreen.subject) {
      if (change.kind !== onScreen.subject.kind) return;
      if (onScreen.subject.number != null && change.number !== onScreen.subject.number) return;
    } else if (!onScreen.streams[onScreen.view]) return;
    clearTimeout(timer);
    timer = setTimeout(refresh, 150);
  };
}

// ---- hash routing, the top bar, the theme and boot
const VIEWS = {
  overview: viewOverview,
  datasets: viewDatasetList,
  buffers: viewBuffers,
  cache: viewCache,
  hosts: viewHosts, // #hosts/<host>: a host's page
  preparation: viewPreparation,
  decisions: viewDecisions,
  docs: viewDocs,
  job: viewJob, // #job/<address>: a job's record; the address is everything after the first slash
};
const REFRESH_MS = 30000; // the Buffers list, a version's page and a buffer's page poll
let refreshTimer = 0;
function route() {
  const [path, filters] = location.hash.slice(1).split("?"); // #datasets?state=working: a list with its filters set
  const [name, ...rest] = path.split("/");
  const decoded = text => {
    try {
      return decodeURIComponent(text);
    } catch {
      return text; // a malformed escape: use the raw text
    }
  };
  const arg = decoded(rest.join("/"));
  // #specs/<key> is another address of a buffer's page
  if (name === "specs" && rest.length) return location.replace(SUBJECT_HASH.buffer(arg));
  // a buffer's page: #buffer/<key>[/<version>][/<step>], and #buffers/new[/<step>] for one that is not saved yet
  const fresh = name === "buffers" && rest[0] === "new",
    flow = fresh || (name === "buffer" && !!rest[0]);
  const kind = arg ? SUBJECT_VIEWS[name] : null; // #datasets/<record>, #requests/<key>: its own page
  const view = flow ? "buffer" : kind || (name === "find" && arg) ? "subject" : VIEWS[name] ? name : "overview";
  const tab = flow ? "buffers" : kind ? SUBJECT_TAB[name] : view === "preparation" ? "datasets" : view;
  document.querySelectorAll("[data-view]").forEach(s => {
    s.hidden = s.dataset.view !== view;
  });
  document.querySelectorAll("[data-tab]").forEach(a => {
    if (a.dataset.tab === tab) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  hideTip();
  clearInterval(refreshTimer);
  onScreen.subject = null;
  onScreen.redraw = null;
  onScreen.view = view;
  if (flow) {
    refreshTimer = setInterval(() => onScreen.redraw?.(), REFRESH_MS);
    return viewFlow(fresh ? null : decoded(rest[0]), rest.slice(1).map(decoded));
  }
  if (kind) return viewSubject(kind, arg);
  if (view === "subject") return viewFind(arg);
  if (view === "buffers")
    refreshTimer = setInterval(() => {
      hideTip();
      VIEWS.buffers(arg, true);
    }, REFRESH_MS);
  if (view === "datasets") return viewDatasetList(arg, new URLSearchParams(filters || ""));
  VIEWS[view](arg);
}
function setupTheme() {
  const root = document.documentElement;
  try {
    const saved = localStorage.getItem("mia-theme");
    if (saved) root.dataset.theme = saved;
  } catch {
    /* storage blocked: follow the system */
  }
  new ResizeObserver(() =>
    root.style.setProperty("--topbar-h", document.querySelector(".topbar").offsetHeight + "px"),
  ).observe(document.querySelector(".topbar"));
  $("theme").addEventListener("click", () => {
    const dark = root.dataset.theme
      ? root.dataset.theme === "dark"
      : matchMedia("(prefers-color-scheme: dark)").matches;
    root.dataset.theme = dark ? "light" : "dark";
    try {
      localStorage.setItem("mia-theme", root.dataset.theme);
    } catch {
      /* not remembered */
    }
  });
}
export async function boot() {
  setupTheme();
  bindDocSearch();
  bindControls();
  const [meta, catalogs] = await Promise.all([load("/meta"), load("/catalogs")]);
  S.meta = meta || {};
  S.catalogs = (catalogs?.catalogs || [])
    .slice()
    .sort((a, b) => (toEpoch(b.synced_at) || 0) - (toEpoch(a.synced_at) || 0));
  S.ref = S.catalogs[0]?.ref || null;
  window.addEventListener("hashchange", route);
  window.addEventListener("scroll", markChapter, { passive: true });
  // a click anywhere outside an open menu closes it
  document.addEventListener("click", e => {
    for (const menu of document.querySelectorAll("details.more[open]")) if (!menu.contains(e.target)) menu.open = false;
  });
  // a click on the current tab changes no hash: reload the view by hand
  document.querySelectorAll("[data-tab]").forEach(a =>
    a.addEventListener("click", () => {
      if (a.getAttribute("href") === location.hash) route();
    }),
  );
  for (const id of ["subjectBody", "overviewBody"])
    $(id).addEventListener("input", e => {
      // the Overview reloads its tables in place, so a search typed there holds nothing back; a note does
      if (id === "overviewBody" && e.target.type === "search") return;
      $(id).dataset.dirty = "1";
    });
  $("lookup").addEventListener("keydown", e => {
    const text = e.target.value.trim();
    if (e.key === "Enter" && text) {
      location.hash = "#find/" + encodeURIComponent(text);
      e.target.value = "";
    }
  });
  route();
  followStream(); // its first open also reads /health
  setInterval(() => {
    checkHealth();
    overviewMinute();
  }, HEALTH_MS);
}
