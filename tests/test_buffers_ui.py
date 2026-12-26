"""The page only requests routes that exist and take no token (read, consumer, or an action), holds no token
itself, and calls no stray host."""

import json
import os
import re
import shutil
import subprocess
import sys
from importlib import resources
from pathlib import Path
from typing import Any

import yaml

from mia_buffers.api import ROUTES
from mia_buffers.spec import load_spec_text

# every file the browser is given, by name. The page is its code as one text, for a rule about it; the guides of
# the Docs view are prose about the system, which names tokens, hosts and functions, and have rules of their own
UI_DIR = Path(str(resources.files("mia_buffers") / "ui")).resolve()
FILES = {
    entry.name: entry.read_text() for entry in sorted(UI_DIR.iterdir()) if entry.suffix in (".html", ".js", ".css")
}
GUIDES = ("guide", "architecture", "admin", "reference")
PAGE = "\n".join(text for name, text in FILES.items() if name.removesuffix(".html") not in GUIDES)


def squeezed(text: str) -> str:
    """`text` as it reads whatever its layout: without whitespace, and without the comma a formatter puts before a
    closing bracket. Source is compared this way, so a rule about the page's code does not break when it is laid
    out differently."""
    return re.sub(r",(?=[)\]}])", "", re.sub(r"\s+", "", text))


SQUEEZED = squeezed(PAGE)


def has(code: str, text: str = SQUEEZED) -> bool:
    """Whether the page's source (or `text`, already squeezed) holds `code`, whatever the layout of either."""
    return squeezed(code) in text


def count(code: str, text: str = SQUEEZED) -> int:
    """How many times the page's source (or `text`, already squeezed) holds `code`, whatever the layout."""
    return text.count(squeezed(code))


# node of the environment that runs the tests (pixi provides it), before any other on the PATH
NODE = shutil.which("node", path=os.pathsep.join([str(Path(sys.executable).parent), os.environ.get("PATH", "")]))


def resolve(method: str, path: str) -> str | None:
    """The capability of the route that serves `method path`, or None when no route does."""
    segments = path.split("?")[0].split("/")
    filled = [index for index, segment in enumerate(segments) if segment == "x"]
    for numbers in range(1 << len(filled)):  # a `${…}` stands for a name or for a number: try both in each place
        candidate = list(segments)
        for bit, index in enumerate(filled):
            if numbers >> bit & 1:
                candidate[index] = "1"
        for route_method, pattern, _name, capability in ROUTES:
            if route_method == method and pattern.match("/".join(candidate)):
                return capability
    return None


def requested_paths() -> set[tuple[str, str]]:
    """Every path the page passes to api()/load()/pageOf(), as (method, path) with `${…}` replaced by x."""
    found = set()
    for call in re.finditer(r"\b(?:api|load|pageOf)\(\s*([\"'`])(/[^\"'`]*)\1", PAGE):
        path = re.sub(r"\$\{[^}]*\}", "x", call.group(2))
        options = re.match(r"\s*,\s*\{\s*method:\s*\"(\w+)\"", PAGE[call.end() :])
        method = options.group(1) if options else "GET"
        found.add((method, path))
    return found


def test_resolver_rejects_a_bogus_path() -> None:
    assert resolve("GET", "/no/such/route") is None
    assert resolve("GET", "/buffers") == "read"
    assert resolve("PUT", "/keeper") == "worker"


def test_every_path_the_page_requests_is_an_open_route() -> None:
    requested = requested_paths()
    assert {path for _, path in requested} >= {
        "/plan",
        "/meta",
        "/catalogs",
        "/catalog/datasets",
        "/subjects/buffer",
        "/subjects/prep",
        "/assets/raw",
        "/assets/staged",
        "/subjects",
        "/buffers",
        "/keeper",
        "/locks",
        "/decisions",
    }
    assert ("POST", "/plan") in requested
    assert resolve("GET", "/crops/folder/crop/overlay.png") == "read"  # the thumbnails' <img src>, not an api() call
    assert resolve("GET", f"/gallery/i1-e2/{'a' * 40}/crop/raw.png") == "read"  # a round's crops in its timeline
    for method, path in requested:
        assert resolve(method, path) in {"read", "consumer", "action"}, (method, path)


def test_the_pages_buttons_call_action_routes_and_it_follows_the_stream() -> None:
    """spec webapp-actions §8: a button is a POST to an action route; the page is told what changed."""
    requested = requested_paths()
    for path in ("/datasets/x/actions", "/specs", "/specs/x/actions", "/prep", "/prep/x/actions"):
        assert ("POST", path) in requested and resolve("POST", path) == "action", path
    assert ("POST", "/specs/parse") in requested and resolve("POST", "/specs/parse") == "read"  # it writes nothing
    for path in ("/subjects", "/subjects/buffer", "/subjects/prep"):
        assert ("GET", path) in requested, path
    assert not has("issues/new")  # nothing is started by opening a GitHub issue
    for path in ("/subjects/x/x", "/timeline/x/x", "/run/x/x", "/lookup?q=x", "/health"):
        assert ("GET", path) in requested, path
    assert has('new EventSource("/stream")') and resolve("GET", "/stream") == "read"
    # a click is one key (Retry sends it again) and a verdict names the revision the page is showing
    assert has("key: newKey()") and has("revision: subject.revision") and has("key: a.key")
    assert has('"Content-Type": "application/json"')  # the action routes take nothing else
    assert not has("innerHTML")  # timeline text is inserted as text, never parsed


def test_the_stream_reloads_the_view_when_it_reconnects_and_not_when_it_first_opens() -> None:
    """Boot loads the view itself; a stream that was lost may have missed a change, so its next open reloads."""
    body = """
    let stream, reloads = 0;
    globalThis.EventSource = class { constructor() { stream = this; } };
    globalThis.fetch = async () => ({ ok: true, text: async () => "{}" });
    onScreen.refresh = () => { reloads += 1; };
    followStream();
    stream.onopen();
    const first = reloads;
    stream.onopen();
    print([first, reloads]);
    """
    assert run_js(body, {"actions.js": "onScreen", "app.js": "followStream"}) == [0, 1]


def test_page_holds_no_token_and_calls_only_known_hosts() -> None:
    assert not re.search(r"authorization|bearer", PAGE, re.I)
    assert not re.search(r"https?://\$\{", PAGE), "a host built from a template could be any host"
    assert len(re.findall(r"\bfetch\(", PAGE)) == 1, "every request goes through api()"
    hosts = set(re.findall(r"https?://[^/\"'`$\s)]+/?", PAGE))
    allowed = {
        "https://github.com/",
        "https://fonts.googleapis.com/",
        "http://www.w3.org/",
        "https://doi.org/",
    }  # doi: a link
    assert {h if h.endswith("/") else h + "/" for h in hosts} <= allowed


def test_the_docs_are_served_and_link_their_chapters_and_label_their_figures() -> None:
    assert has("send(`/ui/${doc}.html`)") and resolve("GET", "/ui/guide.html") == "read"
    assert "<code>debugging</code>" in FILES["guide.html"] and "<b>Next crop</b>" in FILES["guide.html"]
    # a version's page links the buffer whose number its id names, never one whose issue has that number
    assert has('find(x => x.kind === "buffer" && x.number === Number(n))', squeezed(FILES["buffers.js"]))
    assert re.findall(r'data-doc-tab="(\w+)"', FILES["index.html"]) == list(GUIDES)
    assert has('["architecture", "admin", "reference"].includes(name) ? name : "guide"')
    # a guide's contents stand beside its text and mark the chapter on screen; a guide that is not shown stays hidden
    assert has("article.replaceChildren(contents, body)")
    assert has('window.addEventListener("scroll", markChapter, { passive: true })')
    assert has(".docs article[hidden]{display:none}") and has(".docs .contents{position:sticky")
    # the sub-tabs stay where they stand under the top bar: they do not move when the text starts to scroll
    assert has(".docs .subtabs{position:sticky;top:calc(var(--topbar-h,60px) + 18px)")
    for name in GUIDES:
        guide = FILES[f"{name}.html"]
        chapters = re.findall(rf'<h2 id="chapter-{name}-(\d+)">', guide)
        assert chapters == [str(number) for number in range(1, len(chapters) + 1)]
        contents = re.search(r'<nav class="contents".*?</nav>', guide, re.S)  # its text may link its own chapters too
        assert chapters and contents and chapters == re.findall(rf'href="#docs/{name}/(\d+)"', contents[0])
        for figure in re.findall(r"<figure.*?</figure>", guide, re.S):
            assert 'role="img" aria-label=' in figure and "<figcaption>" in figure
        # a guide is parsed into nodes: it loads nothing, runs nothing, and links only to itself, to the other
        # guides' chapters, to the page's views and to GitHub
        assert not re.search(r"<(script|img|iframe|link|style|form|object|embed)\b|\son\w+=|\bsrc=", guide, re.I)
        links = re.findall(r'href="([^"]*)"', guide)
        assert guide.count("<h3") == guide.count(f'<h3 id="{name}-')
        for link in links:
            assert link.startswith(("#", "https://github.com/", "https://doi.org/")), link


def test_doc_links_reach_stable_chapters_or_named_sections() -> None:
    destinations = {f"#docs/{name}" for name in GUIDES}
    for name in GUIDES:
        guide = FILES[f"{name}.html"]
        ids = re.findall(rf'<h[23] id="(?:chapter-)?{name}-([a-z0-9-]+)">', guide)
        assert len(ids) == guide.count("<h3") + guide.count("<h2") == len(set(ids))
        destinations.update(f"#docs/{name}/{part}" for part in ids)
    for source, text in FILES.items():
        links = re.findall(r'"(#docs/[^"]+)"', text)
        assert set(links) <= destinations, (source, set(links) - destinations)


def test_a_help_link_is_a_question_mark_in_its_cards_corner() -> None:
    """A link to the docs about a card is a round "?" before the card's title, wherever it is among the content,
    and says where it leads as its help text. The page spells no such link out."""
    kids = run_js(
        'print(card("Hosts", "sub", "text", helpLink("#docs/guide/hosts", "Which hosts?")).kids.map(html));',
        {"dom.js": "card, helpLink"},
    )
    link = '<a class="btn help" href="#docs/guide/hosts" title="Which hosts?" aria-label="Which hosts?">?</a>'
    assert kids == [link, "<h2>Hosts</h2>", '<div class="sub">sub</div>', "text"]
    for source, text in FILES.items():
        if source.endswith(".js") or source == "index.html":
            assert not re.search(r'el\("a", \{ href: "#docs/[^"]+" \}, "[A-Z]|<p[^>]*><a href="#docs/', text), source


def test_doc_search_matches_all_terms_in_one_section_and_prioritizes_headings() -> None:
    sections = [
        {"title": "Definitions", "text": "ready.min_fraction in the plan", "href": "#docs/guide/1"},
        {"title": "Plan", "text": "X" * 200 + "ready.min_fraction", "href": "#docs/reference/3"},
        {"title": "Plan", "text": "ready finished", "href": "#docs/guide/4"},
    ]
    found, blank = run_js(
        'print([docMatches(input, " ready.min_fraction  PLAN "), docMatches(input, " ")])',
        {"app.js": "docMatches"},
        sections,
    )
    assert [item["href"] for item in found] == ["#docs/reference/3", "#docs/guide/1"]
    assert "ready.min_fraction" in found[0]["excerpt"] and blank == []


def test_reference_stage_tables_match_the_workflows() -> None:
    from mia_buffers.config import PREP_STAGE_ACTIONS, STAGE_ACTIONS
    from mia_data.config import STAGE_ACTIONS as dataset_actions

    for kind, rules in (("dataset", dataset_actions), ("buffer", STAGE_ACTIONS), ("prep", PREP_STAGE_ACTIONS)):
        table = re.search(rf'<table data-stages="{kind}">(.*?)</table>', FILES["reference.html"], re.S)
        assert table
        rows = re.findall(r"<tr><td>(.*?)</td><td>(.*?)</td><td>(.*?)</td></tr>", table[1])
        assert {stage: (phase, frozenset(actions.split(", "))) for stage, phase, actions in rows} == rules


def test_reference_lists_each_route_with_its_capability() -> None:
    """Match example path components against the actual patterns, including the gallery's compound ID."""
    tables = re.findall(r'<table class="routes">(.*?)</table>', FILES["reference.html"], re.S)
    routes = re.findall(r"<tr><td><code>([A-Z]+) (.*?)</code></td><td>(\w+)</td>", "".join(tables))
    assert len(routes) == len(ROUTES)
    for method, pattern, _, capability in ROUTES:
        path = re.sub(r"\([^)]+\)", "{}", pattern.pattern[1:-1]).replace(r"\.", ".")
        assert any(
            verb == method and level == capability and re.sub(r"\{[^}]+\}", "{}", template) == path
            for verb, template, level in routes
        ), (method, path, capability)


def test_reference_yaml_and_field_defaults_match_the_schema() -> None:
    from mia_buffers.spec import Spec, shape_errors

    guide = FILES["reference.html"]
    example = re.search(r'<pre data-example="full-buffer">(.*?)</pre>', guide, re.S)
    assert example and not shape_errors(load_spec_text(example[1]))
    schema = Spec.model_json_schema()
    tables = re.findall(r'<table class="fields">(.*?)</table>', guide, re.S)
    fields = dict(
        re.findall(r"<tr><td><code>([^<]+)</code></td><td>[^<]+</td><td><code>([^<]+)</code>", "".join(tables))
    )

    def check(model: dict, prefix: str) -> None:
        for name, field in model["properties"].items():
            key = prefix + name
            if key == "warnings":
                continue
            if "$ref" in field and key not in fields:
                check(schema["$defs"][field["$ref"].split("/")[-1]], key + ".")
            else:
                assert fields.pop(key) == (json.dumps(field["default"]) if "default" in field else "required"), key

    check(schema, "")
    assert not fields


def test_user_guide_sampling_example_is_a_valid_definition_fragment() -> None:
    """The worked example must load with the header that the buffer editor supplies."""
    fragment = re.search(r'<pre data-example="buffer-rules">(.*?)</pre>', FILES["guide.html"], re.S)
    assert fragment
    header = {"schema_version": 1, "name": "example", "catalog": {"repo": "example/catalog", "ref": "a" * 40}}
    spec = load_spec_text(yaml.safe_dump(header) + fragment[1])
    assert spec.sampling.patch.two_d.x * max(spec.sampling.levels) == 1024


LOCAL_STORAGE = """
globalThis.localStorage = {
  store: {}, getItem(key) { return this.store[key] ?? null; }, setItem(key, value) { this.store[key] = String(value); },
};
"""


# The Overview under node, with every request recorded and held until `release()`, the clock in hand and the
# timers kept until the test lets time pass (`elapse`). `since(n)` is what was asked after the first n requests.
OVERVIEW_SETUP = (
    LOCAL_STORAGE
    + """
const asked = [];
let release = () => {}, clock = 1000000;
const hold = () => new Promise(done => { release = done; });
let held = Promise.resolve();
globalThis.fetch = async path => {
    asked.push(decodeURIComponent(String(path)).replaceAll("+", " ").replace(/limit=50&offset=0&sort=updated&dir=desc&/, ""));
    await held;
    return { ok: true, text: async () => "{}" };
};
Date.now = () => clock;
let timers = [];
globalThis.setTimeout = fn => timers.push(fn);
globalThis.clearTimeout = id => { if (id) timers[id - 1] = null; };
const waiting = () => timers.filter(Boolean).length;
const elapse = ms => { clock += ms; const due = timers.filter(Boolean); timers = []; due.forEach(fn => fn()); };
const settle = () => new Promise(setImmediate);
const since = from => asked.slice(from).sort();
const ONCE = ["/cases?days=7", "/repair", "/subjects?status=in repair", "/subjects?status=needs catalog",
              "/subjects?status=needs human", "/subjects?status=shelved", "/subjects?status=working"];
const REFRESH = ONCE.filter(path => path !== "/cases?days=7");
onScreen.view = "overview";
"""
)
OVERVIEW_IMPORTS = {"actions.js": "onScreen", "overview.js": "viewOverview, overviewHealth, overviewMinute"}


def test_the_overview_loads_once_and_a_stream_event_meanwhile_is_followed_after_it() -> None:
    """Spec page-responsiveness §5.6: a background refresh that arrives while the Overview loads starts no
    second load. It runs once when that load has ended, and its cases are the ones just loaded."""
    body = (
        OVERVIEW_SETUP
        + """
    held = hold();
    const first = viewOverview("");                // a person opens the Overview
    await settle();
    const opened = since(0);
    onScreen.streams.overview();                   // the stream tells of a change while it loads
    onScreen.streams.overview();
    await settle();
    const meanwhile = since(opened.length);
    release();
    await first;
    await settle();
    const ended = [since(opened.length), waiting()];   // owed, and held like any refresh the stream asks for
    elapse(10001);
    await settle();
    print({ opened, meanwhile, ended, after: since(opened.length), once: ONCE, refresh: REFRESH });
    """
    )
    seen = run_js(body, OVERVIEW_IMPORTS)
    assert seen["opened"] == seen["once"]
    assert seen["meanwhile"] == [] and seen["ended"] == [[], 1]
    assert seen["after"] == seen["refresh"]  # one refresh for the two events, and no second load of the cases


def test_the_overview_keeps_its_cases_a_minute_for_the_stream_and_never_for_a_person() -> None:
    """A stream refresh uses the cases last loaded while they are under a minute old; the minute's refresh and
    a draw a person asked for load them anew, however fresh they are."""
    body = (
        OVERVIEW_SETUP
        + """
    const cases = () => asked.filter(path => path.startsWith("/cases")).length;
    await viewOverview("");
    await settle();
    const out = { opened: cases() };
    clock += 59000;
    onScreen.streams.overview();                   // the first the stream asks for: not held back
    await settle();
    out.stream = cases();
    await viewOverview("", true);                  // a button's redraw, a second after the cases were used
    await settle();
    out.person = cases();
    overviewMinute();                              // within 10 s of the stream's refresh: held back, then run
    out.held = [waiting(), cases()];
    elapse(10001);
    await settle();
    out.minute = cases();
    clock += 61000;
    onScreen.streams.overview();                   // the cases are over a minute old
    await settle();
    out.old = cases();
    print(out);
    """
    )
    seen = run_js(body, OVERVIEW_IMPORTS)
    assert seen == {"opened": 1, "stream": 1, "person": 2, "held": [1, 2], "minute": 3, "old": 4}


def test_an_action_on_the_overview_redraws_its_table_also_under_an_open_fold() -> None:
    """A table with a fold open (a case under "why") is left alone by a background refresh, never by the redraw
    after a person's action: the row that was acted on shows what it accepts now, and no button stays as sent."""
    body = (
        OVERVIEW_SETUP
        + """
    const row = { kind: "dataset", number: 7, key: "d-1", stage: "blocked", updated: 1, actions: ["shelve"],
                  repair: { id: 3, state: "gave-up", needs: "its resume was refused" } };
    let shelved = false;
    globalThis.fetch = async (path, options) => {
        const asks = decodeURIComponent(String(path)).replaceAll("+", " ");
        asked.push(asks);
        if (options?.method === "POST") shelved = true;
        const rows = asks.includes("status=needs human") && !shelved ? [row] : [];
        return { ok: true, text: async () => JSON.stringify({ subjects: rows, total: rows.length }) };
    };
    const root = document.getElementById("overviewBody");
    const needs = () => asked.filter(path => path.includes("status=needs human")).length;
    await viewOverview("");
    await settle();
    walk(root).find(node => node.tag === "details" && node.attrs.class === "why").open = true;  // a person reads why
    onScreen.streams.overview();                   // the stream's refresh leaves the open fold as it is
    await settle();
    const stream = [needs(), !!byText(root, "Shelve…")];
    byText(root, "Shelve…").fire("click");
    const dialog = walk(document.body).find(node => node.tag === "dialog");
    walk(dialog).find(node => node.tag === "textarea").value = "it can wait";
    dialog.close("send");
    await settle();
    print({ stream, posted: asked.filter(path => path.endsWith("/actions")), after: [needs(), !!byText(root, "Shelve…")] });
    """
    )
    seen = run_js(body, OVERVIEW_IMPORTS)
    assert seen["stream"] == [1, True] and seen["posted"] == ["/datasets/d-1/actions"]
    assert seen["after"] == [2, False]


def test_a_health_answer_draws_the_system_section_and_asks_for_nothing() -> None:
    """The Overview says what is away from what it holds: a health check that answers after the view was drawn
    costs no request, and System never says all is well beside a banner that names a worker."""
    body = (
        OVERVIEW_SETUP
        + """
    const system = () => textOf(walk(document.getElementById("overviewBody")).find(node => node.attrs["data-fold"] === "system"));
    await viewOverview("");
    await settle();
    const before = [asked.length, system().includes("All services operating")];
    onScreen.health = { temporal: true, queues: { "mia-data": false } };
    overviewHealth();
    await settle();
    print([before, [asked.length, system().includes("No worker is running for mia-data")]]);
    """
    )
    assert run_js(body, OVERVIEW_IMPORTS) == [[7, True], [7, True]]


def test_the_first_health_check_reloads_no_view_and_the_minutes_refreshes_the_overview() -> None:
    """The check the stream's first open starts finds the view just loaded; each minute's check also refreshes
    the Overview, which is how an overdue repair report and a new one reach it."""
    app = squeezed(FILES["app.js"])
    assert not has("onScreen.streams[onScreen.view]?.()", app)  # a health answer starts no load of the view
    assert has('if (onScreen.view === "overview") overviewHealth();', app)
    assert has("setInterval(() => { checkHealth(); overviewMinute(); }, HEALTH_MS)", app)


def test_overview_is_the_landing_page_and_names_six_folding_sections() -> None:
    """spec overview §5: one page for the whole system; the tabs Needs you and Cleaner are gone."""
    index = FILES["index.html"]
    tabs = re.findall(r'data-tab="(\w+)"', index)
    assert tabs == ["overview", "datasets", "buffers", "cache", "hosts", "decisions", "docs"]
    assert 'data-view="overview"' in index and 'data-view="needs"' not in index and 'data-view="cleaner"' not in index
    assert has("overview: viewOverview") and has('VIEWS[name] ? name : "overview"')
    assert not has("viewNeeds") and not has("viewCleaner")
    assert run_js("print(SECTIONS);", {"overview.js": "SECTIONS"}) == [
        "system", "needs", "catalog", "repair", "working", "repairs", "shelved",
    ]  # fmt: skip
    titles = ("System", "Needs human", "Waits for the catalog", "In repair", "Working", "Repairs in the last week")
    for title in (*titles, "Shelved"):
        assert has(f'"{title}"', squeezed(FILES["overview.js"])), title


def test_what_waits_for_the_catalog_has_its_own_section_and_word() -> None:
    """The person who has to act is the catalog's maintainer, so the dataset is not under Needs human."""
    view, operations = squeezed(FILES["overview.js"]), squeezed(FILES["operations.js"])
    assert has('pageOf("/subjects", "subjects", () => ({ status: "needs catalog" }))', view)
    assert has('cell: x => x.repair?.needs || ""', view)  # what the catalog has to do, as the case says it
    assert has('"needs catalog": "catalog"', view) and has('shown.folds.catalog.count(total("needs catalog"))', view)
    order = run_js("print(STATUS_ORDER);", {"overview.js": "STATUS_ORDER"})
    assert order[:3] == ["needs human", "needs catalog", "in repair"]
    assert "Nothing here waits for a person." in run_js('print(PILL_HELP["needs catalog"]);', {"dom.js": "PILL_HELP"})
    assert has('["needs catalog",', operations)


def test_a_section_folds_and_stays_as_it_was_left() -> None:
    body = (
        LOCAL_STORAGE
        + """
    const first = fold("needs", "Needs human", 3, "");
    const was = [first.tag, "open" in first.attrs, textOf(first)];
    first.open = false;
    first.fire("toggle");
    const again = fold("needs", "Needs human", 3, "");
    again.open = true;
    again.fire("toggle");
    print([was, localStorage.store, "open" in again.attrs, "open" in fold("needs", "Needs human", 3, "").attrs]);
    """
    )
    was, stored, closed, reopened = run_js(body, {"overview.js": "fold"})
    assert was == ["details", True, "Needs human3"]
    assert stored == {"mia-fold-needs": "1"} and (closed, reopened) == (False, True)


def test_overview_sorts_the_cases_by_what_a_person_does_with_them() -> None:
    now = 1_800_000_000.0
    cases = [
        {"id": 1, "kind": "job", "key": "issue-9/i9-e1/crops-1", "state": "gave-up", "updated": now - 40 * 86400},
        {"id": 2, "kind": "dataset", "key": "rec-a", "state": "open", "updated": now - 60},
        {"id": 3, "kind": "dataset", "key": "rec-b", "state": "waiting", "updated": now - 60},
        {"id": 4, "kind": "dataset", "key": "rec-c", "state": "resolved", "updated": now - 86400},
        {"id": 5, "kind": "dataset", "key": "rec-d", "state": "gave-up", "updated": now - 30 * 86400},
        {"id": 6, "kind": "run", "key": "mia-buffers/old/1", "state": "working", "updated": now - 60},
        {"id": 7, "kind": "dataset", "key": "rec-e", "state": "gave-up", "updated": now - 3600},
    ]
    repairing = [{"kind": "dataset", "key": "rec-a", "repair": {"id": 2}}]
    body = """
    const ids = found => Object.fromEntries(Object.entries(found).map(([name, list]) => [name, list.map(c => c.id)]));
    print([true, false].map(acting => ids(overviewCases(input.cases, input.repairing, acting, input.now))));
    """
    acting, reporting = run_js(
        body, {"overview.js": "overviewCases"}, {"cases": cases, "repairing": repairing, "now": now}
    )
    # a left-behind thing the agent gave up on is the installation's problem; a case in work is shown while its
    # subject is in repair; what ended in the last week is the record of the repairs
    assert acting == {"system": [1], "repair": [2, 6], "ended": [4, 7]}
    assert reporting == {"system": [1], "repair": [2, 3, 6], "ended": [4, 7]}  # nothing is carried out: all are listed


def test_overviews_system_section_says_what_is_away_and_a_repair_agent_gone_quiet() -> None:
    """Review of the overview branch: with a worker down the banner said so while System said all was well, and
    a repair agent that had stopped reporting still read as at work."""
    now = 1_800_000_000
    finding = {"id": "restart mia-data", "text": "the `mia-data` worker runs commit `aaaaaaa`: a restart is owed"}
    payload = {
        "now": now,
        "quiet": {"at": now - 7200, "every_s": 600, "mode": "act", "findings": [finding]},
        "fresh": {"at": now - 60, "every_s": 600, "mode": "act", "findings": []},
        "away": {"temporal": True, "queues": {"mia-buffers": False}},
    }
    body = """
    print([systemLines(input.quiet, input.away, input.now), systemLines(input.fresh, input.away, input.now),
      systemLines(input.fresh, null, input.now), systemLines(null, null, input.now),
      overdue(input.quiet, input.now), overdue(input.fresh, input.now)]);
    """
    quiet, away, well, never, late, on_time = run_js(body, {"overview.js": "systemLines, overdue"}, payload)
    assert quiet[0].startswith("No worker is running for mia-buffers") and "a restart is owed" in quiet[1]
    assert quiet[2].startswith("The repair agent last reported") and "nothing is being repaired" in quiet[2]
    assert len(away) == 1 and (well, never) == ([], []) and (late, on_time) == (True, False)
    # each health check's answer draws it again, from what the Overview holds
    assert has('if (onScreen.view === "overview") overviewHealth();', squeezed(FILES["app.js"]))


def test_the_system_section_names_the_release_or_the_branch_and_commit() -> None:
    url = "https://github.com/o/r/releases/tag/v2026.01.02"
    versions = [
        {"tag": "v2026.01.02", "branch": None, "commit": "abc1234", "url": url},
        {"tag": None, "branch": "dev", "commit": "abc1234", "url": None},
        {"tag": None, "branch": None, "commit": "abc1234", "url": None},
        None,
    ]
    body = "print(input.map(version => versionParts(version)));"
    release, branch, detached, unknown = run_js(body, {"overview.js": "versionParts"}, versions)
    assert release == [{"text": "v2026.01.02", "url": url}]
    assert branch == [{"text": "dev"}, {"text": "abc1234"}]
    assert (detached, unknown) == ([{"text": "abc1234"}], [])


def test_what_needs_a_human_says_why() -> None:
    """Why a subject needs a human is what happened to it: what the repair agent wrote when it gave up, else what
    the entry that put it at its stage says (`stage_entry`), which is how the pass ended where a round wrote
    that, else the entry's sentence. The stage's own sentence stands only for a subject with no such entry."""
    ended = (
        "**Result:** `data:matching`\n\nThe match was refused a host.\n\n"
        "**blocked**: match blocked: the host answers `403` to every request.\n\n- five attempts\n\n**Jobs:** match-1"
    )
    waits = "**Stage:** `data:review`\n\nthe judge found a bad crop; the set waits for your verdict\n\n**Folders:** w"
    subjects = [
        {
            "stage": "blocked",
            "repair": {"id": 3, "state": "gave-up", "needs": "approve the host"},
            "stage_entry": ended,
        },
        {"stage": "blocked", "repair": None, "stage_entry": ended},
        {"stage": "blocked", "repair": None, "stage_entry": ended.replace("The match was refused a host.\n\n", "")},
        {"stage": "review", "repair": None, "stage_entry": waits},
        {"stage": "blocked", "repair": {"id": 4, "state": "open", "needs": None}},
    ]
    gave_up, blocked, first, review, bare = run_js("print(input.map(whyOf));", {"subjects.js": "whyOf"}, subjects)
    assert gave_up == "approve the host"
    assert blocked == first == "match blocked: the host answers `403` to every request."  # wherever the result says it
    assert review == "the judge found a bad crop; the set waits for your verdict"
    assert "only a person" in bare and "timeline" not in bare  # the stage's sentence points nowhere
    # the Overview's column shows the same words
    assert has('return el("span", { class: "small" }, ...mdInline(whyOf(subject)));')


def test_the_page_names_the_repair_agent_and_one_status_for_a_humans_turn() -> None:
    shown = "\n".join(text for name, text in FILES.items() if name != "app.css")
    # a comment may name the module, and a guide may name a workflow type or a file as the code names it
    said = re.sub(r"//[^\n]*|<!--.*?-->|<code>[^<]*</code>", "", shown, flags=re.S)
    for old in ("Cleaner", "the cleaner", "Needs you", "needs you", "waits for you", "needs a person"):
        assert old not in said, old
    assert "Repair agent" in said and "repair agent" in said and "needs human" in said


def test_the_banner_says_the_sweeps_findings_and_a_case_is_a_short_row() -> None:
    assert resolve("GET", "/repair") == "read" and resolve("GET", "/cases") == "read"
    findings = [
        {"id": "worker snippets", "text": "no worker polls `snippets`"},  # the health check says this itself
        {"id": "restart mia-data", "text": "the `mia-data` worker runs commit `aaaaaaa`: a restart is owed"},
    ]
    health = {"temporal": True, "queues": {"mia-data": True}}
    lines = run_js(
        "print(downLines(input.health, input.findings));",
        {"api.js": "downLines"},
        {"health": health, "findings": findings},
    )
    assert lines == ["the mia-data worker runs commit aaaaaaa: a restart is owed"]
    cases = [
        {
            "kind": "dataset",
            "key": "rec-a",
            "rule": "no run",
            "state": "gave-up",
            "updated": 5.0,
            "opened": 4.0,
            "data": {
                "seen": "no open run",
                "steps": [
                    {"do": "cancel", "result": "action 1", "at": 4.5},
                    {"do": "report_defect", "title": "a defect", "evidence": "line 3", "result": "kept on the case"},
                    {"do": "needs", "text": "look", "result": "left to a person"},
                ],
                "plan": [{"do": "go"}],
                "needs": "look",
                "diagnosis": {"cause": "defect", "diagnosis": "the worker dropped it", "needs": "look"},
            },
            "jobs": ["issue-224/i224-e1/match-1", "o__s/issue-49/01a1/round-1", "repair/case-1/diagnose-0"],
        },
        {
            "kind": "job",
            "key": "issue-9/i9-e1/crops-1",
            "rule": "left-over job",
            "state": "open",
            "updated": 6.0,
            "data": {"plan": [{"do": "kill_job"}]},
        },
    ]
    stuck, job = run_js("print(caseRows(input));", {"operations.js": "caseRows"}, cases)
    # the row is short: the subject, the problem in a few words, a status and how far the repair agent got
    assert (stuck["href"], stuck["about"], stuck["problem"]) == ("#datasets/rec-a", "rec-a", "No workflow run")
    assert (stuck["status"], stuck["progress"]) == ("gave up", "2 done, 1 to go")
    assert (job["href"], job["problem"]) == ("#job/issue-9/i9-e1/crops-1", "Left-over cluster job")
    assert (job["status"], job["progress"]) == ("queued", "1 to go")
    # the long words are the drill-down's: what the problem is, what was found, each step with its result, what is
    # left, what a person must do (once: the `needs` step is not listed as done) and the diagnosis
    assert "Temporal has no open run" in stuck["meaning"] and stuck["found"] == "no open run"
    assert stuck["did"] == [
        {"do": "cancel", "what": "cancel the round", "result": "action 1", "at": 4.5},
        {
            "do": "report_defect",
            "what": "report the defect",
            "result": "kept on the case",
            "title": "a defect",
            "evidence": "line 3",
        },
    ]
    assert (stuck["next"], stuck["needs"]) == (["run it again from the beginning"], "look")
    assert stuck["diagnosis"] == {"cause": "defect", "text": "the worker dropped it"}
    assert (job["did"], job["next"], job["needs"], job["diagnosis"]) == ([], ["kill the job"], None, None)
    # each job record a case is about is linked, under the job's name
    assert stuck["jobs"] == [
        {"href": "#job/issue-224/i224-e1/match-1", "name": "match-1"},
        {"href": "#job/o__s/issue-49/01a1/round-1", "name": "snippets #49 round-1"},
        {"href": "#job/repair/case-1/diagnose-0", "name": "diagnose-0"},
    ]
    assert job["jobs"] is None  # a case of the list comes without them: they are asked for when it is opened
    # a case no rule covered is named after what its diagnosis found, and the diagnosis is said once
    diagnosed = {
        "kind": "dataset",
        "key": "rec-b",
        "rule": "diagnosis",
        "state": "gave-up",
        "data": {
            "steps": [{"do": "diagnose", "result": "record: the record names no la"}],
            "diagnosis": {"cause": "record", "diagnosis": "the record names no label"},
        },
    }
    undiagnosed = {**diagnosed, "data": {"steps": [{"do": "diagnose", "result": "refused: no budget"}]}}
    rows = run_js("print(caseRows(input));", {"operations.js": "caseRows"}, [diagnosed, undiagnosed])
    assert [row["problem"] for row in rows] == ["Diagnosed: the catalog record", "Cause not known"]
    assert [row["did"] for row in rows] == [
        [{"do": "diagnose", "what": "diagnose it"}],
        [{"do": "diagnose", "what": "diagnose it", "result": "refused: no budget"}],
    ]


def test_a_listed_case_is_one_row_until_it_is_opened_and_asks_for_its_jobs_then() -> None:
    """Spec page-responsiveness §5.4: the list of cases comes without the records of their jobs, and a closed
    case has no detail in the page. Opening one builds its detail and asks for its job records, once."""
    assert resolve("GET", "/cases/7") == "read"
    listed = {"id": 7, "kind": "dataset", "number": 224, "key": "rec-a", "rule": "no run", "state": "gave-up"}
    listed |= {"opened": 1.0, "updated": 5.0, "data": {"seen": "no open run"}}
    seen = run_js(
        """
        const asked = [];
        globalThis.fetch = async path => {
            asked.push(path);
            return { ok: true, text: async () => JSON.stringify({ jobs: ["issue-224/i224-e1/match-1"] }) };
        };
        const list = caseList(input, "none"), [row] = walk(list).filter(node => node.tag === "details");
        const bodies = () => walk(list).filter(node => node.attrs.class === "casebody").length;
        const links = () => walk(list).filter(node => node.tag === "a").map(a => a.attrs.href);
        const out = { closed: [bodies(), asked.length] };
        row.open = true;
        row.fire("toggle");
        row.open = false;
        row.fire("toggle");
        row.open = true;
        row.fire("toggle");
        await new Promise(setImmediate);
        print({ ...out, opened: [bodies(), asked], links: links() });
        """,
        {"operations.js": "caseList"},
        [listed],
    )
    assert seen["closed"] == [0, 0]
    assert seen["opened"] == [1, ["/cases/7"]]
    assert seen["links"] == ["#datasets/rec-a", "#job/issue-224/i224-e1/match-1"]


def test_a_case_that_came_with_its_jobs_asks_for_nothing() -> None:
    """A subject's timeline gives its cases their job records: the detail links them as they came."""
    case = {"id": 7, "kind": "dataset", "number": 224, "key": "rec-a", "rule": "no run", "state": "open"}
    case |= {"opened": 1.0, "updated": 5.0, "data": {}, "jobs": ["issue-224/i224-e1/match-1"]}
    seen = run_js(
        """
        let asked = 0;
        globalThis.fetch = async () => { asked += 1; return { ok: true, text: async () => "{}" }; };
        const detail = caseDetail(caseRows(input)[0]);
        await new Promise(setImmediate);
        print([asked, walk(detail).filter(node => node.tag === "a").map(a => a.attrs.href)]);
        """,
        {"operations.js": "caseDetail, caseRows"},
        [case],
    )
    assert seen == [0, ["#job/issue-224/i224-e1/match-1"]]


def test_page_has_a_decisions_tab() -> None:
    assert has('data-tab="decisions"') and has('data-view="decisions"')
    assert has("decisions: viewDecisions")
    for needle in ("Shadow", "agree", "awaiting a human", "overruled", 'pageOf("/decisions"'):
        assert has(needle), needle


# A DOM small enough to read. The page's modules build nodes with `el()`, so a test sees what they built: `html`
# writes a node as text, `walk`, `textOf` and `byText` look into one, and `fire` and `close` stand for a person.
FAKE_DOM = """
class FakeNode {
  constructor(tag) { this.tag = tag; this.attrs = {}; this.kids = []; this.listeners = {}; this.dataset = {}; this.checked = false; this.disabled = false; }
  setAttribute(name, value) { this.attrs[name] = value; if (name.startsWith("data-")) this.dataset[name.slice(5)] = value; }
  getAttribute(name) { return this.attrs[name] ?? null; }
  removeAttribute(name) { delete this.attrs[name]; }
  get parentNode() { return this.parent; }
  set className(value) { this.attrs.class = value; }
  addEventListener(type, fn) { (this.listeners[type] ||= []).push(fn); }
  fire(type) { (this.listeners[type] || []).forEach(fn => fn({ target: this })); }
  append(...kids) { for (const kid of kids) { if (kid instanceof FakeNode) kid.parent = this; this.kids.push(kid); } }
  prepend(...kids) { const rest = this.kids; this.kids = []; this.append(...kids, ...rest); }
  replaceChildren(...kids) { this.kids = []; this.append(...kids); }
  remove() { if (this.parent) this.parent.kids = this.parent.kids.filter(kid => kid !== this); }
  get children() { return this.kids.filter(kid => kid instanceof FakeNode); }
  get firstChild() { return this.kids[0]; }
  querySelector(selector) {
    // `details[open]`, `details.case[open]`: a fold that is open (a test sets `open`); any other selector is a class
    const fold = selector.startsWith("details") && selector.endsWith("[open]"), name = fold ? selector.slice(8, -6) : selector.slice(1);
    const named = node => !name || (node.attrs.class || "").split(" ").includes(name);
    return walk(this).slice(1).find(node => (fold ? node.tag === "details" && node.open : name) && named(node)) || null;
  }
  querySelectorAll(selector) {
    const is = selector.startsWith(".") ? node => (node.attrs.class || "").split(" ").includes(selector.slice(1)) : node => node.tag === selector;
    return walk(this).slice(1).filter(is);
  }
  showModal() {}
  close(value) { this.returnValue = value; this.fire("close"); }
}
const nodes = {};
globalThis.document = {
  body: new FakeNode("body"), createElement: tag => new FakeNode(tag), createElementNS: (space, tag) => new FakeNode(tag),
  getElementById: id => (nodes[id] ||= new FakeNode("#" + id)),
  listeners: {}, addEventListener(type, fn) { this.listeners[type] = fn; },
};
const walk = (node, found = []) => { if (typeof node === "string") return found; found.push(node); node.kids.forEach(kid => walk(kid, found)); return found; };
const textOf = node => typeof node === "string" ? node : node.kids.map(textOf).join("");
const byText = (root, text) => walk(root).find(node => node.tag === "button" && textOf(node) === text);
const escaped = text => text.replace(/&/g, "&amp;").replace(/</g, "&lt;");
const html = node => typeof node === "string" ? escaped(node)
  : `<${node.tag}${Object.entries(node.attrs).map(([k, v]) => ` ${k}="${v}"`).join("")}>${node.kids.map(html).join("")}</${node.tag}>`;
"""


def run_js(body: str, imports: dict[str, str], payload: object = None) -> Any:
    """Run `body` under node as the browser would run it: the page's own modules, imported by file name (`imports`
    maps a file to the names taken from it), over the fake DOM. The body reads `input` (the payload) and calls
    `print(value)` once; that value is returned."""
    assert NODE, "node is a test dependency: pixi provides it (pyproject.toml)"
    loads = "".join(
        f'const {{ {names} }} = await import("{(UI_DIR / file).as_uri()}");\n' for file, names in imports.items()
    )
    script = (
        'import { readFileSync } from "node:fs";\n'
        f"{FAKE_DOM}\n"
        'const input = JSON.parse(readFileSync(0, "utf8"));\n'
        "const print = value => console.log(JSON.stringify(value));\n"
        f"{loads}{body}\n"
        "process.exit(0);\n"  # a module may leave a timer running (a banner fades after 20 s)
    )
    done = subprocess.run(
        [NODE, "--input-type=module", "-e", script], input=json.dumps(payload), capture_output=True, text=True
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_the_catalog_in_use_is_named_on_the_datasets_view_with_a_link_to_that_commit() -> None:
    """Which catalog the datasets come from is said where they are listed, top right of the Datasets view: the
    commit links the catalog repo at that commit. The top bar does not carry it."""
    assert "catref" not in FILES["index.html"] and "catref" not in FILES["app.js"]
    catalog = {"ref": "2c55a495" + "0" * 32, "count": 2243, "synced_at": "2026-11-15T12:00:00+00:00"}
    linked, bare = run_js(
        "print(input.map(([catalog, repo]) => { const node = catalogLine(catalog, repo);"
        " return [textOf(node), walk(node).filter(n => n.tag === 'a').map(a => a.attrs.href), node.attrs.class]; }));",
        {"datasets.js": "catalogLine"},
        [[catalog, "o/catalog"], [catalog, None]],
    )
    words = [" ".join(text.split()) for text in (linked[0], bare[0])]  # a GitHub link carries the mark and a space
    assert words[0].startswith("Sourced from catalog: 2c55a495 · 2,243 datasets · synced ") and linked[2] == "catalog"
    assert linked[1] == [f"https://github.com/o/catalog/tree/{catalog['ref']}"]
    assert words[1] == words[0] and bare[1] == []  # no catalog repo configured: the commit is plain text
    assert has('el("div", { class: "viewhead" }, el("h2", {}, "Datasets"), catalogLine(')


def test_the_cache_page_shows_the_free_space_of_the_share() -> None:
    """Spec share-layout §5.4: one figure beside the quotas, marked while jobs wait for room, and where the share
    could not be read, that in its place."""
    script = """
    print(input.map(disk => {
      const drawn = diskMeter(disk);
      return drawn ? [textOf(drawn), html(drawn).includes("meter over")] : null;
    }));
    """
    disks = [
        {"free": 50e9, "total": 1000e9, "root": "work_root", "error": "", "short": True},
        {"free": 300e9, "total": 1000e9, "root": "work_root", "error": "", "short": False},
        {"free": 0, "total": 0, "root": "", "error": "could not be read: work_root: Stale file handle", "short": False},
        {"free": 0, "total": 0, "root": "", "error": "", "short": False},
        None,
    ]
    short, room, unread, unset, absent = run_js(script, {"operations.js": "diskMeter"}, disks)
    assert short[1] and "work_root" in short[0] and "50.0 GB free" in short[0] and "jobs wait" in short[0]
    assert not room[1] and "700.0 GB of 1.0 TB" in room[0] and "jobs wait" not in room[0]
    assert "could not be read: work_root: Stale file handle" in unread[0] and not unread[1]
    assert unset is None and absent is None
    assert 'load("/meta")' in FILES["operations.js"]  # the reading is of now, not of the page's first load


def test_every_file_the_page_loads_is_one_of_its_own() -> None:
    """index.html links app.css and boots app.js; a module imports only modules beside it, and never in a circle:
    a module can be read, and imported by a test, without the modules above it."""
    index = FILES["index.html"]
    assert '<link rel="stylesheet" href="/ui/app.css">' in index and 'import { boot } from "/ui/app.js"' in index
    assert index.count("<script") == 1 and "<style" not in index
    modules = {name: text for name, text in FILES.items() if name.endswith(".js")}
    needs = {
        name: set(re.findall(r'^(?:import|\} from) .*"\./([\w.]+)";$', text, re.M)) for name, text in modules.items()
    }
    assert not re.search(r'\bimport\(|from "(?!\./)', "\n".join(modules.values())), "an import from somewhere else"
    for name, wanted in needs.items():
        assert wanted <= set(modules), (name, wanted - set(modules))
        assert resolve("GET", f"/ui/{name}") == "read"
    ordered: list[str] = []
    while len(ordered) < len(modules):  # each pass places the modules whose imports are all placed
        ready = [name for name in modules if name not in ordered and needs[name] <= set(ordered)]
        assert ready, f"modules import each other in a circle: {sorted(set(modules) - set(ordered))}"
        ordered += ready
    assert ordered[0] in ("dom.js", "spec.js") and ordered[-1] == "app.js"


def rendered(*bodies: str) -> list[str]:
    """What the page's `markdown()` builds for each timeline body, as HTML text (a string child is a text node)."""
    return run_js("print(input.map(body => markdown(body).map(html).join('')));", {"markdown.js": "markdown"}, bodies)


def test_every_title_shows_in_the_pages_tooltip() -> None:
    """The pointer over a node brings up the page's tooltip with the nearest help: a node's own lines, else a
    `title`, which leaves the attribute so that the browser shows no box of its own."""
    out = run_js(
        """
        const tip = document.getElementById("tip");
        tip.style = {};
        globalThis.window = { innerWidth: 1000, innerHeight: 800 };
        const over = target => document.listeners.pointerover({ target, clientX: 0, clientY: 0 });
        const inner = el("span", {}, "size"), head = el("th", { title: "Its size.\\nOn disk." }, inner);
        const state = pill("servable", "pool"), bare = el("p", {}, "text");
        el("div", {}, head, el("td", { title: "the cell's" }, state), bare);
        over(inner);
        const titled = [textOf(tip), tip.kids.length, head.attrs.title ?? null, head.attrs["aria-description"]];
        over(state);
        const own = textOf(tip).startsWith("servable ");
        over(bare);
        print([titled, own, tip.hidden]);
        """,
        {"dom.js": "el, pill"},
    )
    assert out == [["Its size.On disk.", 2, None, "Its size.\nOn disk."], True, True]


def test_every_column_and_button_says_what_it_is() -> None:
    """A table's column says what it holds on its header's hover (its own `title`, else the shared COLUMN_HELP by
    its label), and every button what pressing it does."""
    shared = set(run_js("print(Object.keys(COLUMN_HELP))", {"table.js": "COLUMN_HELP"}))
    for name, text in FILES.items():
        if not name.endswith(".js"):
            continue
        for found in re.finditer(r'label: "([^"]+)"', text):
            column = text[found.end() : text.find("cell:", found.end())]
            assert found[1] in shared or "title:" in column, (name, found[1])
        for found in re.finditer(r'el\(\s*"button",\s*\{', text):
            depth, end = 1, found.end()
            while depth:  # the attributes: up to the brace that closes them
                depth += {"{": 1, "}": -1}.get(text[end], 0)
                end += 1
            attrs = text[found.end() : end]
            assert "title" in attrs or "...dialog." in attrs, (name, attrs[:80])


def test_servable_counts_read_train_val_test() -> None:
    """The splits of a servable count read train, val, test, whatever order the server sent them in."""
    out = run_js(
        "print(servableText(input))", {"buffers.js": "servableText"}, {"test": 1, "extra": 4, "train": 2, "val": 3}
    )
    assert out == "train 2 · val 3 · test 1 · extra 4"


def test_the_plan_step_shows_the_plan_of_the_newest_round_only() -> None:
    """The plan is found by its marker and its round, whatever its text says: the newest plan entry of the newest
    round (a plan posted again without the dropped datasets is newer), and none while that round has no plan, even
    when an earlier round has one."""
    marker = "<!-- mia-buffers: {} -->"
    earlier = [
        {"marker": marker.format("stage r1 planning"), "round": "r1", "body": "planning"},
        {"marker": marker.format("plan r1"), "round": "r1", "body": "**Plan** for `x`: the first round's"},
        {"marker": "<!-- mia: action 2 -->", "round": None, "body": "**Action:** `go`"},
        {"marker": marker.format("stage r2 planning"), "round": "r2", "body": "planning"},
    ]
    planned = [
        {"marker": marker.format("plan r2"), "round": "r2", "body": "reworded: the second round's"},
        {"marker": marker.format("plan r2 minus 0a1b2c3d"), "round": "r2", "body": "the second round's, minus one"},
        {"marker": marker.format("result r2 sourcing 1"), "round": "r2", "body": "**Plan** for nothing: a result"},
    ]
    body = "print([input.earlier, [...input.earlier, ...input.planned]].map(e => roundPlan(e)?.body ?? null));"
    shown = run_js(body, {"flow.js": "roundPlan"}, {"earlier": earlier, "planned": planned})
    assert shown == [None, "the second round's, minus one"]


def test_a_buffers_timeline_says_how_many_datasets_never_which() -> None:
    """The step above the timeline lists the datasets. An entry about one dataset is left out; a plan and a staged
    board lose their table, a result its fold of jobs and its list of what is servable, whose length stays."""
    marker = "<!-- mia-buffers: {} -->"
    entries = [
        {"marker": marker.format("plan r"), "body": "2 in the pool.\n\n| id | weight |\n|---|---|\n| `a` | 1 |"},
        {"marker": marker.format("dataset r a servable"), "body": "`a` is servable"},
        {
            "marker": marker.format("result r sourcing 1"),
            "body": "Datasets of the pool: 2 servable.\n\n<details><summary>5 jobs</summary>\n\n**Jobs:** x\n\n</details>",
        },
        {"marker": marker.format("result r staged 1"), "body": "Servable now:\n- `a`\n- `b`\n\nthe end"},
        {"marker": "<!-- mia: action 1 -->", "body": "**Action:** `go`\n\n- kept"},
    ]
    shown = run_js(
        "print(walk(bufferTimeline(input)).filter(n => n.attrs.class === 'md').map(n => n.kids.map(html).join('')));",
        {"flow.js": "bufferTimeline"},
        entries,
    )
    assert shown == [  # newest first
        "<p><strong>Action:</strong> <code>go</code></p><ul><li>kept</li></ul>",
        "<p>Servable now: 2</p><p>the end</p>",
        "<p>Datasets of the pool: 2 servable.</p>",
        "<p>2 in the pool.</p>",
    ]


def test_the_heading_says_the_state_of_the_version_shown_and_the_serve_step_is_about_it() -> None:
    flow = squeezed(FILES["flow.js"])
    # the heading, which every step shows: the state beside the name is the buffer's only while it has no version
    assert has('!subject ? pill("not saved", "") : shown.version ? null : stagePill(subject.stage)', flow)
    assert has('"Version: ", el("span", { class: "mono" }, version.id)', flow)
    # the menu of versions is at the right, before Actions…
    assert has('{ class: "headright" }, shown.version ? versionMenu(subject, versions) : null, el( "details"', flow)
    serve = flow[flow.index("functionserveStep(") : flow.index("constSTEP_VIEWS")]
    assert serve.index("buttons,") < serve.index('"Thisversion"')  # the step's buttons are above its cards
    assert has("version ? includedCard(subject, version, redraw) : null", serve)
    # the step is about the version shown: when a training run last drew from it, and the buffer's newer serving
    # version when there is one. Its state is the pill in the heading: the step names no state of its own
    assert has("newer = version && subject.serving && subject.serving !== version.id ? subject.serving : null", serve)
    # each sentence is spread into the paragraph: `el` appends a child as it is, and an array would print as text
    assert has(
        '...(version.consumers_seen ? ["A training run last drew from it ", when(version.consumers_seen), "."]', serve
    )
    assert has("...(newer ? [", serve)
    assert has('el("a", { href: versionHash(subject, newer) }', serve) and "idle" not in serve
    assert has('shown.live && subject.actions.includes("go")', serve)  # a new version is planned from the live one
    assert has('can: x => x.status === "servable"', flow) and has("() => ({ included: 1 })", flow)


def test_a_bare_url_ends_before_the_punctuation_that_follows_it() -> None:
    (said,) = rendered(
        "snippet PR https://github.com/o/r/pull/44: closed. See https://a.org/x?y=1, then (https://b.org)."
    )
    assert 'href="https://github.com/o/r/pull/44"' in said and "</a>: closed" in said
    assert 'href="https://a.org/x?y=1"' in said and 'href="https://b.org"' in said


def test_the_page_says_which_workers_are_away_until_they_are_back() -> None:
    healths = [
        {"temporal": True, "queues": {"mia-data": True, "snippets": False, "autodev": False}},
        {"temporal": True, "queues": {"mia-data": True, "snippets": False}},
        {"temporal": True, "queues": {"mia-data": True}},
        {"temporal": False, "queues": {}},
    ]
    both, one, none, no_temporal = run_js(
        "print(input.map(health => downLines(health)));", {"api.js": "downLines"}, healths
    )
    assert len(both) == 1 and both[0].startswith(
        "No worker is running for snippets, autodev: nothing that waits on them"
    )
    assert both[0].endswith("pixi run mia restart snippets autodev") and "waits on it is" in one[0]
    assert none == [] and len(no_temporal) == 1 and no_temporal[0].startswith("Temporal does not answer")
    # the lines are replaced by each check, never faded, and the check repeats
    assert has('$("down").replaceChildren(') and has(
        "setInterval(() => { checkHealth(); overviewMinute(); }, HEALTH_MS)"
    )


def test_needs_you_is_narrowed_by_toggle_buttons_not_a_drop_down() -> None:
    view = squeezed(FILES["overview.js"])
    assert (
        has('"aria-pressed": String(kind === needsKind)', view)
        and not has("<select", view)
        and not has('"select"', view)
    )
    assert has(
        'pageOf("/subjects", "subjects", () => ({ status: "needs human", ...(needsKind ? { kind: needsKind } : {}) }))',
        view,
    )
    assert has('["", "All"], ["dataset", "Datasets"], ["buffer", "Buffers"], ["prep", "Requests"]')
    assert has('.toggles .btn[aria-pressed="true"]')


def test_a_staged_buffer_offers_stage_again_in_its_actions_menu() -> None:
    """A round at `staged` takes a go, and no step has a button for it there: the Actions menu offers it as
    Stage again, a go that does not stop at the plan. At every other stage the go keeps its button on a step."""
    from mia_buffers.config import STAGE_ACTIONS

    assert "go" in STAGE_ACTIONS["staged"][1]
    buttons, elsewhere = run_js(
        """
        const subject = { kind: "buffer", key: "b", number: 7, stage: "staged", revision: 9, asked: null,
                          actions: ["approve", "go", "cancel"] };
        const bar = actionBar(subject, () => {}, ownButtons(subject.stage));
        const buttons = walk(bar).filter(node => node.tag === "button").map(node => [textOf(node), node.attrs.title]);
        print([buttons, input.map(stage => ownButtons(stage).includes("go"))]);
        """,
        {"actions.js": "actionBar", "steps.js": "ownButtons"},
        [stage for stage in STAGE_ACTIONS if stage != "staged"],
    )
    assert [word for word, _ in buttons] == ["Stage again", "Cancel the round"]
    assert "reused" in buttons[0][1] and "without stopping at the plan" in buttons[0][1]
    assert all(elsewhere)
    assert has("head(subject, versions, redraw, ownButtons(subject?.stage))")
    assert count("plan_first: true") == 1  # the menu's go carries none


def test_a_dataset_at_review_offers_a_restart_beside_its_verdicts() -> None:
    from mia_data.config import STAGE_ACTIONS

    assert "go" in STAGE_ACTIONS["review"][1]
    order, word = run_js(
        'print([ACTION_ORDER, actionWord({ kind: "dataset", stage: "review" }, "go")]);',
        {"actions.js": "ACTION_ORDER, actionWord"},
    )
    assert word == "Restart"
    assert order.index("approve") < order.index("reject") < order.index("resume") < order.index("go")
    assert order.index("go") < order.index("cancel")


def test_a_timeline_entry_is_rendered_as_markdown() -> None:
    stage, spec, plan, notes = rendered(
        "**Stage:** `buffer:planning`\n\n**Folders:** [Workspace](https://files.example/w) · [Staged](https://files.example/s)\n\n"
        "<!-- mia-buffers: stage i1-e2 planning -->",
        "**Action:** `go` by `page`\n\n````yaml\nname: x\nselect:\n  paths: [datasets/**]\n```\n**not bold**\n````\n",
        "1 in the pool.\n\n| id | weight |\n|---|---:|\n| `rec-a` | 1.000 |\n| `rec-b` |  |\n\nafter",
        "## Why\nfirst line\nsecond *line*\n- one\n- two https://example.org/x\n\n> the masks\n> are shifted",
    )
    assert stage == (
        "<p><strong>Stage:</strong> <code>buffer:planning</code></p>"
        '<p><strong>Folders:</strong> <a href="https://files.example/w" target="_blank" rel="noopener">Workspace</a>'
        ' · <a href="https://files.example/s" target="_blank" rel="noopener">Staged</a></p>'
    )  # the marker comment is not shown
    assert spec == (
        "<p><strong>Action:</strong> <code>go</code> by <code>page</code></p>"
        "<pre><code>name: x\nselect:\n  paths: [datasets/**]\n```\n**not bold**</code></pre>"
    )  # a fence closes only on one as long as it opened; nothing inside it is markdown
    assert plan == (
        '<p>1 in the pool.</p><div class="tablewrap"><table class="plain">'
        '<thead><tr><th>id</th><th class="num">weight</th></tr></thead>'
        '<tbody><tr><td><code>rec-a</code></td><td class="num">1.000</td></tr>'
        '<tr><td><code>rec-b</code></td><td class="num"></td></tr></tbody>'
        "</table></div><p>after</p>"
    )  # a column whose rule ends in a colon is right-aligned
    assert notes == (
        "<h4>Why</h4><p>first line<br></br>second <em>line</em></p>"
        '<ul><li>one</li><li>two <a href="https://example.org/x" target="_blank" rel="noopener">https://example.org/x</a></li></ul>'
        "<blockquote><p>the masks<br></br>are shifted</p></blockquote>"
    )


def test_a_link_to_github_carries_the_github_mark() -> None:
    (body,) = rendered(
        "see [the PR](https://github.com/o/r/pull/3) and https://github.com/o/r/issues/4 "
        "but not https://github.com.evil.example/x"
    )
    assert body.count("<svg") == 2
    assert '<a href="https://github.com/o/r/pull/3" target="_blank" rel="noopener"><svg' in body
    assert "</svg> the PR</a>" in body
    assert "</svg> https://github.com/o/r/issues/4</a>" in body
    assert '<a href="https://github.com.evil.example/x" target="_blank" rel="noopener">https://github.com.evil' in body


def test_a_file_inside_a_zip_links_to_the_zip() -> None:
    """`<file url>::<member or glob>` is the harness's address of a file inside a zip or a directory: no host
    serves it, so the link opens the part before `::` and its text stays the whole address."""
    member, glob, plain, ipv6 = run_js(
        "print(input.map(url => html(link(url, url))));",
        {"dom.js": "link"},
        [
            "https://zenodo.org/records/1/files/data.zip::data/sub-10/a.ome.tif",
            "https://host.example/TIFs/::*.tif",
            "https://host.example/a.tif",
            "http://[::1]/data.zip::a.tif",
        ],
    )
    assert '<a href="https://zenodo.org/records/1/files/data.zip" ' in member
    assert ">https://zenodo.org/records/1/files/data.zip::data/sub-10/a.ome.tif</a>" in member
    assert '<a href="https://host.example/TIFs/" ' in glob and ">https://host.example/TIFs/::*.tif</a>" in glob
    assert '<a href="https://host.example/a.tif" ' in plain
    assert '<a href="http://[::1]/data.zip" ' in ipv6


def test_a_rounds_crops_are_pictures_served_by_this_origin() -> None:
    """A round's crops table names its images by buffer-api's gallery route, or in an older entry by a file of
    the gallery branch on GitHub: each one is shown from buffer-api's own route, whatever host the URL names.
    Any other image is a link, never a picture loaded from somewhere else."""
    sha = "c" * 40
    local = f"/gallery/i7-e99/{sha}/i7-e99-b0-000"
    (served,) = rendered(
        f"| raw | overlay |\n|---|---|\n| ![raw](http://svc:8765{local}/raw.png) | ![overlay](https://mia.example{local}/overlay.png) |\n"
    )
    for name in ("raw", "overlay"):
        assert (
            f'<img class="crop" src="{local}/{name}.png" loading="lazy" alt="{name} of crop i7-e99-b0-000">' in served
        )
    assert "svc" not in served and "mia.example" not in served
    gallery = f"https://github.com/o/data/blob/galleries/galleries/rec-1/i7-e99/{sha}/i7-e99-b0-000"
    table, other = rendered(
        "<details><summary>2 crops</summary>\n\n| raw | overlay | caption |\n|---|---|---|\n"
        f"| ![raw]({gallery}/raw.png?raw=true) | ![overlay]({gallery}/overlay.png?raw=true) | i7-e99-b0-000 · z=3 |\n"
        "\n</details>\n\nafter the fold",
        "![logo](https://tracker.example/pixel.png) and ![raw](https://github.com/o/data/blob/galleries/x/raw.png?raw=true)",
    )
    local = f"/gallery/i7-e99/{sha}/i7-e99-b0-000"
    assert table.startswith("<details><summary>2 crops</summary><div") and "<p>after the fold</p>" in table
    assert "&lt;" not in table and "!" not in table and "github.com" not in table
    for name in ("raw", "overlay"):
        assert f'<a href="{local}/{name}.png" target="_blank" rel="noopener"' in table
        assert f'<img class="crop" src="{local}/{name}.png" loading="lazy" alt="{name} of crop i7-e99-b0-000">' in table
    assert "<img" not in other and "!" not in other
    assert '<a href="https://tracker.example/pixel.png" target="_blank" rel="noopener">logo</a>' in other


def test_a_judges_findings_show_the_crops_they_name_behind_a_fold() -> None:
    """A findings table names crops by id: the timeline gives `markdown` where each crop's pictures are, read from
    the crops tables before it, and the findings are folded like a crops table. Only the newest fold starts open."""
    sha = "c" * 40
    gallery = f"https://github.com/o/data/blob/galleries/galleries/rec-1/i7-e99/{sha}/i7-e99-b0-000"
    crops = (
        "| raw | overlay | caption |\n|---|---|---|\n"
        f"| ![raw]({gallery}/raw.png?raw=true) | ![overlay]({gallery}/overlay.png?raw=true) | i7-e99-b0-000 |\n"
    )
    judge = (
        "**Crop judge:** `approve`\n\n| item | severity | note |\n|---|---|---|\n"
        "| i7-e99-b0-000 | ok | sharp membranes |\n| binding | suspect | no crop of this name |\n"
        "| i7-e99-b0-000 | bad | labels shifted |\n"
    )
    pictured, plain = run_js(
        "const [crops, judge] = input, show = nodes => nodes.map(html).join('');\n"
        "print([show(markdown(judge, cropsOf(crops, {}))), show(markdown(judge))]);",
        {"markdown.js": "markdown, cropsOf"},
        [crops, judge],
    )
    local = f"/gallery/i7-e99/{sha}/i7-e99-b0-000"
    assert pictured.startswith(
        "<p><strong>Crop judge:</strong> <code>approve</code></p><details><summary>3 findings</summary>"
    )
    assert "<th>overlay</th><th>item</th><th>severity</th><th>note</th>" in pictured and "raw.png" not in pictured
    # `ok` is plain; `suspect` and `bad` colour the word, and the picture's border with it
    picture = f'src="{local}/overlay.png" loading="lazy" alt="overlay of crop i7-e99-b0-000">'
    assert f'<img class="crop" {picture}' in pictured and "<td>ok</td>" in pictured
    assert f'<img class="crop sev-bad" {picture}' in pictured
    assert '<td><span class="sev-bad">bad</span></td><td class="wrap">labels shifted</td>' in pictured  # a note wraps
    # a finding about something that is no crop has no picture, and a timeline with no crops table adds no column
    assert '<tr><td></td><td>binding</td><td><span class="sev-suspect">suspect</span></td>' in pictured
    assert "<img" not in plain and "<details><summary>3 findings</summary>" in plain and "<th>overlay</th>" not in plain
    assert has("markdown(text, cropsOf(entry.body, crops), skips?.(entry))")
    assert has('own.filter(fold => !fold.getAttribute("class")).forEach((fold, n) => { fold.open = n === 0; });')


def test_a_github_issue_is_the_mark_with_a_tooltip() -> None:
    """No link to GitHub is spelled out in words ("log on GitHub"): it is the mark, and the tooltip says what it is."""
    assert not has("log on GitHub") and not has("ghIssue")
    assert has("a copy of the timeline that is no longer written")


def test_the_gist_of_an_entry_is_its_sentence_cut_between_words() -> None:
    """The line under the lifecycle says what the newest entry says: the sentence under a stage's or a result's
    heading (the diagram shows the stage), the heading too for any other entry, never the folders or a table. A
    long one is cut between two words and never inside a link or a code span."""
    long_url = "https://github.com/o/r/pull/44"
    bodies = [
        "**Stage:** `data:developing`\n\nautodev is writing the snippet in issue #84\n\n**Folders:** [W](https://x.org/w)\n\n<!-- m -->",
        "**Stage:** `data:review`\n\n**Snippet PR:** https://x.org/pull/1\n\n**Folders:** [W](https://x.org/w)",
        "**Crop judge:** `reject`\n\nThe labels are empty.\n\n| item | severity | note |\n|---|---|---|\n| a | bad | b |",
        "**Action:** `reject` by `page`\n\n> the masks are empty",
        "**Result:** `data:matching`\n\nMatched: a reader fits. The agent's reasons:\n- raw: the sample\n\n**Jobs:** [m](https://x.org/#job/m)",
        f"**Result:** `data:developing`\n\n**blocked**: one two three snippet PR {long_url}: closed",
        "Refused `data:go`: busy, ignored: a round is already running.",
        "",
    ]
    stage, bare, judge, action, listed, cut, plain, empty = run_js(
        "print(input.map(body => gist(body, 40)));", {"markdown.js": "gist"}, bodies
    )
    assert stage == {"text": "autodev is writing the snippet in issue…", "cut": True}
    assert bare == {"text": "**Stage:** `data:review`", "cut": False}
    assert judge == {"text": "**Crop judge:** `reject` · The labels…", "cut": True}
    assert action == {"text": "**Action:** `reject` by `page` · the…", "cut": True}
    assert listed == {"text": "Matched: a reader fits. The agent's…", "cut": True}
    assert cut == {"text": "**blocked**: one two three snippet PR…", "cut": True}  # the link is not cut in two
    assert plain["text"].startswith("Refused `data:go`: busy,") and empty == {"text": "", "cut": False}
    (whole,) = run_js("print(input.map(body => gist(body)));", {"markdown.js": "gist"}, bodies[:1])
    assert whole == {"text": "autodev is writing the snippet in issue #84", "cut": False}
    # the subject's page shows it under the lifecycle, with a link down to the timeline
    assert has("parts.push(latestLine(entries, () => log))") and has("timeline().scrollIntoView(")


def timeline_entries(*rows: tuple[str, str, str | None, str | None, str]) -> list[dict]:
    """Timeline entries as buffer-api serves them, from (minute, marker words, round, stage, body), oldest first."""
    return [
        {
            "seq": seq,
            "at": f"2026-12-11T16:{minute}:00+00:00",
            "marker": f"<!-- {'mia' if words.split()[0] in ('action', 'repair') else 'mia-data'}: {words} -->",
            "round": round_id,
            "stage": stage,
            "body": body,
        }
        for seq, (minute, words, round_id, stage, body) in enumerate(rows, start=1)
    ]


# a round that stopped, was resumed by the repair agent and stopped again, then a round a person started
MARBURG = timeline_entries(
    ("00", "action 1", None, None, "**Action:** `go` by `page`"),
    ("01", "stage r1 matching", "r1", "matching", "**Stage:** `data:matching`\n\nAn agent looks for a reader."),
    ("03", "result r1 matching 1", "r1", "blocked", "**Result:** `data:matching`\n\n**blocked**: the link is dead"),
    ("10", "repair 7 start", None, None, "**Repair agent:** stopped at `blocked`. Doing: resume it."),
    ("10", "action 2", None, None, "**Action:** `resume` by `repair`"),
    ("10", "resume r1 2", None, None, "Resumed by repair: the pins are kept; the match runs again."),
    ("10", "stage r1 matching 2", "r1", "matching", "**Stage:** `data:matching`\n\nAn agent looks for a reader."),
    ("12", "result r1 matching 2", "r1", None, "**Result:** `data:matching`\n\n**blocked**: still dead"),
    ("12", "stage r1 debugging", "r1", "debugging", "**Stage:** `data:debugging`\n\nA new round starts."),
    ("17", "result r1 debugging 1", "r1", None, "**Result:** `data:debugging`\n\nA new round follows."),
    ("17", "action 3", None, None, "**Action:** `go` by `debugger`"),
    ("18", "stage r2 matching", "r2", "matching", "**Stage:** `data:matching`\n\nAn agent looks for a reader."),
    ("20", "result r2 matching 1", "r2", "blocked", "**Result:** `data:matching`\n\n**blocked**: a fix was written"),
    ("30", "repair 9 needs", None, None, "**Repair agent:** could not repair this: correct the record"),
    ("40", "action 4", None, None, "**Action:** `shelve` by `page`"),
)
MARBURG_ACTIONS = [
    {"id": 1, "action": "go", "actor": "page", "payload": {}},
    {"id": 2, "action": "resume", "actor": "repair", "payload": {}},
    {"id": 3, "action": "go", "actor": "debugger", "payload": {"note": "look at the link"}},
    {"id": 4, "action": "shelve", "actor": "page", "payload": {}},
]


def test_a_stage_pass_is_one_row_of_the_timeline() -> None:
    """The action that starts a pass, the note of its resume, the pass's start and its result are one row, which
    stands where its newest entry does. Every other entry is a row of its own, and so is an action no pass
    follows. Which entries belong together is read from their markers and the subject's actions, never from a
    body."""
    rows = run_js(
        "print(rowsOf(input[0], input[1]).map(row => row.start ? [row.round, row.stage, row.asked?.action ?? null,"
        " row.before.map(e => e.seq), row.start.seq, row.result?.seq ?? null, row.next ?? null] : row.entries[0].seq));",
        {"subjects.js": "rowsOf"},
        [MARBURG, MARBURG_ACTIONS],
    )
    assert rows == [
        ["r1", "matching", "go", [1], 2, 3, None],  # it rests at the stage its result names
        4,
        ["r1", "matching", "resume", [5, 6], 7, 8, "debugging"],  # the result names no stage: the pass that follows
        ["r1", "debugging", None, [], 9, 10, None],
        ["r2", "matching", "go", [11], 12, 13, None],
        14,
        15,  # an action that starts no pass
    ]
    # a pass with entries written while it ran stands above them once it has its result, and an action that ends
    # a pass at rest starts none
    long = timeline_entries(
        ("00", "stage r1 testing", "r1", "testing", "**Stage:** `data:testing`"),
        ("05", "test r1 abc", None, None, "Crops at `abc`: **passed**"),
        ("06", "action 5", None, None, "**Action:** `cancel` by `page`"),
        ("07", "result r1 testing 1", "r1", "cancelled", "**Result:** `data:testing`\n\n**cancelled**"),
    )
    cancel = [{"id": 5, "action": "cancel", "actor": "page", "payload": {}}]
    order = run_js(
        "print(rowsOf(input[0], input[1]).map(row => row.start ? [row.start.seq, row.result.seq, row.asked] : row.entries[0].seq));",
        {"subjects.js": "rowsOf"},
        [long, cancel],
    )
    assert order == [2, 3, [1, 4, None]]
    # an action the subject's list does not hold is never guessed from its entry: it stays a row
    assert run_js("print(rowsOf(input).length);", {"subjects.js": "rowsOf"}, MARBURG[:2]) == 2
    # a request's stage entries say `prep` before their words
    prep = [{**MARBURG[1], "marker": "<!-- mia-buffers: prep stage p1 requested -->"}]
    assert run_js("print(rowsOf(input)[0].stage);", {"subjects.js": "rowsOf"}, prep) == "requested"


def test_a_round_is_a_fold_and_only_the_newest_is_open() -> None:
    """The timeline shows each round under one line that says where it left the subject and what that entry
    says; the newest round is open, an earlier one opens on a click and stays as a person left it. A pass's row
    names its stage, who started it, where it went and how long it took, shows its result without the heading,
    and keeps its start under a fold."""
    script = (
        "const log = timelineCard(input[0], null, input[1]);\n"
        "const rounds = walk(log).filter(node => node.attrs.class === 'round');\n"
        "const heads = rounds.map(fold => textOf(fold.kids[0]));\n"
        "const firsts = rounds.map(fold => fold.kids.slice(1).map(row => textOf(row.kids[0])));\n"
        "const newest = rounds[0].kids[3], resumed = rounds[1].kids[2];\n"
        "const went = [];\n"
        "log.rows.get(7).scrollIntoView = () => went.push(rounds[1].open);\n"
        "const before = rounds.map(fold => fold.open);\n"
        "showEntry(log, input[0][6]);\n"
        "rounds[1].open = false; rounds[1].kids[0].listeners.click[0]();\n"  # a person opens the older round
        "const again = walk(timelineCard(input[0], null, input[1])).filter(node => node.attrs.class === 'round');\n"
        "print({ heads, firsts, before, went, again: again.map(fold => fold.open), same: log.rows.get(5) === log.rows.get(8),\n"
        "  newest: newest.kids.map(textOf), resumed: resumed.kids.map(html) });"
    )
    out = run_js(script, {"subjects.js": "timelineCard, showEntry"}, [MARBURG, MARBURG_ACTIONS])
    words = lambda text: " ".join(text.split())  # noqa: E731
    assert [words(head).split(" · ", 1)[1] for head in out["heads"]] == [
        "r2 · blocked · a fix was written",  # the stage's word is said once
        "r1 · debugging · A new round follows.",  # what its newest pass said
    ]
    # newest first, in a round too; times are told as the page tells them, so only what follows them is compared
    rows = [[words(first).split(" · ", 1)[-1] for first in firsts] for firsts in out["firsts"]]
    assert rows[0][2] == "matching (go by debugger) → blocked after 2 min"
    assert rows[1][0] == "debugging → after 5 min"
    assert rows[1][1] == "matching (resume by repair) → debugging after 2 min"
    assert rows[1][3] == "matching (go by page) → blocked after 2 min"
    assert out["before"] == [True, False] and out["went"] == [True]  # going to an entry opens its round
    assert out["again"] == [True, True] and out["same"]  # the opened round stays open over a redraw
    # the result without its heading, then the fold of how it started: the action's note, then the start
    assert out["newest"][1] == "blocked: a fix was written"
    assert words(out["newest"][2]).startswith("how it startedAction: go by debugger")
    assert "Result:" not in "".join(out["newest"]) and "Stage:" not in "".join(out["newest"])
    start = out["resumed"][2]
    assert start.startswith('<details class="started"><summary>how it started</summary>')
    assert "Resumed by repair: the pins are kept" in start and "An agent looks for a reader." in start
    assert "<strong>Action:</strong>" not in start  # the row's first line said who asked
    # an entry before any round is not folded, and a timeline's own folds are left to the entries'
    assert has("if (!round) return nodes;") and has("folds.get(fold.round) ?? n === 0")


def test_a_long_result_leads_with_what_it_comes_to() -> None:
    """A result too long to read at a glance is shown as the paragraph that says what it comes to: the one a
    round labels `What it needs`, else its first. The rest, the evidence and the history, is under a fold of the
    row. A short result is shown whole, and so is one that begins with a fold or a table."""
    history = ("**blocked**: **Debugger:** " + "the same story again. " * 40).strip()
    needs = "**What it needs:** put the working link into the record."
    bullets = "- first read\n- second read"
    jobs = "**Jobs:** [advise-1](https://page.example/#job/a)"
    fold = "<details><summary>2 crops</summary>\n\n**What it needs:** nothing, this is a caption\n\n</details>"
    bodies = [
        "\n\n".join((history, needs, bullets, jobs)),
        "\n\n".join(("**blocked**: match blocked: the link is dead.", "- " + "evidence " * 100, jobs)),
        "**blocked**: the link is dead\n\n" + jobs,
        "\n\n".join((fold, history)),
        "\n\n".join(("**failed**: the crop job failed.", fold, history)),
    ]
    told, match, short, folded, later = run_js(
        "print(input.map(body => leadOf(body)));", {"markdown.js": "leadOf"}, bodies
    )
    assert told == {"lead": needs, "rest": "\n\n".join((history, bullets, jobs))}
    assert match["lead"] == "**blocked**: match blocked: the link is dead." and match["rest"].endswith(jobs)
    assert short == {"lead": bodies[2], "rest": ""} and folded == {"lead": bodies[3], "rest": ""}
    assert later["lead"] == "**failed**: the crop job failed."  # a label inside a fold is no paragraph of the result
    # the row: the lead, then the rest under a fold that no redraw opens, then how the pass started
    entries = timeline_entries(
        ("00", "stage r1 matching", "r1", "matching", "**Stage:** `data:matching`\n\nAn agent looks for a reader."),
        ("03", "result r1 matching 1", "r1", "blocked", "**Result:** `data:matching`\n\n" + bodies[0]),
    )
    script = (
        "const log = timelineCard(input), round = walk(log).find(node => node.attrs.class === 'round');\n"
        "const row = round.kids[1], rest = row.kids[2];\n"
        "print([textOf(round.kids[0]), textOf(row.kids[1]), rest.attrs.class, textOf(rest.kids[0]),\n"
        "  textOf(rest).includes('the same story again') && textOf(rest).includes('advise-1'), !!rest.open,\n"
        "  row.kids[3].attrs.class]);"
    )
    summary, shown, kind, label, holds, opened, after = run_js(script, {"subjects.js": "timelineCard"}, entries)
    assert summary.endswith("r1 · blocked · What it needs: put the working link into the record.")
    assert shown == "What it needs: put the working link into the record."
    assert [kind, label, holds, opened, after] == ["rest", "the rest of the result", True, False, "started"]


def test_a_repair_case_is_one_row_of_the_timeline() -> None:
    """Everything the repair agent wrote about one case is one row, where its newest entry stands: the problem,
    how the case ended, what its diagnosis found, what the agent did to the subject and what it takes, with the whole
    case under a fold. That it diagnosed says nothing, so the row says the finding instead. The case is the subject's
    own, read by its id in the entries' markers; entries of a case the page was not given stay rows."""
    entries = timeline_entries(
        ("00", "stage r1 matching", "r1", "matching", "**Stage:** `data:matching`"),
        ("03", "result r1 matching 1", "r1", "blocked", "**Result:** `data:matching`\n\n**blocked**: dead link"),
        ("10", "repair 7 start", None, None, "**Repair agent:** stopped at `blocked`. Doing: resume it."),
        ("10", "stage r1 matching 2", "r1", "matching", "**Stage:** `data:matching`"),
        ("12", "result r1 matching 2", "r1", "blocked", "**Result:** `data:matching`\n\n**blocked**: still dead"),
        ("30", "repair 7 diagnosis 1", None, None, "**Repair agent:** Diagnosis (record): the link is dead."),
        ("31", "repair 7 needs", None, None, "**Repair agent:** could not repair this: correct the record"),
        ("40", "repair 8 start", None, None, "**Repair agent:** a case the page was not given"),
    )
    case = {
        "id": 7,
        "kind": "dataset",
        "number": 1,
        "key": "rec-a",
        "rule": "record gap",
        "state": "gave-up",
        "opened": 1797000000,
        "updated": 1797000600,
        "jobs": ["repair/7/diagnose-1"],
        "data": {
            "seen": "stopped at blocked",
            "needs": "correct the `record`",
            "diagnosis": {"cause": "record", "diagnosis": "the link is dead"},
            "steps": [
                {"do": "go", "result": "action 5", "at": 1797000100},
                {"do": "diagnose", "result": "record: the link is dead", "at": 1797000200},
                {"do": "needs", "text": "correct the record", "result": "left to a person"},
            ],
        },
    }
    rows = run_js(
        "print(rowsOf(input[0], [], input[1]).map(row => row.case ? ['case', row.case.id, row.entries.map(e => e.seq)]"
        " : row.start ? row.start.seq : row.entries[0].seq));",
        {"subjects.js": "rowsOf"},
        [entries, [case]],
    )
    assert rows == [1, 4, ["case", 7, [3, 6, 7]], 8]  # it stands above the pass it resumed, and case 8 is no row of it
    script = (
        "const log = timelineCard(input[0], null, [], input[1]);\n"
        "const row = log.rows.get(7), fold = row.kids[2];\n"
        "print([log.rows.get(3) === row, textOf(row.kids[0]), row.kids[1].kids.map(textOf), fold.attrs.class,\n"
        "  textOf(fold.kids[0]), textOf(fold), !!fold.open, textOf(log).includes('Doing: resume it')]);"
    )
    same, head, said, kind, label, whole, opened, repeated = run_js(
        script, {"subjects.js": "timelineCard"}, [entries, [case]]
    )
    assert same and " ".join(head.split()).endswith("· Repair agent · Catalog record is incomplete · gave up")
    assert said == [
        "Cause: the catalog record. the link is dead",
        "Did: run it again from the beginning.",
        "What it takes: correct the record",
    ]
    assert [kind, label, opened, repeated] == ["whole", "the whole case", False, False]
    # a diagnosis that found nothing says how it ended
    refused = {**case, "data": {"steps": [{"do": "diagnose", "result": "refused: no budget"}]}}
    script = "print(timelineCard(input[0], null, [], input[1]).rows.get(7).kids[1].kids.map(textOf));"
    assert run_js(script, {"subjects.js": "timelineCard"}, [entries, [refused]]) == ["Diagnosis: refused: no budget"]
    assert "Cause: the catalog record." in whole and "diagnose-1" in whole  # the Overview's description of a case
    # the page asks for no case: the timeline's answer carries them, on a buffer's page too
    assert has("timelineCard(entries, null, timeline?.actions, timeline?.cases)")
    assert has("bufferTimeline(entries, actions, cases)", squeezed(FILES["flow.js"]))


def test_what_a_subject_needs_stands_first_and_links_to_its_entry() -> None:
    """While somebody has to act, the first line under the lifecycle says what it takes: from a person what the
    repair agent wrote when it gave up, from the catalog the pull request that fixes the record. Its link goes to
    the entry of the timeline that says it."""
    blocked = {"stage": "blocked", "data": {"fix_pr": 0}}
    subjects = [
        {**blocked, "status": "needs human", "repair": {"id": 9, "state": "gave-up", "needs": "correct the `record`"}},
        {**blocked, "status": "needs catalog", "repair": {"id": 9, "state": "open"}, "data": {"fix_pr": 12}},
        {**blocked, "status": "working", "repair": None},
        {"stage": "review", "status": "needs human", "repair": None, "data": {}},
    ]
    script = (
        "globalThis.location = { hash: '#datasets/d' };\n"
        "S.meta = { catalog_repo: 'o/catalog' };\n"
        "print(input[0].map(subject => { const went = [], line = needsLine(subject, input[1], entry => went.push(entry.seq));\n"
        "  if (!line) return null;\n"
        "  const links = walk(line).filter(node => node.tag === 'a');\n"
        "  links.at(-1).listeners.click[0]({ preventDefault() {} });\n"
        "  return [textOf(line), links.map(a => a.attrs.href), went, line.entry.seq, line.attrs.class]; }));"
    )
    human, catalog, working, review = run_js(script, {"api.js": "S", "subjects.js": "needsLine"}, [subjects, MARBURG])
    assert human[0] == "Needs human: correct the record in the timeline" and human[2:] == [[14], 14, "notice"]
    said = " ".join(catalog[0].split())  # a link out carries a mark and a space
    assert said.startswith("Waits for the catalog. A fix of its record is pull request #12 there. ")
    assert catalog[1][0] == "https://github.com/o/catalog/pull/12" and catalog[2] == [13]  # the stop names the fix
    assert working is None
    assert "verdict" in review[0] and review[2] == [15]  # no entry says it: the newest one
    # the page leads with it, and the line about the newest entry follows unless it is the same entry
    assert has("const needs = needsLine(subject, entries, entry => showEntry(log, entry)); parts.push(needs);")
    assert has("if (!needs || needs.entry !== entries.at(-1)) parts.push(latestLine(entries, () => log));")


def test_the_line_at_the_top_of_a_page_links_to_an_entry_its_timeline_shows() -> None:
    """The top line says what the newest entry of the page's timeline says and links to it there. A buffer's
    timeline leaves out the entries about one dataset (the Source step lists them), so its top line does too:
    during sourcing it is the round's newest entry, never a dataset's that the page shows nowhere whole."""
    marker = "<!-- mia-buffers: {} -->"
    entries = [
        {"marker": marker.format("stage r sourcing 1"), "at": "2026-11-23T10:00:00+00:00", "body": "Sourcing 3."},
        {
            "marker": marker.format("dataset r a failed"),
            "at": "2026-11-23T10:05:00+00:00",
            "body": "`a` failed: stage job exited with code 1: no crop passed the filters",
        },
    ]
    script = (
        "globalThis.location = { hash: '#buffers/b' };\n"
        "const went = [], line = latestLine(shownEntries(input), () => ({ scrollIntoView: () => went.push(1) }));\n"
        "const link = walk(line).find(node => node.tag === 'a');\n"
        "link.listeners.click[0]({ preventDefault() {} });\n"
        "print([textOf(line), textOf(link), went.length, latestLine([], () => null)]);"
    )
    said, link, went, nothing = run_js(script, {"subjects.js": "latestLine", "flow.js": "shownEntries"}, entries)
    assert "Sourcing 3." in said and "failed" not in said
    assert link == "in the timeline" and went == 1 and nothing is None
    flow = squeezed(FILES["flow.js"])
    assert has('latestLine(shownEntries(entries), () => $("bufferTimeline"))', flow)
    assert has("timelineCard(shownEntries(entries),", flow)  # the timeline and the top line show the same entries


def test_markdown_never_becomes_html_or_a_script_link() -> None:
    """A timeline body can carry text from a sandboxed job: tags stay text, and only http(s) links are links."""
    (unsafe,) = rendered("<img src=x onerror=alert(1)> [click](javascript:alert(1)) <script>alert(2)</script>")
    assert (
        unsafe == "<p>&lt;img src=x onerror=alert(1)> [click](javascript:alert(1)) &lt;script>alert(2)&lt;/script></p>"
    )


def test_a_job_link_in_a_timeline_opens_in_this_page() -> None:
    """A result entry links its jobs' records as `<service url>/#job/<address>`: on the page that address is this
    page's own, so the link opens here; a link to anywhere else opens a new tab."""
    here, away = run_js(
        "globalThis.location = { origin: 'https://page.example', hash: '' };\n"
        "print(input.map(text => html(markdown(text)[0])));",
        {"markdown.js": "markdown"},
        ["**Jobs:** [match-1](https://page.example/#job/issue-1/i1-e2/match-1)", "[x](https://other.example/#job/y)"],
    )
    assert '<a href="https://page.example/#job/issue-1/i1-e2/match-1">match-1</a>' in here
    assert 'target="_blank"' not in here and 'target="_blank"' in away


def lifecycle(*calls: list) -> list[str]:
    """What the page's `lifecycle()` builds for each (line, stage, history), as HTML text."""
    return run_js("print(input.map(call => html(lifecycle(...call))));", {"dom.js": "lifecycle"}, calls)


def test_a_lifecycle_marks_the_current_stage_on_its_line() -> None:
    """The steps before the current one are past, it alone is current; a stage off the line hangs under the step
    its round stopped at, and stands apart at the end when the history names no step."""
    line = ["new", "testing", "review", "done"]
    on, stopped, unknown = lifecycle(
        [line, "review", []], [line, "failed", ["failed", "testing", "new"]], [line, "cancelled", [None]]
    )
    step = '<span class="step">{}</span>'.format
    assert on == (
        '<ol class="flow" aria-label="lifecycle">'
        f'<li class="past">{step("new")}</li><li class="past">{step("testing")}</li>'
        f'<li class="now" aria-current="step">{step("review")}</li><li>{step("done")}</li></ol>'
    )
    assert stopped == (
        '<ol class="flow" aria-label="lifecycle">'
        f'<li class="past">{step("new")}</li>'
        f'<li class="past">{step("testing")}<span class="step off stuck" aria-current="step">failed</span></li>'
        f"<li>{step('review')}</li><li>{step('done')}</li></ol>"
    )
    assert unknown == (
        '<ol class="flow" aria-label="lifecycle">'
        + "".join(f"<li>{step(name)}</li>" for name in line)
        + '<li class="apart"><span class="step off" aria-current="step">cancelled</span></li></ol>'
    )
    assert count("lifecycle(") == 4  # the function, a subject's page (twice: one never asked of) and a buffer's


def test_a_buffer_is_always_planned_first() -> None:
    """The page has no check for the plan: every go it sends for a buffer stops at the plan, and Run continues it."""
    assert not has("Show me the plan first") and not has("first.checked")
    assert has('subject.stage === "plan-review" ? "Run"')


def test_an_asked_action_holds_the_buttons_until_its_workflow_answers() -> None:
    """A click is not shown as the old stage's buttons again: while the subject says an action is `asked`, every
    button that would send an action is disabled, and a reload that started earlier never paints over a later one."""
    # the bar, a drop, a revoke, a new plan; the forward and back buttons of a step add the stage to theirs
    assert count("disabled: !!subject.asked") == 4 and has("disabled: !!x.asked")
    assert count("|| !!subject.asked") == 4  # the plan of step 2, Run, Approve and serve, the way back
    assert has("waiting for its workflow to answer")
    assert has("turn !== subjectTurn")


def test_a_subjects_page_reloads_its_tables_while_someone_searches_in_one() -> None:
    """A redraw nobody clicked for rebuilds nothing while the cursor is in a table's search box of the page: the
    tables load their rows again where they stand, also when the search began while the redraw loaded. The first
    redraw after the cursor left draws the page, so the page goes on following its subject."""
    searched, shown = run_js(
        """
        const root = document.getElementById("subjectBody"), table = el("div", { class: "paged" }), was = el("p", {}, "what was there");
        let reloads = 0, answer;  // the service answers when the test says so: no request named k
        table.reload = () => reloads++;
        root.append(was, table);
        root.contains = () => true;
        globalThis.fetch = () => new Promise(settle => { answer = () => settle({ ok: false, status: 404, statusText: "Not Found", text: async () => "" }); });
        globalThis.location = { hash: "#requests/k" };
        const box = { matches: selector => selector === "input[type=search]" }, searched = [];
        document.activeElement = box;  // the cursor is in the search box when the stream asks
        await viewSubject("prep", "k", "stream");
        searched.push([reloads, root.kids.length, !!answer]);
        document.activeElement = null;  // the search begins while the redraw loads
        const drawn = viewSubject("prep", "k", "stream");
        document.activeElement = box;
        answer();
        await drawn;
        searched.push([reloads, root.kids.length]);
        document.activeElement = null;  // the cursor left: the next redraw draws the page
        const later = viewSubject("prep", "k", "stream");
        answer();
        await later;
        print([searched, root.kids.map(textOf)]);
        """,
        {"dom.js": "el", "subjects.js": "viewSubject"},
    )
    assert searched == [[1, 2, False], [2, 2]]
    assert shown == ["k", "No such request."]


def test_a_subjects_page_whose_requests_failed_never_says_that_the_subject_is_missing() -> None:
    """A request that failed says nothing about the subject. A redraw whose requests fail leaves what is on
    screen, a first load that fails says that it did not load, and either asks again later; only the service's
    404 says that there is no such dataset."""
    away, first, back = run_js(
        """
        const root = document.getElementById("subjectBody");
        root.append(el("p", {}, "what was there"));
        globalThis.location = { hash: "#datasets/d" };
        const timers = [];
        globalThis.setTimeout = fn => timers.push(fn);
        const says = status => async () => ({ ok: false, status, statusText: "", text: async () => "" });
        let answer = async () => { throw new TypeError("Failed to fetch"); };  // the service cannot be reached
        globalThis.fetch = path => answer(path);
        await viewSubject("dataset", "d", "stream");
        const away = root.kids.map(textOf);
        answer = says(503);
        await viewSubject("dataset", "d");  // a first load
        const first = root.kids.map(textOf);
        answer = says(404);  // the service is back, and it holds no dataset d
        timers.splice(0).forEach(fn => fn());  // the page asks again
        await new Promise(setImmediate);
        print([away, first, root.kids.map(textOf)]);
        """,
        {"dom.js": "el", "subjects.js": "viewSubject"},
    )
    assert away == ["what was there"]
    assert len(first) == 1 and "did not load" in first[0]
    assert back == ["d", "No dataset with this id in the newest catalog or the registry."]


def test_a_prepared_dataset_nothing_was_asked_of_stands_at_done_and_says_where_its_history_is() -> None:
    """Incident 2026-12-11: zenodo-4034976 was prepared before the page kept timelines, and read `new` with no
    word about its history. A dataset with no subject whose crops are saved stands at `done` and says that its
    round's timeline is not kept; one never prepared stands at `new` and says nothing."""
    saved, never = run_js(
        """
        const root = document.getElementById("subjectBody");
        S.meta = { lines: { dataset: ["new", "matching", "done"] } };
        globalThis.location = { hash: "#datasets/d" };
        const shown = [];
        for (const detail of input) {
            globalThis.fetch = async path => String(path).includes("/subjects/")
                ? { ok: false, status: 404, statusText: "Not Found", text: async () => "" }
                : { ok: true, status: 200, json: async () => detail, text: async () => JSON.stringify(detail) };
            await viewSubject("dataset", "d");
            const now = walk(root).filter(n => n.attrs?.["aria-current"] === "step").map(textOf);
            const notes = root.kids.filter(kid => kid.attrs.class === "empty").map(textOf);
            shown.push([now, notes, walk(root).filter(n => n.tag === "button").map(textOf)]);
        }
        print(shown);
        """,
        {"dom.js": "el", "api.js": "S", "subjects.js": "viewSubject"},
        [
            {
                "row": {"id": "d", "state": "prepared", "stage": None, "gaps": []},
                "record": {"title": "d"},
                "dataset": {"state": "prepared", "published_at": "2026-10-25T21:06:11+00:00"},
                "path": None,
                "requests": [],
            },
            {
                "row": {"id": "d", "state": "unprepared", "stage": None, "gaps": []},
                "record": {"title": "d"},
                "path": None,
                "requests": [],
            },
        ],
    )
    assert saved[0] == ["done"] and len(saved[1]) == 1 and "whose timeline is not kept here" in saved[1][0]
    assert saved[2] == ["Start again"]
    assert never == [["new"], [], ["Start"]]


def test_the_page_asks_which_hosts_a_run_lacks_before_it_starts() -> None:
    """A start action first asks the service which hosts the run needs that the policy lacks."""
    assert ("POST", "/hosts/missing") in requested_paths() and resolve("POST", "/hosts/missing") == "read"
    assert resolve("POST", "/hosts/actions") == "action"
    assert count("askHosts(") >= 3
    for body in (
        "{ records: [subject.key] }",
        "{ prep: subject.number }",
        "{ spec: subject.key }",
        "{ records: todo }",
    ):
        assert has(body)


def test_an_approval_travels_with_the_start_action() -> None:
    """The approved hosts ride on the start action itself; the page has no route of its own to approve them."""
    assert has("approve_hosts") and not has('"/hosts/approve"')


def hosts_dialog(scenarios: list[dict]) -> list[dict]:
    """Run the page's `askHosts` over the fake DOM and a fake service: for each scenario (`hosts`, or
    `fail: [status, message]`, then `steps` on the dialog) report what `send` got, the banner, the dialog and settling."""
    return run_js(
        """
        let fake;
        globalThis.fetch = async () => fake.fail
            ? { ok: false, status: fake.fail[0], statusText: "", text: async () => JSON.stringify({ error: fake.fail[1] }) }
            : { ok: true, status: 200, text: async () => JSON.stringify({ hosts: fake.hosts || [] }) };
        const body = document.body, banner = document.getElementById("banner"), out = [];
        for (fake of input) {
            banner.kids = []; body.kids = [];
            const sent = [], fors = []; let settled = false;
            const done = askHosts({ records: [] }, (hosts, approveFor) => { sent.push(hosts); fors.push(approveFor); })
                .then(() => { settled = true; });
            await new Promise(r => setImmediate(r));
            const box = body.kids[0], seen = { shown: !!box };
            if (box) {
                const approve = byText(box, "Approve and start"), ticks = walk(box).filter(n => n.attrs.type === "checkbox");
                seen.rows = ticks.slice(1).length; seen.disabledAtStart = approve.disabled;
                for (const step of fake.steps) {
                    if (step === "all") { ticks[0].checked = true; ticks[0].fire("change"); }
                    else if (typeof step === "number") { ticks[step + 1].checked = true; ticks[step + 1].fire("change"); }
                    else if (step === "everyone") walk(box).find(n => n.attrs.type === "radio" && n.attrs.value === "all").checked = true;
                    else box.close(step);
                }
                seen.enabledAfterTicks = !approve.disabled; seen.allChecked = ticks[0].checked; seen.text = textOf(box);
            }
            await done;
            out.push({ ...seen, sent, fors, banners: banner.kids.map(line => textOf(line.kids[0])), settled, removed: body.kids.length === 0 });
        }
        print(out);
        """,
        {"actions.js": "askHosts"},
        scenarios,
    )


def test_the_hosts_dialog_works_as_it_runs() -> None:
    both = [{"host": "a.example.org", "records": ["rec-a"]}, {"host": "b.example.org", "records": ["rec-b", "rec-c"]}]
    nothing, approved, one, anyway, cancelled, escaped, failed, everyone = hosts_dialog(
        [
            {"hosts": []},
            {"hosts": both, "steps": ["all", "approve"]},
            {"hosts": both, "steps": [1, "approve"]},
            {"hosts": both, "steps": ["start"]},
            {"hosts": both, "steps": ["cancel"]},
            {"hosts": both, "steps": [""]},
            {"fail": [503, "no broker"]},
            {"hosts": both, "steps": [0, "everyone", "approve"]},
        ]
    )
    assert nothing["sent"] == [[]] and not nothing["shown"] and nothing["settled"]
    assert approved["rows"] == 2 and approved["disabledAtStart"] is True
    assert (
        "a.example.org" in approved["text"] and "b.example.org" in approved["text"] and "Select all" in approved["text"]
    )
    assert approved["enabledAfterTicks"] and approved["allChecked"]
    assert approved["sent"] == [["a.example.org", "b.example.org"]] and approved["removed"] and approved["settled"]
    assert one["sent"] == [["b.example.org"]] and one["enabledAfterTicks"] and not one["allChecked"]
    assert anyway["sent"] == [[]] and anyway["removed"] and anyway["settled"]
    for closed in (cancelled, escaped):
        assert closed["sent"] == [] and closed["removed"] and closed["settled"]
    assert failed["sent"] == [] and failed["settled"] and not failed["shown"]
    assert failed["banners"] == ["Hosts not checked (503): no broker. Nothing was started."]
    # the checked hosts are approved for the datasets that need them, unless the person chose all datasets
    choice = " ".join(approved["text"].split())
    assert approved["fors"] == ["datasets"] and "Approve for the datasets that need them all datasets" in choice
    assert everyone["sent"] == [["a.example.org"]] and everyone["fors"] == ["all"]


def test_a_second_click_during_the_host_check_starts_nothing() -> None:
    """Every start button (a subject's bar, Prepare, a buffer's Run) holds a flag from the click until `askHosts`
    settles."""
    assert count("if (checking) return;") == 3 and count("checking = true;") == 3
    assert count("checking = false; })") == 3


def test_a_datasets_verdict_names_the_set_it_is_about() -> None:
    """spec judge-decides §5.4: the page sends the set with the click; which set depends on the stage."""
    sets = {"review": "i7-e2:t2", "saved": {"set": "i7-e0:t0", "approved_by": "judge"}}
    cases = [
        ({"kind": "dataset", "stage": "review", "revision": 4, "data": {"sets": sets}}, "approve"),
        ({"kind": "dataset", "stage": "review", "revision": 4, "data": {"sets": sets}}, "reject"),
        ({"kind": "dataset", "stage": "done", "revision": 7, "data": {"sets": sets}}, "reject"),
        ({"kind": "dataset", "stage": "review", "revision": 8, "data": {}}, "approve"),  # a round from before sets
        ({"kind": "buffer", "stage": "plan-review", "revision": 9, "data": {}}, "approve"),
        ({"kind": "dataset", "stage": "done", "revision": 7, "data": {"sets": sets}}, "go"),  # no verdict
    ]
    got = run_js(
        "print(input.map(([subject, action]) => verdictOf(subject, action)));", {"actions.js": "verdictOf"}, cases
    )
    assert got == [
        {"revision": 4, "set": "i7-e2:t2"},
        {"revision": 4, "set": "i7-e2:t2"},
        {"revision": 7, "set": "i7-e0:t0"},
        {"revision": 8},
        {"revision": 9},
        {},
    ]
    assert has("...verdictOf(subject, action)")


def test_a_datasets_verdict_buttons_say_approve_and_reject() -> None:
    """A dataset's approve is about the set under review and nothing else: the page has one word for it."""
    words = run_js(
        "print(input.map(([subject, action]) => actionWord(subject, action)));",
        {"actions.js": "actionWord"},
        [[{"kind": "dataset", "stage": "review"}, "approve"], [{"kind": "dataset", "stage": "done"}, "reject"]],
    )
    assert words == ["Approve", "Reject…"]
    assert has("Revoke the saved crops and send them back with your feedback")
    assert not has("sent back for rework")


def test_a_stopped_dataset_offers_resume_first_and_restart_beside_it() -> None:
    """spec resume-restart §10: one word on each button; what sets the two apart is in their tooltips."""
    buttons, words, hosts = run_js(
        """
        const subject = { kind: "dataset", key: "rec-a", number: 7, stage: "blocked", status: "stuck", revision: 3,
                          actions: ["go", "resume", "revoke"], asked: null };
        const bar = actionBar(subject, () => {});
        const buttons = walk(bar).filter(node => node.tag === "button")
            .map(node => [textOf(node), node.attrs.class, node.attrs.title]);
        const words = input.map(([subject, action]) => actionWord(subject, action));
        print([buttons, words, [hostsRun(subject, "resume"), hostsRun({ ...subject, kind: "buffer" }, "resume")]]);
        """,
        {"actions.js": "actionBar, actionWord, hostsRun"},
        [
            [{"kind": "dataset", "stage": "failed"}, "resume"],
            [{"kind": "dataset", "stage": "failed"}, "go"],
            [{"kind": "dataset", "stage": "done"}, "go"],
            [{"kind": "dataset", "stage": "review"}, "go"],
            [{"kind": "dataset", "stage": "debugging"}, "go"],
            [{"kind": "dataset", "stage": "new"}, "go"],
        ],
    )
    assert [(word, style) for word, style, _ in buttons] == [
        ("Resume", "btn primary"),
        ("Restart", "btn"),
        ("Revoke", "btn danger"),
    ]
    resume, restart = buttons[0][2], buttons[1][2]
    assert resume.startswith("Run what is left. Every step that finished is kept") and "use Restart" in resume
    assert restart.startswith("Start over from scratch on today's catalog, readers and harness.")
    assert words == ["Resume", "Restart", "Restart", "Restart", "Restart now", "Start"]
    assert hosts == [{"records": ["rec-a"]}, None]  # a resume starts jobs: it asks for the hosts they lack
    for file in ("dom.js", "subjects.js", "operations.js"):  # what a dataset's page says of its buttons
        assert "Run again" not in (UI_DIR / file).read_text(), file


def test_a_reject_of_the_saved_set_asks_for_missing_hosts_like_a_start() -> None:
    """spec judge-decides §5.2: the rework's jobs need the dataset's hosts, so the reject carries their approval."""
    got = run_js(
        "print(input.map(([subject, action]) => hostsRun(subject, action)));",
        {"actions.js": "hostsRun"},
        [
            [{"kind": "dataset", "key": "rec-a", "stage": "done"}, "reject"],
            [{"kind": "dataset", "key": "rec-a", "stage": "review"}, "reject"],
            [{"kind": "dataset", "key": "rec-a", "stage": "new"}, "go"],
        ],
    )
    assert got == [{"records": ["rec-a"]}, None, {"records": ["rec-a"]}]


def test_reject_asks_for_its_feedback_in_a_dialog() -> None:
    """Reject has more to enter: its button ends in an ellipsis and opens a dialog for the feedback. No feedback box
    sits beside the buttons, and a rejection with nothing typed cannot be sent."""
    assert has('reject: "Reject…"') and has("showModal()")
    assert not has("bar.append(note)")
    assert has("Send rejection") and has("sendButton.disabled = !note.value.trim()")


def test_retire_asks_first_and_says_what_it_does_to_this_buffer() -> None:
    """A retire is accepted wherever the buffer is (spec retire-anywhere §3.5), so its confirmation says what it
    ends there: the round, the plan, the version being served, or nothing but the name."""
    subjects = [
        {"kind": "buffer", "stage": "sourcing"},
        {"kind": "buffer", "stage": "staged"},
        {"kind": "buffer", "stage": "plan-review"},
        {"kind": "buffer", "stage": "serving", "serving": "i7-e11"},
        {"kind": "buffer", "stage": "serving"},
        {"kind": "buffer", "stage": "cancelled", "shelved": {"reason": "later"}},
        {"kind": "buffer", "stage": "stopped"},
    ]
    texts = run_js("print(input.map(subject => retireConfirm(subject)));", {"actions.js": "retireConfirm"}, subjects)
    assert all(text.startswith("Retire this buffer?\n\n") for text in texts)
    assert all("Every version of it that is still registered is released" in text for text in texts)
    said = [text.split("\n")[2] for text in texts]
    assert said[0].startswith("Its round in progress is cancelled first: its cluster jobs are killed")
    assert said[1] == "The round at its approval gate is ended and what it staged is released."
    assert said[2] == "The plan under review is dropped; no job has run for it."
    assert said[3] == "Version i7-e11 stops serving." and said[4] == "Its serving version stops serving."
    assert said[5] == said[6] and said[5].startswith("No round is open: this marks the buffer retired")
    assert ["It comes off the shelf." in text for text in texts] == [False] * 5 + [True, False]
    assert has("retire: retireConfirm,") and has("askSure({ text: actionConfirm(subject, action),")


def test_a_confirmation_is_a_dialog_of_the_page() -> None:
    """What asks first asks in the page's own dialog: its question is the heading, each further line a paragraph,
    the button that does nothing has the focus, and only the other one goes on. No module calls the browser's."""
    out = run_js(
        """
        const body = document.body, out = [];
        for (const step of input) {
            body.kids = [];
            let went = 0;
            askSure({ text: "Retire this buffer?\\n\\nIts round ends.\\nIt can be planned again.", word: "Retire", help: "h" }, () => { went += 1; });
            const box = body.kids[0], focused = walk(box).filter(n => n.attrs.autofocus != null).map(textOf);
            const texts = tag => walk(box).filter(n => n.tag === tag).map(textOf);
            box.close(step);
            out.push({ went, focused, head: texts("h2"), said: texts("p"), buttons: texts("button"), removed: body.kids.length === 0 });
        }
        print(out);
        """,
        {"actions.js": "askSure"},
        ["go", "stay", ""],
    )
    assert [seen["went"] for seen in out] == [1, 0, 0] and all(seen["removed"] for seen in out)
    assert out[0]["head"] == ["Retire this buffer?"] and out[0]["said"] == [
        "Its round ends.",
        "It can be planned again.",
    ]
    assert out[0]["buttons"] == ["Cancel", "Retire"] and out[0]["focused"] == ["Cancel"]
    for name, text in FILES.items():
        if name.endswith(".js"):
            assert not re.search(r"(?<![.\w])(confirm|alert|prompt)\(", text), name


def test_shelving_is_offered_for_every_kind_and_asks_for_its_reason() -> None:
    """Shelve is a button of the action bar like any other the service offers; it opens a dialog for the reason,
    which cannot be sent empty. A shelved subject says who, when and why, and Needs you has a toggle for them."""
    covered, order = run_js(
        "print([Object.entries(ACTION_HELP).map(([kind, help]) => [kind, !!help.shelve && !!help.unshelve]),"
        " ACTION_ORDER]);",
        {"actions.js": "ACTION_HELP, ACTION_ORDER"},
    )
    assert covered == [["dataset", True], ["buffer", True], ["prep", True]]
    assert {"shelve", "unshelve"} <= set(order)
    assert has('shelve: "Shelve…"') and has("if (dialog) return askNote(subject, dialog, note => start({ note }))")
    assert has("if (subject.shelved) parts.push(shelvedNotice(subject.shelved))")
    assert has('pageOf("/subjects", "subjects", () => ({ status: "shelved" }))') and has(
        '"shelved": "Set aside by a person'
    )
    assert has('dialog.cancels && subject.actions.includes("cancel")')  # a round at review is said to be cancelled


def test_shelve_sends_its_reason_once_one_is_typed() -> None:
    calls, words, blocked = run_js(
        """
        const calls = [];
        globalThis.fetch = async (url, init) => {
            calls.push([url, JSON.parse(init.body)]);
            return { ok: true, status: 202, text: async () => "{}" };
        };
        const subject = { kind: "dataset", key: "rec-a", number: 7, stage: "failed", status: "stuck", revision: 3,
                          actions: ["go", "revoke", "shelve"], asked: null };
        const bar = actionBar(subject, () => {});
        bar.querySelectorAll = () => walk(bar).filter(node => node.tag === "button");  // the fake DOM has none
        const words = walk(bar).filter(node => node.tag === "button").map(textOf);
        const typed = text => {
            byText(bar, "Shelve…").fire("click");
            const box = document.body.kids.at(-1), note = walk(box).find(node => node.tag === "textarea");
            note.value = text; note.fire("input");
            const blocked = byText(box, "Shelve").disabled;
            box.close("send");
            return blocked;
        };
        const blocked = [typed("  "), typed(" it needs a reader of its own ")];
        await new Promise(r => setImmediate(r));
        print([calls.map(([url, body]) => [url, body.action, body.note, "revision" in body]), words, blocked]);
        """,
        {"actions.js": "actionBar"},
    )
    assert words == ["Restart", "Revoke", "Shelve…"] and blocked == [True, False]
    assert calls == [
        ["/datasets/rec-a/actions", "shelve", "it needs a reader of its own", False]
    ]  # the empty one: none


def test_a_datasets_page_leads_with_its_links_then_its_preparation_workflow() -> None:
    """Under the name come the dataset's links, then the lifecycle labelled as the preparation workflow, then the
    buttons; the button that starts the workflow says Start, and no state pill stands between them."""
    assert has('dataset: "Preparation workflow:"') and has("flowRow(kind, ")
    assert has('subject.again ? "Start again" : "Start"') and not has('"Prepare again"')
    assert not has("statePill(detail ? detail.row.state")
    assert has("const [links = null, ...cards] = ")


def test_a_dataset_whose_record_has_a_gap_offers_no_start_and_says_why() -> None:
    """The page reads `gaps` from the dataset's subject or row: a never-started one stands blocked at `new` with no
    Start, a notice says what the record lacks, and the Datasets list marks it."""
    assert has("const gaps = (subject || detail?.row)?.gaps || [];")
    assert has('actions: kind === "dataset" && !gaps.length ? ["go"] : []')
    assert has('gaps.length ? "blocked" : detail?.row.stage || (saved ? "done" : "new"),')
    assert count("gapsNotice(gaps)") == 2 and has('"cannot start":')
    assert has('pill("cannot start", "warn", x.gaps.map(t => ({ t })))')


def test_a_subjects_page_says_where_it_stands_with_its_lifecycle_alone() -> None:
    """No status pill, no "waiting on you", no "workflow running" under the line: every link of a subject stands
    in the row under its name, and a table names a subject's stage, not a status word."""
    assert not has("subjectFacts") and not has("waiting on you") and not has('"workflow " +')
    assert not has("statePill(subject.status)") and not has('statePill(x.status), " ", x.stage')
    assert count("stagePill(x.stage)") == 3  # the requests (all, and a buffer's own) and Needs you
    assert has("subjectLinks(subject)")


def test_a_lifecycle_marks_the_step_a_round_is_working_at() -> None:
    """While a round is in progress the current step says so; a stage that waits, or one off the line, does not."""
    line = ["new", "testing", "review", "done"]
    working, waiting, stopped = lifecycle(
        [line, "testing", [], True], [line, "review", [], False], [line, "failed", ["testing"], True]
    )
    assert '<li class="now busy" aria-current="step" title="a round is in progress">' in working
    assert "busy" not in waiting and "busy" not in stopped


def test_every_button_that_asks_for_something_says_what_it_does() -> None:
    """A button's tooltip says what pressing it does. Every action a stage table offers has one (a buffer's go,
    edit, revoke, dropped and retry have controls of their own, which carry theirs), and so has every other such
    button."""
    from mia_buffers.config import PREP_STAGE_ACTIONS
    from mia_buffers.config import STAGE_ACTIONS as BUFFER_ACTIONS
    from mia_data.config import STAGE_ACTIONS as DATASET_ACTIONS

    covered, keys = run_js(
        "print([Object.fromEntries(Object.entries(ACTION_HELP).map(([kind, help]) => [kind, Object.keys(help)])),"
        " Object.keys(BUTTON_HELP)]);",
        {"actions.js": "ACTION_HELP, BUTTON_HELP"},
    )
    own_control = {"buffer": {"go", "revoke", "dropped", "retry", "edit"}}
    for kind, table in (("dataset", DATASET_ACTIONS), ("buffer", BUFFER_ACTIONS), ("prep", PREP_STAGE_ACTIONS)):
        offered = set().union(*(actions for _, actions in table.values())) - own_control.get(kind, set())
        assert offered <= set(covered[kind]), (kind, offered - set(covered[kind]))
    assert has("title: actionHelp(subject, action)")
    wanted = {"save", "saveChanges", "plan", "dropped", "tryAgain", "revokeTicked", "retry", "prepare", "sendReject"}
    assert wanted <= set(keys)
    for key in keys:
        assert has(f"title: BUTTON_HELP.{key}"), key


def test_a_buffers_page_follows_a_datasets_name_links_then_workflow() -> None:
    """A buffer's page reads like a dataset's: its id, a row of links (its spec, the spec's GitHub issue with its
    number, the round's workspace and its staged pyramids), then the labelled workflow. No pill beside the id, no
    row of bare root folders."""
    body = squeezed(FILES["buffers.js"][FILES["buffers.js"].index("async function viewBuffer(root, id, refresh) {") :])
    name, links, flow = (
        body.index(squeezed(code)) for code in ('el("h2", {}, id)', 'class: "links"', 'flowRow("buffer", ')
    )
    assert name < links < flow
    assert has("ghIcon(meta.buffers_repo, spec.issue, true)", body) and has("SUBJECT_HASH.buffer(spec.key)", body)
    assert not has("Object.entries(roots)", body) and not has("all buffers", body)
    assert has('buffer: "Buffer workflow:"')


def test_a_request_filed_from_either_list_resumes_its_datasets_or_says_restart() -> None:
    """The Datasets list and a buffer's Prepare step file the same two requests (spec resume-restart §5, §10):
    Resume's says nothing of how it runs, Restart's says `restart`, so a checked dataset that is prepared or at
    review starts over too. The buffer's request also names its buffer."""
    sent = run_js(
        "const { S } = await import(input.api);\n"
        "S.ref = 'a'.repeat(40); S.meta = { catalog_repo: 'o/catalog' };\n"
        "const posts = [];\n"
        "globalThis.fetch = async (path, options) => {\n"
        "  if (path === '/prep') posts.push(JSON.parse(options.body));\n"
        "  const answer = path === '/prep' ? { number: 5 } : { hosts: [] };\n"
        "  return { ok: true, status: 200, text: async () => JSON.stringify(answer) };\n"
        "};\n"
        "const titles = [];\n"
        "for (const owner of [undefined, 7]) for (const restart of [false, true]) {\n"
        "  const box = document.createElement('span');\n"
        "  prepareButton(box, ['u937', 'bcss'], null, restart ? 'Restart' : 'Resume', owner, restart);\n"
        "  const button = walk(box).find(node => node.tag === 'button');\n"
        "  titles.push(button.attrs.title);\n"
        "  button.fire('click');\n"
        "  await new Promise(done => setTimeout(done, 20));\n"
        "}\n"
        "print([posts.map(post => [post.spec.includes('\\nrestart: true\\n'), post.spec.includes('again'),"
        " post.buffer ?? null]), titles]);",
        {"actions.js": "prepareButton"},
        {"api": (UI_DIR / "api.js").as_uri()},
    )
    posts, titles = sent
    assert posts == [[False, False, None], [True, False, None], [False, False, 7], [True, False, 7]]
    assert titles[0].startswith("Prepare the selected datasets: one that never ran starts")
    assert titles[1].startswith("Prepare every selected dataset from scratch")


def test_any_dataset_can_be_ticked_and_the_ticked_prepared_or_made_a_spec() -> None:
    """Every row of the Datasets list has a check, prepared or not. The checked that still need it can be prepared
    in one request, and all of them can open New buffer as a spec that selects exactly them: each by a glob on
    its record's file name, which no other record's path matches."""
    from mia_buffers.select import _glob

    assert has("select: { chosen: CHOSEN, id: row => row.id, onchange: ") and not has("can: PREPARABLE")
    assert has("function specFromDatasets(ids)") and has("ids.map(id => `*/${id}.yaml`)")
    assert has("title: BUTTON_HELP.specFrom")
    patterns = ["*/u937.yaml", "*/bcss.yaml"]
    assert _glob(patterns, "datasets/2D/confocal/u937.yaml") and _glob(patterns, "datasets/bcss.yaml")
    assert not _glob(patterns, "datasets/2D/confocal/not-u937.yaml") and not _glob(patterns, "datasets/u937.yaml.bak")


def test_the_datasets_list_flags_and_filters_what_a_record_lacks() -> None:
    """A dataset whose record lacks something every buffer needs (an array shape, a voxel size, a data URL) says so
    in its row, and the list filters by one of them or by any. An address can name the filter: a buffer's step 1
    links there for the datasets its plan could not place."""
    datasets = squeezed(FILES["datasets.js"])
    assert has('const DS_FILTER = { state: "", modality: "", dims: "", licence: "", lacks: "" };', datasets)
    assert has('(x.lacks || []).map(name => pill(`no ${name}`, "warn"))', datasets)  # every lack is marked
    assert has('name === "lacks" ? "lacks…"', datasets)
    assert ("GET", "/catalog/datasets") in requested_paths()
    # step 1 of a buffer counts them and sends the person to Datasets; it never lists them
    assert has('href: "#datasets?lacks=anything"', squeezed(FILES["designer.js"]))
    assert has("m.record_lacks", squeezed(FILES["designer.js"]))


def test_the_datasets_list_and_its_counts_say_who_moves_a_dataset_next() -> None:
    """spec overview §3.4: the state column and Operations' counts have the status of a dataset that is neither
    prepared, revoked, shelved nor unprepared; the pills of before (`needs-human`, a row's word) are gone."""
    datasets, operations = squeezed(FILES["datasets.js"]), squeezed(FILES["operations.js"])
    assert has(
        'STATUS_TIP[x.state] ? pill(x.state, "", [{ b: x.state, t: STATUS_TIP[x.state] }]) : statePill(x.state)',
        datasets,
    )
    for status in ("working", "done", "not started"):  # `needs human` and `in repair` explain themselves as pills
        assert has(f'"{status}":', datasets)
    for status in ("working", "in repair", "needs human"):
        assert has(f'["{status}",', operations)
    assert has('href: "#datasets?state=" + encodeURIComponent(state)', operations)
    assert '"needs-human"' not in FILES["dom.js"] and '"needs-human"' not in FILES["operations.js"]
    assert has('"needs human", "stopped",', squeezed(FILES["dom.js"]))  # a pill that says so is a warning


def test_a_list_of_datasets_shows_its_actions_only_when_something_is_ticked() -> None:
    """With nothing checked a list of datasets says nothing: the header's check takes the page, and no button
    repeats it. With a check, a box of its own colour says how many datasets are selected and offers Resume and
    Restart; the Datasets list also offers Create buffer, a buffer's Prepare step files the request for its buffer. Both lists
    have the same columns, and none links a folder."""
    empty, lists, labels = run_js(
        "const { S } = await import(input.api);\n"
        "S.meta = { datasets_repo: 'o/data' };\n"
        "const chosen = new Set();\n"
        "const { box, show } = chosenBox(chosen);\n"
        "show();\n"
        "const empty = box.hidden;\n"
        "const shown = owner => { const made = chosenBox(new Set(['u937', 'bcss']), null, owner); made.show();\n"
        "  return [made.box.hidden, walk(made.box).find(node => node.tag === 'b').textContent, textOf(made.box)]; };\n"
        "print([empty, [shown(undefined), shown(7)], datasetCols().map(col => col.label)]);",
        {"datasets.js": "chosenBox, datasetCols"},
        {"api": (UI_DIR / "api.js").as_uri()},
    )
    assert empty is True
    assert [(hidden, count) for hidden, count, _ in lists] == [(False, "2 datasets selected")] * 2
    assert [text for _, _, text in lists] == ["ResumeRestartCreate buffer", "ResumeRestart"]
    assert labels[:5] == ["dataset", "issue", "preview", "state", "stage"] and "files" not in labels
    datasets, flow = squeezed(FILES["datasets.js"]), squeezed(FILES["flow.js"])
    assert has("cols: datasetCols()", datasets) and has("cols: datasetCols()", flow)
    assert has("chosenBox(CHOSEN)", datasets) and has("chosenBox(chosen, redraw, subject.number)", flow)
    assert not has('"Select all")', datasets) and not has("Clear selection") and has(".chosen[hidden]{display:none}")


# strings a person can type into a spec's name or paths, or that a record's id can be: each reads as something
# else, or as nothing, when YAML is handed it bare
AWKWARD = [
    "plain", "with space", "a: b", "#hash", "- dash", "-", "? q", "*star", "&anchor", "!tag", "|", ">", "@at", "`tick",
    "%pct", "it's", 'say "hi"', "a,b", "[x]", "{y}", "é ü", "", " lead", "trail ", "tab\there", "two\nlines",
    "yes", "No", "ON", "true", "null", "~", "12", "+12", "-1.5", ".5", "1e3", "1_000", "017", "0x1f", "0b11", "0o17",
    ".inf", "-.INF", ".NaN", "1:30", "2026-11-14", "2026-11-14 10:00:00", "<<", "=",
]  # fmt: skip


def test_the_yaml_the_page_writes_is_what_the_service_reads() -> None:
    """The page writes a buffer spec and a preparation request as YAML by hand (spec.js). The service's own parsers
    read them back: the controls land in the fields they name, and every string arrives as it was typed."""
    from mia_buffers.spec import load_prep_text, load_spec_text

    ref, controls = "a" * 40, {
        "name": "em pool", "paths": "datasets/2D/** */u937.yaml", "dims": ["2D", "3D"], "lic": ["CC0-1.0", "MIT"],
        "allowUnknown": True, "annRequired": True, "sources": ["manual", "proofread"], "minVox": 1000000,
        "patch": 256, "level": 4, "patchZ": 32, "dedup": True, "T": 0.25,
        "cropsTrain": 5000, "cropsVal": 300, "cropsTest": 200, "maxCrops": 64, "holdout": "u937, a: b\nbcss",
    }  # fmt: skip
    spec_text, named, prep_text = run_js(
        "const filled = c => ({ ...c, dims: new Set(c.dims), lic: new Set(c.lic), sources: new Set(c.sources) });\n"
        "print([toSpecYaml(filled(input.controls), input.ref, 'o/catalog'),\n"
        "  input.awkward.map(text => toSpecYaml(filled({ ...input.controls, name: 'n ' + text + ' n', paths: 'p' }), input.ref, text)),\n"
        "  toPrepYaml(input.awkward.filter(Boolean), input.ref, 'o/catalog')]);",
        {"spec.js": "toSpecYaml, toPrepYaml"},
        {"controls": controls, "ref": ref, "awkward": AWKWARD},
    )
    spec = load_spec_text(spec_text)
    assert (spec.name, spec.catalog.repo, spec.catalog.ref) == ("em pool", "o/catalog", ref)
    assert spec.select.paths == ["datasets/2D/**", "*/u937.yaml"] and spec.select.dedup.by == ["doi"]
    where = spec.select.where.model_dump(by_alias=True)
    assert where["dims"] == {"in": ["2D", "3D"]} and where["min_size_voxels"] == 1000000
    assert where["license"] == {"in": ["CC0-1.0", "MIT"], "allow_unknown": True}
    assert (where["annotations"]["required"], where["annotations"]["source"]) == (True, {"in": ["manual", "proofread"]})
    patch = spec.sampling.patch.model_dump(by_alias=True, exclude_none=True)
    assert patch == {"2D": {"y": 256, "x": 256}, "3D": {"z": 32, "y": 256, "x": 256}, "c": 1}
    assert spec.sampling.levels == [1, 2, 4] and spec.sampling.weighting.temperature == 0.25
    assert spec.sampling.crops == {"train": 5000, "val": 300, "test": 200}
    assert spec.sampling.max_crops_per_dataset == 64 and spec.splits.holdout_ids == ["u937", "a:", "b", "bcss"]
    assert spec.plan.auto_approve is False  # a person approves, unless the spec's author edits the line
    # a catalog repo is any string, and a name is trimmed: what was typed between the n's comes back
    for text, written in zip(AWKWARD, named, strict=True):
        read = load_spec_text(written)
        assert (read.catalog.repo, read.name) == (text, f"n {text} n"), text
    assert load_prep_text(prep_text).records == [text for text in AWKWARD if text]


def test_the_controls_are_filled_from_a_spec_and_say_what_they_cannot_hold() -> None:
    """A definition opened or pasted as YAML: the controls take their values from the spec as the service parsed
    it (fromSpec), and a spec the controls write comes back from them unchanged. For a spec written by hand,
    specDiff names what the controls cannot say, so the page keeps its text."""
    from mia_buffers.spec import load_spec_text

    def parsed(text: str) -> dict:
        return load_spec_text(text).model_dump(mode="json", by_alias=True, exclude={"warnings"})

    ref, controls = "a" * 40, {
        "name": "em pool", "paths": "datasets/2D/** */u937.yaml", "dims": ["2D", "3D"], "lic": ["CC0-1.0", "MIT"],
        "allowUnknown": True, "annRequired": True, "sources": ["manual", "proofread"], "minVox": 1000000,
        "patch": 128, "level": 8, "patchZ": 16, "patchT": 1, "useSourceMultiscales": True, "dedup": False,
        "T": 0.25,
        "cropsTrain": 5000, "cropsVal": 300, "cropsTest": 200, "maxCrops": 64, "holdout": "u937 bcss",
        "exclude": ["bcss", "u937"], "filterContent": True, "filterLabelled": True,
    }  # fmt: skip
    sets = (
        "const filled = c => ({ ...c, dims: new Set(c.dims), lic: new Set(c.lic), sources: new Set(c.sources),"
        " exclude: new Set(c.exclude) });\n"
    )
    lists = (
        "const listed = c => ({ ...c, dims: [...c.dims], lic: [...c.lic], sources: [...c.sources],"
        " exclude: [...c.exclude].sort() });\n"
    )
    written = run_js(
        sets + "print(toSpecYaml(filled(input.controls), input.ref, 'o/catalog'));",
        {"spec.js": "toSpecYaml"},
        {"controls": controls, "ref": ref},
    )
    by_hand = (Path(__file__).parent / "fixtures" / "buffers" / "spec.yaml").read_text()
    back, same, lost = run_js(
        sets + lists + "const again = fromSpec(input.written), hand = fromSpec(input.hand);\n"
        "print([listed(again), specDiff(input.written, input.rewritten),\n"
        "  [listed(hand), toSpecYaml(hand, input.hand.catalog.ref, input.hand.catalog.repo)]]);",
        {"spec.js": "toSpecYaml, fromSpec, specDiff"},
        {"written": parsed(written), "rewritten": parsed(written), "hand": parsed(by_hand)},
    )
    assert back == controls and same == []
    assert [entry.model_dump() for entry in load_spec_text(written).sampling.filters] == [
        {"name": "content"},
        {"name": "labelled"},
    ]
    hand_controls, hand_text = lost
    assert (hand_controls["filterContent"], hand_controls["filterLabelled"]) == (False, False)
    # a definition asks for the source's levels in one line, and one that does not has no such line
    assert load_spec_text(written).sampling.use_source_multiscales and "  use_source_multiscales: true\n" in written
    assert hand_controls["useSourceMultiscales"] is False and "use_source_multiscales" not in hand_text
    assert hand_controls["name"] == "microscopy-foundation-pretrain" and hand_controls["level"] == 4
    assert load_spec_text(written).select.exclude.ids == ["bcss", "u937"]  # an unchecked dataset is an exclusion
    differs = run_js(
        "print(specDiff(input.hand, input.rewritten));",
        {"spec.js": "specDiff"},
        {"hand": parsed(by_hand), "rewritten": parsed(hand_text)},
    )
    assert "sampling.patch.c" in differs and "name" not in differs and "select.where.license.in" not in differs


def test_the_designer_writes_t_into_the_blocks_that_have_time_and_none_at_one_frame() -> None:
    """The `t patch` of the designer: at 1 the definition it writes is the one it wrote before it had the field,
    above 1 the blocks of a time series name the frames of a crop, and the controls read it back."""
    from mia_buffers.spec import load_spec_text

    controls = {
        "name": "series", "paths": "datasets/**", "dims": ["2D", "2D+t", "3D", "3D+t"], "lic": ["CC0-1.0"],
        "allowUnknown": False, "annRequired": False, "sources": ["manual"], "minVox": 0,
        "patch": 256, "level": 2, "patchZ": 32, "dedup": True, "T": 0.5,
        "cropsTrain": 100, "cropsVal": 10, "cropsTest": 10, "maxCrops": 64, "holdout": "",
    }  # fmt: skip
    filled = (
        "const filled = c => ({ ...c, dims: new Set(c.dims), lic: new Set(c.lic), sources: new Set(c.sources) });\n"
    )
    before, one, eight = run_js(
        filled + "print([input.controls, { ...input.controls, patchT: 1 }, { ...input.controls, patchT: 8 }]"
        ".map(c => toSpecYaml(filled(c), 'a'.repeat(40), 'o/catalog')));",
        {"spec.js": "toSpecYaml"},
        {"controls": controls},
    )
    assert one == before and "{t: " not in one  # controls without the field, and the field at 1: the same text
    patch = load_spec_text(eight).sampling.patch.model_dump(by_alias=True, exclude_none=True)
    assert patch["2D+t"] == {"t": 8, "y": 256, "x": 256} and patch["3D+t"] == {"t": 8, "z": 32, "y": 256, "x": 256}
    assert patch["2D"] == {"y": 256, "x": 256} and patch["3D"] == {"z": 32, "y": 256, "x": 256}
    spec = load_spec_text(eight)
    assert (spec.axes(), spec.size()) == ("tzyx", {"t": 8, "z": 32}) and load_spec_text(one).axes() == "zyx"
    read = run_js(
        "print([fromSpec(input.eight).patchT, fromSpec(input.one).patchT]);",
        {"spec.js": "fromSpec"},
        {name: load_spec_text(text).model_dump(mode="json", by_alias=True, exclude={"warnings"})
         for name, text in (("eight", eight), ("one", one))},
    )  # fmt: skip
    assert read == [8, 1]
    index, designer = FILES["index.html"], squeezed(FILES["designer.js"])
    options = "".join(f"<option>{frames}</option>" for frames in (1, 2, 4, 8, 16, 32))
    assert f'id="patchTField">t patch <select id="patchT">{options}</select>' in index
    shown = squeezed('$("patchTField").hidden = !(C.dims.has("2D+t") || C.dims.has("3D+t"));')
    assert shown in designer  # the field is there when a dimensionality with time is selected


def test_a_buffer_is_one_page_and_the_tabs_name_no_spec_and_no_preparation() -> None:
    """The Buffers tab lists buffers, each opening its own page of five steps; there is no list of specs, no list
    of every round's buffer and no Preparation tab. The requests stay reachable from Datasets."""
    index, flow = FILES["index.html"], squeezed(FILES["flow.js"])
    assert 'data-tab="preparation"' not in index and 'data-view="designer"' not in index
    assert all(f'data-step="{step}"' in index for step in ("define", "prepare", "plan", "source", "serve"))
    assert has('el("a", { href: "#preparation"', squeezed(FILES["datasets.js"]))
    assert count('pageOf("/subjects/buffer", "subjects")') == 1 and not has('source: pageOf("/buffers", "buffers"),')
    assert has('class: "btn primary", href: "#buffers/new",') and has('"New buffer"')
    assert not has("Buffer specs") and not has("specControls")
    # an old address of a buffer's page still opens it
    assert not has('"#specs/"') and has('if (name === "specs" && rest.length)')
    assert has('buffer: key => "#buffer/" + encodeURIComponent(key)')
    # the strip, and what is not a step
    assert has("stripOf(subject?.stage, step, shown.far)", flow)
    assert has("stepToShow(subject.stage, asked || (shown.named ? null : stepOf(subject.stage)), shown.far)", flow)
    assert has('el("summary", { class: "btn", title: BUTTON_HELP.more }, "Actions…")', flow) and has(
        "actionBar(subject, redraw, ", flow
    )
    assert has("bar.prepend(", flow) and has('document.querySelectorAll("details.more[open]")')  # Clone first; closes
    assert has("bufferTimeline(entries, actions, cases)", flow) and has("shelvedNotice(subject.shelved)", flow)
    # the stream redraws the buffer's page, not a subject's
    assert has("if (onScreen.redraw) onScreen.redraw();") and has("onScreen.redraw = null;")


def test_the_definition_is_controls_and_yaml_over_one_text() -> None:
    """Step 1. The definition is one text with two views: the Controls tab writes it, the YAML tab is read back
    into the controls by the service. Under it is its plan, as a summary or as its datasets. Nothing is saved
    before the step's button, and a saved buffer's change is an `edit`."""
    index, designer, flow = FILES["index.html"], squeezed(FILES["designer.js"]), squeezed(FILES["flow.js"])
    assert all(f'id="{name}"' in index for name in ("tabControls", "tabYaml", "specText", "controlsLock"))
    assert all(f'id="{name}"' in index for name in ("tabSummary", "tabList", "paneSummary", "paneList", "kpis"))
    assert 'data-step="datasets"' not in index
    assert 'id="filterBox"' not in index and not has("Create buffer", designer) and not has("designFrom")
    # one text: what the YAML tab holds while that is not what the controls write, else what they write
    assert has("export const definition = () => TEXT ?? toSpecYaml(C, S.ref, S.meta.catalog_repo);", designer)
    assert has('api("/specs/parse"', designer) and has("Object.assign(C, fromSpec(parsed));", designer)
    assert has("spec: definition(), page", designer)  # the plan is of the definition, not of the controls alone
    # a control was changed: the controls are the definition again
    assert has("function touched() { TEXT = null; INVALID = null;", designer)
    # YAML that does not parse: the controls keep their values, nothing is planned or sent, the way on is closed
    assert has("INVALID = error.message.split", designer) and has("if (INVALID) return", designer)
    assert has("export const problem = () =>", designer) and has("disabled: !!problem()", flow)
    # YAML that holds what no control shows: the controls are read-only, and say what they cannot show
    assert has('$("controlsLock").disabled = LOCKED || LOST.length > 0;', designer)
    assert has("the controls do not show", designer)
    # a redraw the stream asked for leaves a definition someone is changing alone
    assert has("if (changed()) return;", designer)
    # the numbers of the summary, and the check of the list that takes a dataset out
    assert has('$("kpis").replaceChildren(tile("Datasets that fit"', designer)
    assert has("C.exclude.add(x.id);", designer) and has("C.exclude.delete(id);", designer)
    # saving: a new subject and no action; a saved buffer's change is an edit that names the revision it was made at
    assert has("body: JSON.stringify({ spec: definition() })", flow) and has('api("/specs", {', flow)
    assert has('{ action: "edit", spec: definition(), revision: baseRevision(), key: newKey() }', flow)


def test_the_prepare_step_prepares_for_the_buffer_and_goes_on_with_what_is_prepared() -> None:
    """Prepare lists the datasets that fit, each with a check as on the Datasets list, and the requests this
    buffer filed. A request filed there names the buffer and leaves the person on the step. The way forward plans
    over whatever is prepared now, and always stops at the plan."""
    flow, actions = squeezed(FILES["flow.js"]), squeezed(FILES["actions.js"])
    assert has('pageOf("/subjects/prep", "subjects", () => ({ buffer: subject.number }))', flow)
    assert has("...(owner == null ? {} : { buffer: owner })", actions)
    assert has('if (owner == null) location.hash = "#find/" + action.number;', actions)
    # any row can be checked, prepared or at review too
    assert has("select: { chosen, id: x => x.id, onchange: show }", flow)
    # both lists file the same requests: Restart's says so, Resume's says nothing
    assert has('(restart ? "restart: true\\n" : "") +', actions) and not has("again: true", actions)
    assert has('{ action: "go", plan_first: true, revision: subject.revision, key: newKey() }', flow)
    assert count("plan_first: true") == 1 and has("title: BUTTON_HELP.plan", flow)  # every plan stops for its Run
    assert has("disabled: !!blocker || !!subject.asked", flow)


def test_a_steps_own_button_takes_the_step_out_of_the_address() -> None:
    """A step's own button (Continue, Run: stage, Approve and serve, Plan a new version) moves the buffer's stage,
    and the page goes on with it: once the action is sent the address names the buffer alone, which shows the step
    of the stage, whatever step and version it named before, and the page is read again."""
    body = (
        "const asked = [], addresses = [];\n"
        "globalThis.location = { hash: '#buffer/b%201/i7-e2/prepare' };\n"
        "globalThis.history = { replaceState: (state, title, address) => {\n"
        "  addresses.push(address); location.hash = address; } };\n"
        "globalThis.fetch = async path => {\n"
        "  asked.push(path);\n"
        "  return { ok: false, status: 404, statusText: 'none', text: async () => '' };\n"
        "};\n"
        "onward({ key: 'b 1' })();\n"
        "await new Promise(done => setTimeout(done));\n"
        "print([addresses, asked]);"
    )
    addresses, asked = run_js(body, {"flow.js": "onward"})
    assert addresses == ["#buffer/b%201"] and asked == ["/subjects/buffer/b%201"]
    flow = squeezed(FILES["flow.js"])
    assert has("sendAction(subject, go, onward(subject))", flow)  # Continue and Plan a new version
    assert has("sendAction(subject, run, onward(subject))", flow)  # Run: stage
    assert has("sendAction(subject, approval(subject), onward(subject))", flow)  # Approve and serve


def test_steps_four_to_six_are_the_rounds_own_buttons_and_back_is_a_cancel() -> None:
    """Plan, Source and Serve are the round's stages. Forward is the approve of that stage (the first after the
    host check); back from Plan and Source asks, then cancels the round; Serve names the version by its id."""
    flow = squeezed(FILES["flow.js"])
    assert has("askHosts({ spec: subject.key }, (hosts, approveFor) =>", flow)
    assert has("...(hosts.length ? { approve_hosts: hosts, approve_for: approveFor } : {})", flow)
    assert has('{ action: "approve", revision: subject.revision, key: newKey() }', flow)
    assert has('disabled: subject.stage !== "staged" || !!subject.asked', flow)  # Approve and serve
    assert has('sendAction(subject, { action: "cancel", key: newKey() }, redraw)', flow) and has(
        'stay: "Keep the round" }, () => {', flow
    )
    assert has("droppedNotices(subject, board, redraw)", flow) and has("poolTable(version.id", flow)
    # step 4's buttons are drawn above its datasets table, in the pane
    assert has(
        '...(here ? droppedNotices(subject, board, redraw) : []), buttons, version ? card("The datasets of this version"',
        flow,
    )
    assert has("nextLink(subject), buttons, );", flow)
    # while sourcing, the step says what it waits for: the datasets still to be staged
    assert has("restLine(board, S.meta.sourcing)", flow)
    assert has("`Sourcing: ${num(stillRunning(board).length)} datasets to go.`", flow)
    # the plan is shown as the round wrote it, as text
    assert has("planning ? null : roundPlan(entries, shown.version?.id)", flow) and has("markdown(plan.body", flow)
    # the round's buttons are on the version the buffer's stage is about, never on another one
    assert has('const here = shown.live && stepOf(subject.stage) === "plan"', flow)
    assert has('const here = shown.live && stepOf(subject.stage) === "source"', flow)
    # step 5: the id a training run names, never the buffer's name
    assert has('buffer="${version.id}"', flow)
    # with the package that holds the client, and a length for the train split, which the dataset asks for
    assert has("# pip install mia-buffers", flow) and has("n_samples=4000)`", flow)
    assert count("plan_first: true") == 1  # one place builds a plan's go: step 2 and "Plan a new version" share it


def test_the_source_step_counts_every_dataset_that_is_not_on_disk() -> None:
    """The Source step's sentence counts each dataset that is not on disk by what it does, so the numbers add up
    to the version's datasets, and names the stage jobs a round runs at once where datasets wait for one. A job
    on a dataset's row links its record."""
    statuses = ["servable"] * 2 + ["staging"] * 2 + ["pending"] * 6 + ["waiting-lock", "blocked", "failed"]
    statuses += ["waiting-slot"] * 3 + ["waiting-host"] * 4 + ["waiting-retry"]
    board = [{"status": status} for status in statuses]
    body = "print([restLine(input, { parallel: 8 }), restLine(input), restLine(input.slice(0, 2))]);"
    limits, bare, none = run_js(body, {"flow.js": "restLine"}, board)
    assert limits == (
        " 2 being staged, 6 waiting for their turn (8 jobs at once in a round), "
        "3 waiting for a slot on their host, 4 waiting for a host that rests, 1 waiting for their next attempt, "
        "1 waiting for a lock on the raw cache, 1 waiting for room in the raw cache, 1 failed."
    )
    # a row that waits for a host names it as data, and the page links the host's page from that
    pool = squeezed(FILES["buffers.js"])
    assert has('cell: x => (x.host ? el("span", {}, x.reason, " · ", hostLink(x.host)) : x.reason || "")', pool)
    # a failed row of the round's own version whose job left a record can be sent back: the retry names both
    assert has('again && x.job && x.status === "failed" ? el("span", {}, job, " ", tryAgain(x, again)) : job', pool)
    flow = squeezed(FILES["flow.js"])
    assert has('shown.live && subject.actions.includes("retry")', flow)
    assert has('{ action: "retry", record: row.record, job: row.job, key: newKey() }', flow)
    assert not has("poolTable(id, levelsKey, ", pool)  # a version's own page shows the rows and offers nothing
    assert "6 waiting for their turn, 3 waiting" in bare and none == ""


def test_the_source_step_says_what_an_approve_at_a_gate_with_jobs_running_serves() -> None:
    """At `staged` with datasets still to be staged the step says how the version's sampling weight is split,
    each share with what it is a share of: on disk, failed, still to be staged (a dataset with a job, or waiting
    for a stage slot or a slot on its host), waiting for something outside the round, and waiting for a host
    that rests or for its next attempt, which the version serves without. The shares are of the whole version
    and add up; a few datasets may hold most of the weight, so the sentence never puts a count
    beside a share. With nothing left to stage the step says so."""
    board = [
        {"status": "servable", "weight": 0.44},
        {"status": "failed", "weight": 0.03},
        {"status": "staging", "weight": 0.02},
        {"status": "pending", "weight": 0.005},
        {"status": "waiting-slot", "weight": 0.005},
        {"status": "blocked", "weight": 0.4},
        {"status": "waiting-host", "weight": 0.08},
        {"status": "waiting-retry", "weight": 0.02},
    ]
    body = "print([gateLine(input), joinLater(input), gateLine(input.slice(0, 2)), joinLater(input.slice(0, 2)),"
    body += " gateLine(input.map(d => ({ status: d.status }))), gateLine(input.slice(0, 3))]);"
    line, later, quiet, none, bare, single = run_js(body, {"flow.js": "gateLine, joinLater"}, board)
    assert line == (
        " By sampling weight: 44% is on disk, 3% failed, 3% is still to be staged,"
        " 40% waits for files, a lock or room in the raw cache,"
        " 10% waits for a host that rests or for its next attempt."
        " The 3 datasets still to be staged join the buffer as they land."
    )
    assert later == " 3 datasets join later." and none == ""
    assert quiet == " By sampling weight: 94% is on disk, 6% failed. All staging jobs done."
    assert bare == " The 3 datasets still to be staged join the buffer as they land."  # a plan with no weights
    assert single.endswith(" The 1 dataset still to be staged joins the buffer as it lands.")
    flow = squeezed(FILES["flow.js"])
    assert has('here && subject.stage === "staged" ? gateLine(board) : ""', flow)
    assert has('"Approval serves what is on disk now." + joinLater(board)', flow)
    assert has("`Sourcing: ${num(stillRunning(board).length)} datasets to go.`", flow)


def test_the_serve_step_counts_the_datasets_still_to_land_and_names_none() -> None:
    """Spec finished-weight §5.5, §5.6: a version may serve while its last stage jobs run. The step says how many
    datasets are still being staged, with their share of the weight in play, and that a validation or test list
    read before they land is drawn without them. It names no dataset (the table under it does) and says nothing
    of those on disk: a board row's time is its last write, which buffer-api's start renews for every row."""
    board = [
        {"record": "a", "status": "servable", "weight": 0.9, "updated_at": 500},
        {"record": "slow", "status": "staging", "weight": 0.06, "updated_at": 90},
        {"record": "queued", "status": "pending", "weight": 0.04, "updated_at": 90},
        {"record": "big", "status": "blocked", "weight": 1.0, "updated_at": 10},
    ]
    body = "print([stagingLine(input), stagingLine(input.slice(0, 2)), stagingLine(input.slice(0, 1)),"
    body += " stagingLine(input.slice(0, 2).map(d => ({ status: d.status })))]);"
    two, one, none, bare = run_js(body, {"flow.js": "stagingLine"}, board)
    assert two == (
        "2 datasets with 10% of the sampling weight in play are still being staged and join this version as they"
        " land. A validation or test list read before then is drawn without them."
    )
    assert one == (
        "1 dataset with 6% of the sampling weight in play is still being staged and joins this version as it"
        " lands. A validation or test list read before then is drawn without it."
    )
    assert none == ""  # every dataset on disk: the step says nothing, however late a row was written
    assert bare.startswith("1 dataset is still being staged")  # a plan with no weights
    flow = squeezed(FILES["flow.js"])
    assert has("stagingLine(board)", flow) and not has("/events?limit=200", flow)
    assert has('el("a", { href: "#job/" + x.job }, x.job.replace(/^.*\\//, ""))', squeezed(FILES["buffers.js"]))


DESIGNER_STUB = """
// the service, as the designer reaches it: /specs/parse answers the parsed spec of a known text (of any other, the
// fallback's: the text the controls write for it), /plan an empty plan
const { S } = await import(input.api);
S.ref = "a".repeat(40);
globalThis.fetch = async (path, options) => {
  const body = JSON.parse(options.body);
  const answer = path === "/plan" ? { rows: [], total: 0, summary: {} } : { spec: input.parsed[body.spec] || input.fallback };
  return { ok: true, status: 200, text: async () => JSON.stringify(answer) };
};
const later = ms => new Promise(done => setTimeout(done, ms));
"""


def designer(body: str, texts: dict[str, str], more: dict | None = None) -> Any:
    """Run `body` over designer.js with its controls bound and the service stubbed; `texts` name the definitions
    the stub can parse (`input.texts.<name>`), and `more` is read as `input.<name>` too."""
    from mia_buffers.spec import load_spec_text

    def parsed(text: str) -> dict:
        return load_spec_text(text).model_dump(mode="json", by_alias=True, exclude={"warnings"})

    return run_js(
        DESIGNER_STUB + "bindControls();\n" + body,
        {"designer.js": "bindControls, ensureDefinition, definition, changed, baseRevision, showDesigner, problem"},
        {
            "api": (UI_DIR / "api.js").as_uri(),
            "texts": texts,
            "parsed": {text: parsed(text) for text in texts.values()},
            "fallback": parsed(next(iter(texts.values()))),
            **(more or {}),
        },
    )


def _definitions() -> dict[str, str]:
    by_hand = (Path(__file__).parent / "fixtures" / "buffers" / "spec.yaml").read_text()
    return {"first": by_hand, "second": by_hand.replace("name: ", "name: other-", 1)}


def test_a_definition_changed_elsewhere_is_not_overwritten_by_an_edit_made_before_it() -> None:
    """Two tabs. While a person changes a buffer's definition, a redraw brings a newer stored text (someone
    else's edit). What they typed is kept, and it keeps the revision it was made at: the service refuses their
    save. A definition nobody is changing follows the stored one, with its revision."""
    kept, moved, followed = designer(
        "const at = (revision, text) => ({ key: 'a', revision, actions: ['edit'], data: { spec: text } });\n"
        "await ensureDefinition(at(1, input.texts.first));\n"
        "const name = document.getElementById('specName');\n"
        "name.value = 'typed here'; name.fire('change');\n"  # the person changes a control
        "await ensureDefinition(at(2, input.texts.second));\n"  # the other tab's edit arrives
        "const kept = [changed(), definition().includes('typed here'), baseRevision()];\n"
        "await ensureDefinition(at(3, definition()));\n"  # this page's own text is the stored one now
        "const moved = [changed(), baseRevision()];\n"
        "await ensureDefinition(at(4, input.texts.second));\n"  # nobody is typing: the stored text is shown
        "print([kept, moved, [changed(), definition() === input.texts.second, baseRevision()]]);",
        _definitions(),
    )
    assert kept == [True, True, 1] and moved == [False, 3] and followed == [False, True, 4]
    assert has("revision: baseRevision()", squeezed(FILES["flow.js"]))


def test_an_empty_pool_is_said_in_the_numbers_words_and_never_as_a_plan_error() -> None:
    """105 datasets fit and none is prepared: the planner's `no dataset admitted` is what the numbers show, so the
    page says how many fit and are not prepared, or that none fits. Any other error stays an error."""
    plan = {"errors": ["no dataset admitted", "splits.stratify_by is not implemented; remove it"]}
    body = "print(input.map(plan => [emptyPool(plan), planErrors(plan)]));"
    waiting, one, none, served, unread = run_js(
        body,
        {"designer.js": "emptyPool, planErrors"},
        [
            plan | {"summary": {"not_prepared": 105}},
            plan | {"summary": {"not_prepared": 1}},
            plan | {"summary": {"not_prepared": 0}},
            {"errors": [], "summary": {"not_prepared": 3}},
            None,
        ],
    )
    other = ["splits.stratify_by is not implemented; remove it"]
    assert waiting == ["None of the 105 datasets that fit is prepared yet", other]
    assert one == ["The one dataset that fits is not prepared yet", other]
    assert none == ["No dataset fits this definition", other]
    assert served == [None, []] and unread == [None, []]
    designer_text, flow = squeezed(FILES["designer.js"]), squeezed(FILES["flow.js"])
    assert has("for (const msg of planErrors(S.plan))", designer_text)  # step 1 and 2's messages
    assert has('return errors.length ? "the plan has errors: " + errors.join("; ") : emptyPool(plan);', flow)


def test_a_redraw_leaves_a_number_being_typed_alone() -> None:
    """A crop count is taken when its field is left. A redraw of the step (the stream, the poll) before that does
    not put the old number back into the field."""
    typed = designer(
        "const field = document.getElementById('cropsTrain');\n"
        "field.value = '25000';\n"  # typed, the field not left yet
        "showDesigner();\n"
        "print(field.value);",
        _definitions(),
    )
    assert typed == "25000"


def test_a_new_buffer_has_no_name_and_is_not_saved_without_one() -> None:
    """A new buffer's name is empty, and the YAML says so. The way forward is closed until a name is typed; a name
    of blanks is none."""
    empty, blank, named = designer(
        "await ensureDefinition(null);\n"
        "const name = document.getElementById('specName');\n"
        "const now = () => [name.value, problem(), definition().split('\\n')[1]];\n"
        "const empty = now();\n"
        "name.value = '  '; name.fire('change');\n"
        "const blank = now()[1];\n"
        "name.value = 'em pool'; name.fire('change');\n"
        "print([empty, blank, now()]);",
        _definitions(),
    )
    assert empty == ["", "the buffer needs a name", 'name: ""'] and blank == "the buffer needs a name"
    assert named == ["em pool", None, "name: em pool"]
    assert 'id="specName" size="26" required' in FILES["index.html"]


def test_the_crop_geometry_says_its_footprint_on_one_line_and_what_a_deep_crop_adds_on_the_next() -> None:
    """Under the crop geometry the first line says the footprint and the levels. A definition that selects volumes
    with a z patch above 1 gets a second line for the planes a crop covers."""
    plane, deep = designer(
        "const lines = () => document.getElementById('footprint').children.map(textOf);\n"
        "showDesigner(); await later(50);\n"
        "const plane = lines();\n"
        "const volumes = document.getElementById('dims').children[2].children[0];\n"  # the 3D chip
        "volumes.checked = true; volumes.fire('change'); await later(400);\n"
        "print([plane, lines()]);",
        _definitions(),
    )
    assert plane == ["footprint 1,024 px = 256 × 4 · levels 1, 2, 4"]
    assert deep == [plane[0], "3D crops 32 planes deep, 128 at the coarsest level"]


def test_the_z_patch_is_asked_only_of_a_definition_that_selects_volumes() -> None:
    """The z patch is written only into the 3D and 3D+t blocks, so the control shows only while one of them is
    selected, as the t patch does for a time series."""
    hidden = designer(
        "const field = document.getElementById('patchZField');\n"
        "const chip = index => document.getElementById('dims').children[index].children[0];\n"
        "const pick = (index, on) => { chip(index).checked = on; chip(index).fire('change'); return field.hidden; };\n"
        "await ensureDefinition(null);\n"
        "print([field.hidden, pick(2, true), pick(2, false), pick(3, true), pick(1, true)]);",
        _definitions(),
    )
    assert hidden == [True, False, True, False, False]  # 2D alone, then 3D, none, 3D+t, 3D+t with 2D+t
    assert 'id="patchZField">z patch <select id="patchZ">' in FILES["index.html"]


def test_the_plan_of_a_definition_is_a_summary_or_its_datasets() -> None:
    """Under the definition its plan has two tabs: Summary (the numbers and charts) and Datasets (the list, where
    a dataset is taken out). One shows at a time. The summary says the size upstream of every dataset that fits,
    in PB from 1000 TB on, and what staging the pool is estimated to write."""
    panes, tiles = designer(
        "const service = globalThis.fetch;\n"
        "globalThis.fetch = async (path, options) => path === '/plan'\n"
        "  ? { ok: true, status: 200, text: async () => JSON.stringify({ rows: [], total: 0, summary: input.summary }) }\n"
        "  : service(path, options);\n"
        "const pane = id => document.getElementById(id);\n"
        "const shown = () => ['paneSummary', 'paneList', 'paneControls'].map(id => !pane(id).hidden);\n"
        "showDesigner(); await later(50);\n"
        "pane('tabList').fire('click');\n"
        "const list = shown();\n"
        "pane('tabSummary').fire('click');\n"
        "print([[list, shown()], pane('kpis').children.map(tile => tile.children.map(textOf))]);",
        _definitions(),
        {"summary": {"fitting": 186, "bytes_pool": 1e9, "bytes_fitting": 2.5e15, "bytes_staged": 92.4e9}},
    )
    assert panes == [[False, True, True], [True, False, True]]  # the definition's own tabs stay as they were
    assert ">Datasets</button>" in FILES["index.html"] and "Datasets that fit (" not in FILES["designer.js"]
    by_label = {label: (value, note) for label, value, note in tiles}
    assert by_label["Size upstream"] == ("2.5 PB", "total size of every fitting dataset's files")
    assert by_label["Est. staging size"] == ("92.4 GB", "at most, uncompressed, for the prepared datasets")
    assert "Dimensionalities" not in by_label


def test_the_list_is_the_datasets_that_fit_and_nothing_narrows_it() -> None:
    """The summary counts the datasets that fit, and the list is those datasets: the page asks for the plan's
    rows with no filter of its own, so the numbers are those of the buffer that is saved. A dataset
    the patch does not fit, or whose record has no array shape, is counted where datasets leave and not listed."""
    asked = designer(
        "const pages = [];\n"
        "const service = globalThis.fetch;\n"
        "globalThis.fetch = async (path, options) => {\n"
        "  if (path === '/plan') pages.push(JSON.parse(options.body).page);\n"
        "  return service(path, options);\n"
        "};\n"
        "showDesigner(); await later(50);\n"
        "print(pages.map(page => Object.keys(page).sort()));",
        _definitions(),
    )
    assert asked == [["dir", "limit", "offset", "q", "sort"]]
    assert "The datasets that fit this definition" in FILES["index.html"]


def test_yaml_typed_into_one_buffer_never_lands_in_the_next_one_opened() -> None:
    """The YAML tab is read after a pause in typing. Opening another buffer within that pause drops the read: the
    buffer opened shows its own definition, unchanged."""
    shown = designer(
        "const at = (key, text) => ({ key, revision: 1, actions: ['edit'], data: { spec: text } });\n"
        "await ensureDefinition(at('a', input.texts.first));\n"
        "const box = document.getElementById('specText');\n"
        "box.value = input.texts.second; box.fire('input');\n"  # typed into a's YAML tab
        "await ensureDefinition(at('b', input.texts.first));\n"  # b is opened before the pause ends
        "await later(700);\n"
        "print([definition() === input.texts.first, changed()]);",
        _definitions(),
    )
    assert shown == [True, False]


def test_the_prepare_step_checks_every_unprepared_dataset_whatever_page_shows_it() -> None:
    """Check all unprepared takes the datasets that fit and are unprepared from the plan, a page of 200 at a time,
    so that one Resume prepares them: 450 of them are three questions, each from where the last one ended."""
    body = (
        "const asked = [];\n"
        "globalThis.fetch = async (path, options) => {\n"
        "  const { spec, page } = JSON.parse(options.body);\n"
        "  asked.push([path, spec, page.offset, page.limit, page.preparation]);\n"
        "  const rows = input.ids.slice(page.offset, page.offset + page.limit).map(id => ({ id }));\n"
        "  return { ok: true, status: 200, text: async () => JSON.stringify({ rows, total: input.ids.length }) };\n"
        "};\n"
        "const ids = await unpreparedIds('the spec');\n"
        "print([asked, ids.length, ids[0], ids[449]]);"
    )
    asked, found, first, last = run_js(body, {"flow.js": "unpreparedIds"}, {"ids": [f"d{n}" for n in range(450)]})
    assert asked == [["/plan", "the spec", offset, 200, "unprepared"] for offset in (0, 200, 400)]
    assert (found, first, last) == (450, "d0", "d449")
    flow = squeezed(FILES["flow.js"])
    assert has("for (const id of await unpreparedIds(subject.data.spec)) chosen.add(id);", flow)
    assert has("checkAll.disabled = !m.unprepared;", flow) and has("chosen.clear(); table.reload();", flow)


def test_prepare_plans_what_is_stored_and_the_versions_are_a_menu_in_the_heading() -> None:
    """The Prepare step's numbers and its way forward are of the stored definition, which is what the round will
    run, not of a change that was made on step 1 and not saved. A buffer's versions are a menu in the heading, which
    every step shows: after a round that failed or was cancelled the buffer rests at Prepare, and its versions are
    still one click away. No step lists them again."""
    flow = squeezed(FILES["flow.js"])
    prepare = flow[flow.index("functionprepareStep(") : flow.index("//----step3")]
    assert has("JSON.stringify({ spec: subject.data.spec, page })", prepare) and "definition()" not in prepare
    assert "ensureDefinition" not in prepare
    assert "versionsCard" not in flow
    # a row of the menu: the id, the state as a pill and when it changed; it opens the buffer's page at that version
    assert has("[statePill(stateOf(version)), when(version.latest_event.at)]", flow)
    assert has("href: versionHash(subject, version.id)", flow)
    assert has("load(`/buffers?limit=200&spec=${subject.number}`)", flow)
    assert has("viewFlow(fresh ? null : decoded(rest[0]), rest.slice(1).map(decoded))")


def test_the_version_shown_is_the_rounds_or_the_served_one_until_another_is_picked() -> None:
    """A buffer's page shows one of its versions. Named none, that is the version the buffer's stage is about (a
    round in progress, else the one being served), which carries the round's buttons (`live`). Another one, picked
    from the menu, opens as far as its own state reached: Serve for one that serves or idles while a newer round
    plans, Source for one that was registered and then retired, Plan for one that only planned."""
    event = lambda kind: {"kind": kind, "at": 1}  # noqa: E731
    versions = [
        {"id": "i7-e3", "latest_event": event("plan-review"), "config": None},
        {"id": "i7-e2", "latest_event": event("serving"), "config": {}},
        {"id": "i7-e1", "latest_event": event("retired"), "config": {}},
        {"id": "i7-e0", "latest_event": event("retired"), "config": None},
    ]
    planning = {"stage": "plan-review", "serving": "i7-e2"}
    cases = [
        [planning, versions, None, "i7-e3"],  # the round in progress
        [planning, versions, "i7-e2", "i7-e3"],  # the one being served, picked while a newer round waits
        [planning, versions, "i7-e1", "i7-e3"],
        [planning, versions, "i7-e0", "i7-e3"],
        [planning, versions, "i9-e9", "i7-e3"],  # an id the buffer has no version of
        [{"stage": "serving", "serving": "i7-e2"}, versions[1:], None, "i7-e2"],
        [{"stage": "cancelled", "serving": "i7-e2"}, versions, None, "i7-e3"],  # resting: the one being served
        [{"stage": "cancelled", "serving": None}, versions, None, "i7-e3"],  # resting, none served: the newest
        [{"stage": "new", "serving": None}, [], None, None],
    ]
    body = (
        "print([input.cases.map(c => versionShown(...c)).map(s => [s.version?.id ?? null, s.live, s.far ?? null, s.named]),\n"
        "  stepToShow('plan-review', null, 'serve'), stepToShow('plan-review', 'serve', 'source'),\n"
        "  stepToShow('cancelled', 'prepare', 'serve'),\n"
        "  stripOf('plan-review', 'serve', 'serve').map(item => item.state).join(' ')]);"
    )
    shown, opened, ahead, resting, strip = run_js(
        body, {"flow.js": "versionShown", "steps.js": "stepToShow, stripOf"}, {"cases": cases}
    )
    assert shown == [
        ["i7-e3", True, None, None],
        ["i7-e2", False, "serve", "i7-e2"],
        ["i7-e1", False, "source", "i7-e1"],
        ["i7-e0", False, "plan", "i7-e0"],
        ["i7-e3", True, None, None],
        ["i7-e2", True, None, None],
        ["i7-e2", False, "serve", None],
        ["i7-e3", False, "plan", None],
        [None, False, None, None],
    ]
    # a picked version opens at its furthest step, an address asks for none ahead of it, a resting buffer opens at
    # Prepare whichever version is shown, and the strip reaches as far as the version does
    assert [opened, ahead, resting] == ["serve", "source", "prepare"]
    assert strip == "done done done done here"


def test_a_spec_that_says_why_it_excludes_is_more_than_the_ticks_can_hold() -> None:
    """Unchecking a dataset writes its id to `select.exclude.ids`. A reason beside it, or an excluded path, is
    something no control shows: specDiff names it, so the page keeps the text."""
    from mia_buffers.spec import load_spec_text

    def parsed(text: str) -> dict:
        return load_spec_text(text).model_dump(mode="json", by_alias=True, exclude={"warnings"})

    by_hand = (Path(__file__).parent / "fixtures" / "buffers" / "spec.yaml").read_text()
    plain = parsed(by_hand)
    reasoned = {
        **plain,
        "select": {**plain["select"], "exclude": {"paths": [], "ids": ["x"], "reasons": {"x": "blurry"}}},
    }
    checked = {**plain, "select": {**plain["select"], "exclude": {"paths": [], "ids": ["x"], "reasons": {}}}}
    ids, differs = run_js(
        "print([[...fromSpec(input.reasoned).exclude], specDiff(input.reasoned, input.checked)]);",
        {"spec.js": "fromSpec, specDiff"},
        {"reasoned": reasoned, "checked": checked},
    )
    assert ids == ["x"] and differs == ["select.exclude.reasons.x"]


def test_the_page_has_one_list_of_states_for_a_buffer_and_its_versions() -> None:
    """spec buffer-states §3.5: a version's state is the kind of its newest event, shown as it is stored, and a
    buffer's stage is one of the same words. The page maps no state to another word, and names none of the words
    a state had before; an asset's `ready` is the cache's and is shown as `cached`."""
    import re

    from mia_buffers.config import OLD_WORDS, STAGE_ACTIONS, VERSION_STATES

    scripts = "\n".join(text for name, text in FILES.items() if name.endswith(".js"))
    assert has('export const stateOf = version => version?.latest_event?.kind || "";') and "STAGE_OF" not in scripts
    old = "|".join(word for word in OLD_WORDS if word != "needs-human")
    named = re.findall(
        rf"""["'`]({old})["'`]|(?:^\s*|[{{,]\s*)({old}):""",  # a quoted word, or a key (not prose: "has approved:")
        "\n".join(line for line in scripts.splitlines() if "asset" not in line),
        re.M,
    )
    assert named == [] and not re.search(r"""\bkeep:|["']keep["']""", scripts)
    helps, steps = run_js(
        "print([input.map(stageHelp), input.map(stepOf)]);",
        {"dom.js": "stageHelp", "steps.js": "stepOf"},
        list(VERSION_STATES),
    )
    assert all(helps), dict(zip(VERSION_STATES, helps, strict=True))  # every state has its sentence
    assert set(VERSION_STATES) < set(STAGE_ACTIONS) and steps[VERSION_STATES.index("serving")] == "serve"


def test_a_stage_opens_at_its_step() -> None:
    """A buffer is five steps. A stage a round works or waits at is the step of that work; every other stage is
    Prepare, where a saved buffer rests. A hash may ask for a step already passed, never one ahead."""
    from mia_buffers.config import STAGE_ACTIONS

    steps, at, shown, words, can, strips = run_js(
        "print([STEPS, Object.fromEntries(input.stages.map(stage => [stage, stepOf(stage)])),\n"
        "  input.asks.map(([stage, asked]) => stepToShow(stage, asked)),\n"
        "  input.subjects.map(statusWord), input.subjects.map(editable).concat(editable(null)),\n"
        "  input.strips.map(([stage, shown]) => stripOf(stage, shown).map(item => item.state).join(' '))]);",
        {"steps.js": "STEPS, stepOf, stepToShow, statusWord, editable, stripOf"},
        {
            "stages": list(STAGE_ACTIONS),
            "asks": [
                ["plan-review", "serve"],
                ["plan-review", "define"],
                ["serving", "bogus"],
                ["new", None],
                [None, "prepare"],
                [None, None],
            ],  # fmt: skip
            "strips": [["plan-review", "plan"], ["plan-review", "define"], [None, "define"], ["serving", "serve"]],
            "subjects": [
                {"stage": "new", "status": "not started", "actions": ["edit", "go"]},
                {"stage": "plan-review", "status": "needs human", "actions": ["approve"]},
                {"stage": "sourcing", "status": "working", "actions": ["cancel"]},
                {"stage": "serving", "status": "done", "actions": ["go"]},
                {"stage": "stopped", "status": "in repair", "actions": ["edit", "go"]},
                {"stage": "retired", "status": "done", "actions": ["edit", "go"]},
                {"stage": "cancelled", "status": "shelved", "actions": ["unshelve"], "shelved": {"reason": "later"}},
            ],
        },
    )
    assert steps == ["define", "prepare", "plan", "source", "serve"]
    assert at == {
        "new": "prepare", "planning": "plan", "plan-review": "plan", "sourcing": "source", "staged": "source",
        "serving": "serve", "retired": "prepare", "stopped": "prepare", "cancelled": "prepare",
    }  # fmt: skip
    for stage, (status, _actions) in STAGE_ACTIONS.items():  # a round in progress is never shown as resting
        assert (at[stage] == "prepare") == (status not in ("working", "waiting") and stage != "serving"), stage
    # a buffer that is not saved (no stage) has its first step alone
    assert shown == ["plan", "define", "serve", "prepare", "define", "define"]
    assert strips == [
        "done done here ahead ahead", "here done done ahead ahead", "here ahead ahead ahead ahead",
        "done done done done here",
    ]  # fmt: skip
    assert words == [
        "saved, not started", "needs human", "working", "serving", "in repair", "retired", "shelved",
    ]  # fmt: skip
    assert can == [True, False, False, False, True, True, False, True]  # an unsaved buffer is editable


def test_a_datasets_page_lists_every_address_of_its_catalog_record_in_its_links_card() -> None:
    """Under the name stand only the links to what the workflows made (the issue, the saved crops). The Links card
    has every address of the catalog record: the dataset's own page, its DOI, each paper, the download, the code,
    the record and its pull request in the catalog repository, then the longer lists, each address once. A record
    is untrusted: only an http(s) address is a link, and any other is shown as text."""
    record = {
        "landing_url": "https://zenodo.org/records/1",
        "doi": "10.5281/zenodo.1",
        "publications": [
            {"title": "First <b>paper</b>", "doi": "10.1/a", "url": "https://journal.example/a"},
            {"title": None, "doi": "10.1/b", "url": None},
            {"title": "No address"},
        ],
        "data": {"download_url": "s3://bucket/data", "download_method": "aws-cli", "access": "open"},
        "ml": {"baseline_code_url": "javascript:alert(1)"},
        "provenance": {"evidence_urls": ["https://zenodo.org/records/1", "https://zenodo.org/api/records/1"]},
        "technical": {
            "sample": {"urls": ["https://zenodo.org/api/records/1/files/a.tif/content"]},
            "inspected_urls": ["https://zenodo.org/api/records/1", "ftp://old.example/x"],
        },
    }
    detail = {
        "row": {"id": "rec 1", "in_catalog": True, "state": "prepared", "issue": 9},
        "record": record,
        "dataset": {"folder": "rec 1"},
        "path": "datasets/2D/confocal/rec 1.yaml",
        "ref": "a" * 40,
        "requests": [],
    }
    row, links, bare = run_js(
        """
        globalThis.fetch = async () => ({ ok: true, status: 200, text: async () => "{}" });
        S.meta = { catalog_repo: "o/catalog", datasets_repo: "o/data", roots: { storage_root: "https://files.example/s" } };
        const titled = cards => cards.find(card => card.kids[0] && textOf(card.kids[0]) === "Links");
        const [links, ...cards] = datasetCards(input.detail);
        const more = titled(cards).kids.at(-1).kids;  // the card's dl: dt, dd, dt, dd, …
        const listed = more.map(node => node.tag === "dt" ? textOf(node) : node.kids[0].kids.map(line => line.kids.map(html).join("")));
        const unlinked = datasetCards({ row: { id: "x" }, record: { title: "x" }, path: null, requests: [] });
        print([html(links), listed, [unlinked[0].kids.length, !!titled(unlinked.slice(1))]]);
        """,
        {"api.js": "S", "datasets.js": "datasetCards"},
        {"detail": detail},
    )
    # the row: the issue and the saved crops, and no address of the record
    assert "https://github.com/o/data/issues/9" in row and "saved crops" in row
    assert "zenodo" not in row and "o/catalog" not in row

    def link_to(href: str, text: str = "", title: str = "") -> str:
        mark = "" if "github.com" not in href else row[row.index("<svg") : row.index("</svg>") + 6] + " "
        said = f' title="{title}"' if title else ""
        return f'<a href="{href}" target="_blank" rel="noopener"{said}>{mark}{text or href}</a>'

    catalog = "https://github.com/o/catalog"
    assert links == [
        "dataset page", [link_to("https://zenodo.org/records/1")],
        "doi", [link_to("https://doi.org/10.5281/zenodo.1", "10.5281/zenodo.1")],
        "paper", [
            link_to("https://journal.example/a", "First &lt;b>paper&lt;/b>"),  # a title is text
            link_to("https://doi.org/10.1/b"),
        ],
        "download", ["s3://bucket/data · aws-cli · open"],  # no address a browser opens: text
        "code", ["javascript:alert(1)"],
        "catalog record", [
            link_to(f"{catalog}/blob/{'a' * 40}/datasets/2D/confocal/rec%201.yaml", "datasets/2D/confocal/rec 1.yaml")
        ],
        "catalog PR", [
            link_to(
                f"{catalog}/pulls?q=is%3Apr%20head%3Aclaude%2Fdataset%2Frec%201",
                "pull requests from claude/dataset/rec 1",
                "the pull request that brought this record into the catalog: the ones opened from its branch",
            )
        ],
        "sample files", [link_to("https://zenodo.org/api/records/1/files/a.tif/content")],
        "evidence", [link_to("https://zenodo.org/api/records/1")],  # the dataset's page is not listed again
        "inspected", ["ftp://old.example/x"],
    ]  # fmt: skip
    assert 'href="javascript:' not in json.dumps(links)
    assert bare == [0, False]  # a record with no address and no place in the catalog: an empty row, and no card


PLANTED = "<script>alert(1)</script>"
JOB_ADDRESS = "issue-12/i12-e345/match-1"
JOB_RECORD = {
    "schema": 1,
    "job_id": "777",
    "workspace": JOB_ADDRESS,
    "submitted_at": "2026-11-14T10:00:00+00:00",
    "finished_at": "2026-11-14T10:05:00+00:00",
    "request": {"name": "match", "command": "claude -p … > claude.jsonl", "cpus": 2, "env": ["ANTHROPIC_API_KEY"]},
    "submit": {"queue": "local", "estimated_max_cost_usd": 0.1, "job_group": None},
    "outcome": {
        "state": "EXIT",
        "exit_code": 1,
        "exit_reason": "TERM_MEMLIMIT: job killed after reaching LSF memory usage limit",
        "exec_host": "node-1",
        "queue": "local",
    },
    "usage": {"max_mem": "2 Gbytes", "run_time": "61 second(s)"},
    "logs": {"stdout": "out-tail", "stderr": ""},
    "agent": {
        "prompt": "Match this dataset.",
        "model": "claude-opus",
        "cost_usd": 0.25,
        "num_turns": 3,
        "duration_ms": 1200,
        "turns": [
            {"role": "thinking", "text": "look at the record first"},
            {"role": "tool", "name": "Read", "input": {"file_path": "record.yaml"}, "error": False},
            {"role": "tool", "name": "Write", "input": {"content": PLANTED + "x" * 200}, "error": True},
            {"role": "assistant", "text": f"done\n{PLANTED}", "sub": True},
            "not a turn",
            {"role": "unheard-of"},
        ],
    },
}
# a record's page as a test reads it: its HTML text, the tags it is built of, its text, and each fold
JOB_SHOWN = (
    "const shownOf = root => ({ html: html(root), tags: [...new Set(walk(root).map(node => node.tag))],"
    " text: textOf(root), folds: walk(root).filter(node => node.tag === 'details').map(fold =>"
    " ({ open: 'open' in fold.attrs, cls: fold.attrs.class, summary: textOf(fold.children[0]),"
    " body: textOf(fold.children[1]) })) });\n"
)


def test_a_jobs_record_is_shown_as_text_never_as_markup() -> None:
    """What a job printed stays text: a tag in a turn or in a tool's input makes no element. An agent's prompt, its
    thinking and each tool call are closed folds; a failed call says so and a sub-agent's turn is indented."""
    full, bare = run_js(
        JOB_SHOWN
        + "print(input.map(record => shownOf(el('div', {}, ...jobView(record, 'issue-12/i12-e345/match-1')))));",
        {"dom.js": "el", "job.js": "jobView"},
        [JOB_RECORD, {"schema": 1, "request": {"command": "sleep 1"}, "submit": {"queue": "local"}}],
    )
    assert "script" not in full["tags"] and "<script" not in full["html"] and full["text"].count(PLANTED) == 3
    assert f'<div class="turn said subagent">done\n{PLANTED.replace("<", "&lt;")}</div>' in full["html"]
    assert full["html"].startswith(f'<div><h2>match</h2><div class="small mono">{JOB_ADDRESS}</div><dl class="kv">')
    assert '<dt>state</dt><dd><span class="pill warn">EXIT</span></dd><dt>exit code</dt><dd>1</dd>' in full["html"]
    for shown in ("<dd>local</dd>", "<dd>node-1</dd>", "<dd>777</dd>", "<dd>2026-11-14T10:00:00+00:00 (", "<dd>3</dd>"):
        assert shown in full["html"], shown
    for shown in ("<dt>peak memory</dt><dd>2 Gbytes</dd>", "<dt>run time</dt><dd>61 second(s)</dd>", "<dd>$0.25</dd>"):
        assert shown in full["html"], shown
    assert (
        "<dt>ended by LSF</dt><dd>TERM_MEMLIMIT: job killed after reaching LSF memory usage limit</dd>" in full["html"]
    )
    assert "average memory" not in full["text"] and "still running" not in full["text"]  # only what the record has
    prompt, thinking, read, write = full["folds"]
    assert not any(fold["open"] for fold in full["folds"])
    assert (prompt["summary"], prompt["body"]) == ("Prompt", "Match this dataset.")
    assert (thinking["summary"], thinking["body"]) == ("Thinking", "look at the record first")
    assert (read["summary"], read["body"]) == ('Read {"file_path":"record.yaml"}', '{\n  "file_path": "record.yaml"\n}')
    whole = json.dumps({"content": PLANTED + "x" * 200}, separators=(",", ":"))
    assert write["summary"] == f"Write {whole[:120]}… failed" and write["body"].count("x") == 200
    assert "unheard-of" not in full["text"] and "not a turn" not in full["text"]
    assert "<h2>Script</h2><pre>claude -p … > claude.jsonl</pre>" in full["html"]
    assert '<dt>cpus</dt><dd>2</dd><dt>env</dt><dd>["ANTHROPIC_API_KEY"]</dd>' in full["html"]
    assert "<dt>estimated_max_cost_usd</dt><dd>0.1</dd>" in full["html"] and "job_group" not in full["text"]
    assert '<div class="sub">stdout</div><pre>out-tail</pre>' in full["html"] and "stderr" not in full["text"]
    # a record with its first half alone: the job's name is its workspace's, and nothing is said about an agent
    assert bare["html"].startswith("<div><h2>match-1</h2>")
    assert "This job is still running, or its end was not recorded." in bare["text"]
    assert "Conversation" not in bare["text"] and "Output" not in bare["text"] and bare["folds"] == []
    assert '"./markdown.js"' not in FILES["job.js"]  # nothing of a record is read as markdown


def test_a_jobs_record_shows_what_it_fetched_per_host_and_minute() -> None:
    """The record's transfer rows are a card: a row per host (most bytes first) with its rates over the minutes it
    has rows for and the attempts that failed, then each host's minutes in a closed fold. A host's name stays text,
    a refusal and the lines left out are said, and a record with none of it has no card."""
    minute = {"host": "a.example", "requests": 4, "peak": 2, "connection_seconds": 100.0, "backoff_seconds": 1.0}
    rows = [
        {**minute, "minute": 29942794, "bytes": 3_000_000, "answers": {"206": 3, "dropped": 1}, "final": {}},
        {**minute, "minute": 29942795, "bytes": 9_000_000, "answers": {"206": 4}, "final": {"timeout": 1}},
        {"host": PLANTED, "minute": 29942794, "bytes": 5, "requests": 1, "peak": 1, "answers": {"404": 1}},
        "not a row",
    ]
    full, refused, bare = run_js(
        JOB_SHOWN
        + "print(input.map(record => shownOf(el('div', {}, ...jobView(record, 'issue-12/i12-e345/stage-x')))));",
        {"dom.js": "el", "job.js": "jobView"},
        [{"transfers": rows, "transfers_dropped": 2}, {"transfers_refused": "too many rows"}, {"outcome": {}}],
    )
    assert "<h2>Transfers</h2>" in full["html"] and "script" not in full["tags"]
    summary = (
        '<td>a.example</td><td class="num">2</td><td class="num">12.0 MB</td><td class="num">100.0 KB/s</td>'
        '<td class="num">60.0 KB/s</td><td class="num">2</td><td class="num">8</td><td>dropped ×1</td>'
        '<td>timeout ×1</td><td class="num">2 s</td>'
    )
    assert summary in full["html"]
    assert full["html"].index("<td>a.example</td>") < full["html"].index(PLANTED.replace("<", "&lt;"))
    assert "<td>404 ×1</td><td>—</td>" in full["html"]  # the second host: a failed attempt, nothing given up
    assert [fold["summary"] for fold in full["folds"]] == ["a.example by minute", f"{PLANTED} by minute"]
    assert not any(fold["open"] for fold in full["folds"])
    assert '<td>2026-12-06 14:34</td><td class="num">3.0 MB</td>' in full["html"] and "width:100%" in full["html"]
    assert "206 ×3, dropped ×1" in full["folds"][0]["body"]
    assert "2 line(s) of the job's transfer files were left out" in full["text"]
    assert "were not read: too many rows." in refused["text"] and "<table" not in refused["html"]
    assert "Transfers" not in bare["text"]


def test_a_finished_job_that_printed_nothing_says_so() -> None:
    """A record whose job ended holds the ends of its stdout and stderr: with both empty the Output card says that
    the job printed nothing. A record without them (the job's end was not recorded) has no Output card."""
    silent, running = run_js(
        JOB_SHOWN + "print(input.map(record => shownOf(el('div', {}, ...jobView(record, 'a/b')))));",
        {"dom.js": "el", "job.js": "jobView"},
        [{"outcome": {"state": "EXIT"}, "logs": {"stdout": "", "stderr": ""}}, {"request": {"cpus": 1}}],
    )
    assert "<h2>Output</h2>" in silent["html"]
    assert "No output: the job printed nothing to stdout or stderr." in silent["text"]
    assert "Output" not in running["text"]


def test_a_jobs_record_links_its_directories() -> None:
    """The directories a job was given and csub's own of the job are a card. One under a root that `/meta` gives a
    place and a URL for is a link into the file browser (the deepest such root, each segment encoded); any other is
    its path as text, and the Cluster card does not repeat them."""
    meta = {
        "roots": {"work_root": "https://fg/work/", "raw_root": "https://fg/cache", "staged_root": None},
        "root_paths": {"work_root": "/shared/work", "raw_root": "/shared/work/_cache", "staged_root": "/shared/staged"},
    }
    mounts = [
        {"path": "/shared/work/issue-12/i12-e345/stage-x", "mode": "rw"},
        {"path": "/shared/work/_cache/ds a", "mode": "rw"},
        {"path": "/shared/work", "mode": "ro"},
        {"path": "/shared/staged/p256/ds-a", "mode": "rw"},  # a root with a place and no URL
        {"path": "/shared/workshop", "mode": "ro"},  # beside a root, not under it
        {"path": PLANTED, "mode": "ro"},
    ]
    logs_dir = "/shared/work/issue-12/i12-e345/stage-x/.csub/jobs/777"
    silent = {
        "request": {"cpus": 1, "mounts": mounts[:1]},
        "submit": {"queue": "local", "mounts": mounts, "job_dir": logs_dir},
    }
    shown = (
        "print(input.records.map(record => { const root = el('div', {}, ...jobView(record, 'a/b', null, input.meta));"
        " return { ...shownOf(root), links: walk(root).filter(node => node.tag === 'a')"
        ".map(a => [a.attrs.href, textOf(a)]) }; }));"
    )
    full, asked, running = run_js(
        JOB_SHOWN + shown,
        {"dom.js": "el", "job.js": "jobView"},
        {"meta": meta, "records": [silent, {"request": {"mounts": mounts[:1]}}, {"submit": {"queue": "local"}}]},
    )
    assert full["links"] == [
        ["https://fg/work/issue-12/i12-e345/stage-x", mounts[0]["path"]],
        ["https://fg/cache/ds%20a", "/shared/work/_cache/ds a"],
        ["https://fg/work", "/shared/work"],
        ["https://fg/work/issue-12/i12-e345/stage-x/.csub/jobs/777", logs_dir],
    ]
    assert "<h2>Directories</h2>" in full["html"] and "script" not in full["tags"]
    for path in ("/shared/staged/p256/ds-a", "/shared/workshop", PLANTED.replace("<", "&lt;")):
        assert f"<dt>r{'w' if 'staged' in path else 'o'}</dt><dd>{path}</dd>" in full["html"], path
    assert "<dt>csub</dt><dd><a " in full["html"]
    assert "<dt>mounts</dt>" not in full["html"] and "<dt>job_dir</dt>" not in full["html"]  # said once
    assert "<dt>cpus</dt><dd>1</dd>" in full["html"] and "<dt>queue</dt><dd>local</dd>" in full["html"]
    # with no answer from csub the card holds what was asked for; a record that names no directory has no card
    assert asked["links"] == [["https://fg/work/issue-12/i12-e345/stage-x", mounts[0]["path"]]]
    assert "Directories" not in running["text"]


def test_a_jobs_record_is_read_from_its_address_and_a_job_without_one_says_so() -> None:
    """`#job/<address>` is the whole remainder after `#job/`, slashes and all, and the page reads `/jobs/<address>`
    (a read route); a 404 is a job that left no record. A round's job links the subject its round is of: the
    number in its address, looked up, in the kind its service and round say."""
    assert (
        has("job: viewJob")
        and has('const arg = decoded(rest.join("/"))')
        and has('data-view="job"')
        and has('id="jobBody"')
    )
    assert ("GET", "/jobs/x") in requested_paths() and resolve("GET", f"/jobs/{JOB_ADDRESS}") == "read"
    found = run_js(
        "globalThis.location = { hash: '#job/issue-12/i12-e345/match-1' };\n"
        "const asked = [], out = [], body = $('jobBody');\n"
        "for (const answer of input.answers) {\n"
        "  const lookup = { ok: true, status: 200, body: JSON.stringify(input.lookup) };\n"
        "  globalThis.fetch = async path => { asked.push(path);\n"
        "    const sent = path.startsWith('/lookup') ? lookup : answer; return { ...sent, text: async () => sent.body }; };\n"
        "  await viewJob('issue-12/i12-e345/match-1');\n"
        "  out.push({ asked: asked.splice(0), text: textOf(body), html: html(body) });\n"
        "}\n"
        "print([...out, subjectOf({}, 'issue-12/p12-e3/plan-1'), subjectOf({}, 'repair/case-1/diagnose-0')]);",
        {"job.js": "viewJob, subjectOf", "dom.js": "$"},
        {
            "answers": [
                {"ok": True, "status": 200, "body": json.dumps({"service": "mia-data", "request": {"name": "match"}})},
                {"ok": False, "status": 404, "statusText": "Not Found", "body": '{"error": "no record for this job"}'},
            ],
            # issue numbers repeat across the kinds: the job's own kind is the one linked
            "lookup": {
                "subjects": [
                    {"kind": "buffer", "number": 12, "key": "spec-a"},
                    {"kind": "dataset", "number": 12, "key": "ds a"},
                ]
            },
        },
    )
    found, missing, request, repair = found
    assert found["asked"] == [f"/jobs/{JOB_ADDRESS}", "/lookup?q=12"] and missing["asked"] == [f"/jobs/{JOB_ADDRESS}"]
    assert found["text"].startswith("match" + JOB_ADDRESS + "dataset ds aThis job is still running")
    assert '<a href="#datasets/ds%20a">ds a</a>' in found["html"] and "spec-a" not in found["text"]
    assert missing["text"] == "match-1No record for this job."
    assert (request, repair) == ({"kind": "prep", "number": 12}, None)


def test_the_filters_are_written_only_when_set() -> None:
    """A definition's `sampling.filters` from the two checkboxes: no line when neither is set, each alone, both."""
    from mia_buffers.spec import load_spec_text

    def parsed(text: str) -> dict:
        return load_spec_text(text).model_dump(mode="json", by_alias=True, exclude={"warnings"})

    by_hand = (Path(__file__).parent / "fixtures" / "buffers" / "spec.yaml").read_text()
    write = (
        "const base = fromSpec(input.hand);\n"
        "print(input.cases.map(c => toSpecYaml({ ...base, ...c }, 'a'.repeat(40), 'o/catalog')));"
    )
    cases = [{}, {"filterContent": True}, {"filterLabelled": True}, {"filterContent": True, "filterLabelled": True}]
    none, content, labelled, both = run_js(
        write, {"spec.js": "toSpecYaml, fromSpec"}, {"hand": parsed(by_hand), "cases": cases}
    )
    assert "filters" not in none and load_spec_text(none).sampling.filters == []
    assert "  filters: [{name: content}]\n" in content
    assert "  filters: [{name: labelled}]\n" in labelled
    assert "  filters: [{name: content}, {name: labelled}]\n" in both
    # a definition that names a share of annotated pixels is read as the filter the controls write: nothing is lost
    older = yaml.safe_load(by_hand)
    older["sampling"]["filters"] = [{"name": "labelled", "min_fraction": 0.123456}]
    older = parsed(yaml.safe_dump(older))
    checked, rewritten = run_js(
        "const c = fromSpec(input.older);\n"
        "print([c.filterLabelled, toSpecYaml(c, input.older.catalog.ref, input.older.catalog.repo)]);",
        {"spec.js": "toSpecYaml, fromSpec"},
        {"older": older},
    )
    assert checked is True and "  filters: [{name: labelled}]\n" in rewritten
    differs = run_js(
        "print(specDiff(input.older, input.rewritten));",
        {"spec.js": "specDiff"},
        {"older": older, "rewritten": parsed(rewritten)},
    )
    assert "sampling.filters" not in differs


def test_a_new_buffer_skips_blank_crops_and_the_controls_carry_what_only_the_yaml_holds() -> None:
    """A new definition has the content filter on. The paths and the datasets held out for test have no control:
    they are written on the YAML tab, and a control that is changed afterwards keeps them."""
    typed = yaml.safe_load((Path(__file__).parent / "fixtures" / "buffers" / "spec.yaml").read_text())
    typed["select"]["paths"] = ["datasets/3D/**"]
    typed["splits"]["holdout_ids"] = ["u937", "bcss"]
    fresh, kept = designer(
        "const fresh = definition();\n"
        "await ensureDefinition({ key: 'a', revision: 1, actions: ['edit'], data: { spec: input.texts.typed } });\n"
        "const name = document.getElementById('specName');\n"
        "name.value = 'renamed'; name.fire('change');\n"
        "print([fresh, definition()]);",
        {"typed": yaml.safe_dump(typed)},
    )
    assert "  filters: [{name: content}]\n" in fresh
    assert "name: renamed\n" in kept and "  paths: [datasets/3D/**]\n" in kept
    assert "  holdout_ids: [u937, bcss]\n" in kept
    index = FILES["index.html"]
    assert 'id="paths"' not in index and 'id="holdout"' not in index


def test_the_designer_has_the_filter_controls() -> None:
    ui = Path(__file__).parent.parent / "mia_buffers" / "ui"
    index, designer = (ui / "index.html").read_text(), (ui / "designer.js").read_text()
    for name in ("filterContent", "filterLabelled", "useSourceMultiscales"):
        assert f'id="{name}"' in index and f'bind("{name}", "{name}"' in designer
    assert "labelledPercent" not in index + designer  # the annotation filter is a checkbox: it takes no number


PEEK = {
    "split": "train",
    "descriptor": {
        "volume": "rec/v0.zarr",
        "patch": 256,
        "plane": {"z": 4},
        "centre_nm": [6148000.0, 8402000.0],
        "candidate": 2,
    },
    "dataset": {
        "id": "rec",
        "title": "A dataset",
        "modality": "brightfield",
        "dims": "2D",
        "organisms": ["human"],
        "annotation_types": ["semantic"],
    },
    "samples": 128,
    "levels": [{"factor": f, "pixel_nm": 250.0 * f, "img": f"aW1n{f}"} for f in (1, 2, 4, 8)],
    "labels": [{"key": "gt-semantic", "levels": [f"bGFi{f}" for f in (1, 2, 4, 8)]}],
}


def test_a_peek_shows_every_level_side_by_side_with_its_size() -> None:
    """The serve step's peek: the image's levels in one row, each named by its factor, pixel size and width, a row
    per label layer under its name, then the dataset's facts and where the crop is. What the service sent is an
    image's data or text, never markup."""
    out = run_js(
        "const view = peekView(input); const rows = walk(view).filter(n => n.attrs.class === 'levels');"
        "print({ rows: rows.map(row => walk(row).filter(n => n.tag === 'img').map(n => n.attrs.src)),"
        " captions: walk(rows[0]).filter(n => n.tag === 'figcaption').map(textOf),"
        " layer: textOf(walk(view).find(n => n.attrs.class === 'layer')),"
        " facts: walk(view).filter(n => n.attrs.class === 'facts').map(textOf),"
        " links: walk(view).filter(n => n.tag === 'a').map(n => n.attrs.href) });",
        {"peek.js": "peekView"},
        PEEK,
    )
    assert out["rows"] == [
        [f"data:image/png;base64,aW1n{f}" for f in (1, 2, 4, 8)],
        [f"data:image/png;base64,bGFi{f}" for f in (1, 2, 4, 8)],
    ]
    assert out["captions"] == [
        "×1",
        "250 nm/px · 64 µm across",
        "×2",
        "500 nm/px · 128 µm across",
        "×4",
        "1 µm/px · 256 µm across",
        "×8",
        "2 µm/px · 512 µm across",
    ]
    assert out["layer"] == "labels gt-semantic" and out["links"] == ["#datasets/rec"]
    assert out["facts"] == [
        "dataset rec · A dataset · brightfield · 2D · human · semantic",
        "volume v0.zarr · sample 3 of 128 · plane z 4 · centre 6.15 mm, 8.4 mm (y, x) · train split",
    ]
    bare = {**PEEK, "labels": [], "samples": None, "dataset": {"id": "rec"}}
    bare["descriptor"] = {"volume": "rec/v0.zarr", "patch": 256, "plane": {}, "centre_nm": [10.0, 20.0]}
    bare["levels"] = [{"factor": 1, "pixel_nm": None, "img": "aW1n"}]
    out = run_js(
        "const view = peekView(input); print([textOf(view), walk(view).filter(n => n.tag === 'img').length]);",
        {"peek.js": "peekView"},
        bare,
    )
    assert out == ["×1256 px acrossdataset recvolume v0.zarr · centre 10 nm, 20 nm (y, x) · train split", 1]
    bare["descriptor"]["plane"] = {"t": 17, "z": 4}  # a crop of one frame of a time series
    said = run_js("print(textOf(peekView(input)));", {"peek.js": "peekView"}, bare)
    assert "volume v0.zarr · frame 17 · plane z 4 · centre" in said


def test_lengths_read_in_the_unit_that_fits() -> None:
    out = run_js("print(input.map(length))", {"peek.js": "length"}, [250, 1000, 64000, 512000, 1250000, 0.5, -5e6])
    assert out == ["250 nm", "1 µm", "64 µm", "512 µm", "1.25 mm", "0.5 nm", "-5 mm"]


def test_next_crop_asks_for_a_peek_of_the_chosen_split_and_draws_it() -> None:
    """Nothing is asked until Next crop is pressed (a peek costs the service a process); a crop that is drawn
    brings the one after it, of the same split, which the next press shows without waiting; the panel of a buffer
    is one node, so the crop stays while the page redraws the step; a failure is said in the panel."""
    out = run_js(
        "const asked = []; let status = 200;"
        "globalThis.fetch = async path => { asked.push(path); return { ok: status < 400, status, statusText: '',"
        " text: async () => status === 204 ? '' : JSON.stringify(status < 400 ? input : { error: 'harness tensorize exited 2' }) }; };"
        "const settle = () => new Promise(done => setTimeout(done, 5));"
        "const panel = peekPanel('b/1'), before = asked.length, texts = [];"
        "const press = async () => { byText(panel, 'Next crop').fire('click'); const during = textOf(walk(panel).filter(n => n.tag === 'button').at(-1));"
        " await settle(); texts.push(textOf(panel)); return during; };"
        "const during = await press(); const pictures = walk(panel).filter(n => n.tag === 'img').length;"
        "walk(panel).find(n => n.tag === 'select').value = 'val'; await press();"
        "status = 502; await press(); await press(); status = 204; await press();"
        "print({ before, asked, during, pictures, texts, same: peekPanel('b/1') === panel, other: peekPanel('c') !== panel,"
        " enabled: !byText(panel, 'Next crop').disabled });",
        {"peek.js": "peekPanel"},
        PEEK,
    )
    assert out["before"] == 0 and out["during"] == "Reading…" and out["pictures"] == 8 and out["enabled"]
    # train and the one after it; val, the one after it (shown by the third press, whose own next one fails), the
    # press that asks again and fails, and the one that finds nothing
    assert out["asked"] == ["/buffers/b%2F1/peek?split=train"] * 2 + ["/buffers/b%2F1/peek?split=val"] * 5
    assert all(text.startswith("Simulated buffer drawing:") for text in out["texts"])
    assert "No crop" not in out["texts"][2]
    assert "No crop: harness tensorize exited 2" in out["texts"][3]
    assert "Nothing is servable in val yet." in out["texts"][4]
    assert out["same"] and out["other"]
    serve = squeezed(FILES["flow.js"])
    assert has("peekPanel(version.id)", serve) and resolve("GET", "/buffers/x/peek") == "read"


def test_previous_crop_steps_back_through_the_crops_the_panel_showed() -> None:
    """The page keeps the crops it showed: Previous crop steps back through them and Next crop forward again,
    neither asking the service, until Next crop is past the last one. After a failure Previous crop shows the last
    crop there was; with another split chosen, Next crop draws a new one, which comes after all that were shown."""
    out = run_js(
        r"""
        const asked = []; let status = 200, count = 0;
        globalThis.fetch = async path => {
          asked.push(path);
          const ok = status < 400, candidate = ok ? count++ : null;
          const answer = ok
            ? { ...input, split: path.split("=").pop(), descriptor: { ...input.descriptor, candidate } }
            : { error: "harness tensorize exited 2" };
          return { ok, status, statusText: "", text: async () => JSON.stringify(answer) };
        };
        const settle = () => new Promise(done => setTimeout(done, 5));
        const panel = peekPanel("b"), back = () => byText(panel, "Previous crop"), seen = [];
        const press = async name => {
          byText(panel, name).fire("click");
          await settle();
          seen.push([Number(/sample (\d+) of/.exec(textOf(panel))?.[1]) || null, asked.length, back().disabled]);
        };
        const first = back().disabled;
        for (const name of ["Next crop", "Next crop", "Next crop", "Previous crop", "Previous crop"]) await press(name);
        for (const name of ["Next crop", "Next crop", "Next crop"]) await press(name);
        status = 502;
        for (const name of ["Next crop", "Next crop", "Previous crop", "Previous crop"]) await press(name);
        status = 200;
        walk(panel).find(n => n.tag === "select").value = "val";
        await press("Next crop");
        const split = /(\w+) split/.exec(textOf(panel))[1];
        await press("Previous crop");
        print({ first, seen, split, last: asked.at(-1) });
        """,
        {"peek.js": "peekPanel"},
        PEEK,
    )
    assert out["first"]  # nothing shown yet: nothing to go back to
    assert out["seen"] == [  # the sample on screen, the requests so far, whether Previous crop is disabled
        [1, 2, True],  # the first crop, and the one after it asked for
        [2, 3, False],
        [3, 4, False],
        [2, 4, False],  # back twice: nothing asked
        [1, 4, True],
        [2, 4, False],  # forward through what was shown: nothing asked
        [3, 4, False],
        [4, 5, False],  # past the last one: the crop that was asked for ahead
        [5, 6, False],  # the service starts failing: the one already answered, and the one after it fails
        [None, 7, False],  # a failure is said, and is not a crop to come back to
        [5, 7, False],
        [4, 7, False],
        [6, 9, False],  # another split: a new crop, though one that was shown comes after this one
        [5, 9, False],  # it is the newest: the one before it is the last that was shown
    ]
    assert out["split"] == "val" and out["last"] == "/buffers/b/peek?split=val"


def test_the_lists_of_a_buffers_datasets_are_narrowed_by_their_preparation() -> None:
    """The Prepare step lists all the datasets that fit, or the unprepared, those being prepared or the prepared: toggle
    buttons, and the server narrows."""
    flow = squeezed(FILES["flow.js"])
    assert has("...(preparation ? { preparation } : {})", flow) and not has('"select"', flow)
    for value in ("unprepared", "in-progress", "prepared"):  # the values the service takes (PlanPage)
        assert has(f'["{value}", "', flow), value
    assert has('"aria-pressed": String(value === preparation)', flow) and has("table.reload(true)", flow)


def test_the_bar_at_the_windows_lower_edge_brings_up_no_tooltip() -> None:
    """A tooltip over the sticky bar of a step's buttons would cover them: there a button's help is its
    description, which a screen reader still reads. The bar a step shows above its tables keeps its tooltips."""
    assert has(
        """if (bar.classList.contains("above")) return;
        for (const node of bar.querySelectorAll("[title]")) {
          node.setAttribute("aria-description", node.title);
          node.removeAttribute("title");
        }""",
        squeezed(re.sub(r"//[^\n]*", "", FILES["flow.js"])),  # the code without its comments
    )


# The five hosts of the Hosts card's example (spec host-ledger §6.5), and two more ways a host can stand.
CARD_ENTRIES = [
    {
        "host": "borealisdata.example",
        "why": ["record"],
        "state": "system",
        "approval": {
            "host": "borealisdata.example",
            "record": "",
            "state": "approved",
            "at": "2026-12-07T10:00:00+00:00",
            "by": "page",
            "kind": "prep",
            "number": 29457523,
            "round": "",
        },
    },
    {"host": "pkg.example.org", "why": ["record"], "state": "base", "approval": None},
    {
        "host": "olrc2.storage.example",
        "why": ["refused"],
        "state": "dataset",
        "approval": {
            "host": "olrc2.storage.example",
            "record": "rec-a",
            "state": "approved",
            "at": "2026-12-11T08:00:00+00:00",
            "by": "auto",
            "kind": "dataset",
            "number": 41,
            "round": "r1",
        },
    },
    {"host": "*.dl.files.example", "why": ["refused"], "state": "waiting", "approval": None},
    {"host": "github.com", "why": ["record"], "state": "waiting", "approval": None},
    {
        "host": "gone.example.org",
        "why": ["record", "refused"],
        "state": "waiting",
        "approval": {
            "host": "gone.example.org",
            "record": "rec-a",
            "state": "withdrawn",
            "at": "2026-12-10T08:00:00+00:00",
            "by": "page",
            "kind": "dataset",
            "number": 41,
            "round": "",
        },
    },
    {
        "host": "raw.githubusercontent.com",
        "why": ["record"],
        "state": "dataset",
        "approval": {
            "host": "raw.githubusercontent.com",
            "record": "rec-a",
            "state": "approved",
            "at": "2026-12-09T08:00:00+00:00",
            "by": "page",
            "kind": "dataset",
            "number": 41,
            "round": "",
        },
    },
]


def test_the_hosts_card_says_how_each_host_stands_and_offers_what_fits() -> None:
    """Each host a dataset needs says how it stands, and offers the buttons that change that: a host waiting for
    approval for this dataset or for all, one approved for this dataset for all or to withdraw; a system approval
    is withdrawn on the Hosts page."""
    out = run_js(
        "print(input.map(entry => [standingWords(entry), cardButtons(entry)]));",
        {"hosts.js": "standingWords, cardButtons"},
        CARD_ENTRIES,
    )
    assert out == [
        ["approved for all datasets 2026-12-07 by page", []],
        ["allowed by the base policy", []],
        ["approved for this dataset 2026-12-11 automatically", ["For all datasets", "Withdraw"]],
        ["not approved", ["For this dataset", "For all datasets"]],
        ["not approved", ["For this dataset", "For all datasets"]],
        ["withdrawn 2026-12-10 by page", ["For this dataset", "For all datasets"]],
        ["approved for this dataset 2026-12-09 by page", ["For all datasets", "Withdraw"]],
    ]


def test_a_row_with_no_date_reads_without_one() -> None:
    """A row the upgrade took from an approvals line that had no date carries an empty one."""
    approval = CARD_ENTRIES[-1]["approval"]
    entries = [{**CARD_ENTRIES[-1], "approval": {**approval, "at": at}} for at in ("", None)]
    out = run_js("print(input.map(standingWords));", {"hosts.js": "standingWords"}, entries)
    assert out == ["approved for this dataset by page"] * 2


def test_the_start_dialog_says_what_approving_does() -> None:
    """The default approves a host for the datasets that need it, not for every job of the deployment."""
    assert not has("Jobs of this deployment may download from an approved host from then on.")
    assert has("Each host is approved for the datasets of this run that need it")


def test_the_card_and_the_dialog_call_the_hosts_action_route() -> None:
    """A button of the card posts its host to `/hosts/actions` for this dataset or for all, and the card is reloaded
    when it is done; a refusal goes to the banner. With no base policy the card says so; with no host, there is none."""
    assert ("POST", "/hosts/actions") in requested_paths() and resolve("POST", "/hosts/actions") == "action"
    assert has("approve_for") and has("the datasets that need them")
    out = run_js(
        """
        const posts = [];
        let refuse = false, reloads = 0;
        globalThis.fetch = async (path, options) => {
            posts.push([path, options.headers["Content-Type"], JSON.parse(options.body)]);
            return refuse
                ? { ok: false, status: 422, statusText: "", text: async () => JSON.stringify({ error: "no, not that" }) }
                : { ok: true, status: 200, text: async () => "{}" };
        };
        const card = hostsCard("rec-a", { needs: input }, () => { reloads += 1; });
        const text = textOf(card), links = walk(card).filter(n => n.tag === "a").map(a => [a.attrs.href, textOf(a)]);
        const press = async (host, word) => {
            const row = walk(card).find(n => n.tag === "tr" && textOf(n).startsWith(host));
            byText(row, word).fire("click");
            await new Promise(done => setTimeout(done, 10));
        };
        await press("*.dl.files.example", "For this dataset");
        await press("*.dl.files.example", "For all datasets");
        await press("olrc2.storage.example", "Withdraw");
        refuse = true;
        await press("*.dl.files.example", "For all datasets");
        const banner = document.getElementById("banner").kids.map(line => textOf(line.kids[0]));
        const unread = hostsCard("rec-a", { needs: null }, () => {});
        print({ text, links, posts, reloads, banner, unread: textOf(unread), none: hostsCard("rec-a", { needs: [] }, () => {}),
                failed: hostsCard("rec-a", undefined, () => {}) ?? null });
        """,
        {"hosts.js": "hostsCard"},
        CARD_ENTRIES[:5],
    )
    assert "needed because" in out["text"] and "refused by job" in out["text"] and "record URL" in out["text"]
    assert ["#find/29457523", "request 29457523"] in out["links"]
    # a host's name links to the host's page
    assert ["#hosts/*.dl.files.example", "*.dl.files.example"] in out["links"]
    assert ["#hosts/olrc2.storage.example", "olrc2.storage.example"] in out["links"]
    assert out["posts"] == [
        [
            "/hosts/actions",
            "application/json",
            {"action": "approve", "hosts": ["*.dl.files.example"], "records": ["rec-a"]},
        ],
        ["/hosts/actions", "application/json", {"action": "approve", "hosts": ["*.dl.files.example"], "all": True}],
        [
            "/hosts/actions",
            "application/json",
            {"action": "withdraw", "hosts": ["olrc2.storage.example"], "records": ["rec-a"]},
        ],
        ["/hosts/actions", "application/json", {"action": "approve", "hosts": ["*.dl.files.example"], "all": True}],
    ]
    assert out["reloads"] == 3 and out["banner"] == ["Hosts not changed (422): no, not that"]
    assert "The csub base policy cannot be read." in out["unread"]
    assert out["none"] is None and out["failed"] is None


def test_no_text_sends_a_person_to_resume_for_a_host() -> None:
    """A host is approved on the dataset's Hosts card or on the Hosts page; no text says to press Resume for it."""
    assert not has("press Resume and check") and not has("Resume on the subject's page, and check them")
    assert has("A host is not approved. ") and has('"Approve it below, "')


def _host_row(host: str, record: str, state: str, by: str = "page") -> dict:
    """An approval row as the ledger holds it."""
    return {"host": host, "record": record, "state": state, "at": "2026-12-07T10:00:00+00:00", "by": by,
            "kind": "prep", "number": 29457523, "round": ""}  # fmt: skip


def _host_entry(host: str, scope: str | None, **fields: Any) -> dict:
    """An entry of `GET /hosts`, nothing in it but what `fields` says."""
    empty = {"approval": None, "rows": 0, "by": [], "withdrawn": [], "datasets": 0, "waiting": [], "why": []}
    return {"host": host, "scope": scope, **empty, "summary": None, **fields}


RAW_GITHUB = "raw.githubusercontent.com"
# The hosts of the Hosts page's example (spec host-ledger §6.6), a host that only carried, raw GitHub waiting, and a
# host approved for one dataset that two more wait for.
HOSTS_ANSWER = {
    "days": 7.0,
    "base_read": True,
    "hosts": [
        _host_entry(
            "zenodo.org",
            "base",
            datasets=212,
            summary={
                "minutes": 10,
                "bytes": 6e9,
                "answers": {"200": 999, "503": 1},
                "reliability": {"attempts": 1000, "unanswered": 1, "percent": 99},
                "final": {},
                "last_minute": 29000000,
            },
        ),  # fmt: skip
        _host_entry(
            "borealisdata.example", "system", datasets=3, approval=_host_row("borealisdata.example", "", "approved")
        ),  # fmt: skip
        _host_entry("olrc2.storage.example", "datasets", datasets=1, rows=1, by=["auto"]),
        _host_entry("objectstore.example.nl", "waiting", datasets=2, waiting=["rec-a", "rec-b"], why=["refused"]),
        _host_entry(RAW_GITHUB, "waiting", datasets=1, waiting=["rec-g"], why=["record"]),
        _host_entry(
            "files.example.net",
            None,
            withdrawn=[
                _host_row("files.example.net", "", "withdrawn"),
                _host_row("files.example.net", "rec-c", "withdrawn"),
            ],
        ),  # fmt: skip
        _host_entry("carried.example.org", None, summary={"minutes": 1, "bytes": 60, "answers": {}, "final": {}}),
        _host_entry(
            "mixed.example.org", "datasets", datasets=3, rows=1, by=["page"], waiting=["rec-d", "rec-e"], why=["record"]
        ),  # fmt: skip
    ],
}


def test_the_hosts_page_sorts_hosts_into_four_tables() -> None:
    """Waiting (every host that datasets which were run wait for, whatever else it is approved for), approved for all
    (the base policy's and the system's), approved for single datasets, and one line per withdrawn row; a host that
    only carried is in none."""
    out = run_js(
        "const tables = hostTables(input);"
        "print(Object.fromEntries(Object.entries(tables).map(([name, rows]) =>"
        " [name, rows.map(row => [row.host, row.record ?? null])])));",
        {"hosts.js": "hostTables"},
        HOSTS_ANSWER,
    )
    assert out == {
        "waiting": [["objectstore.example.nl", None], [RAW_GITHUB, None], ["mixed.example.org", None]],
        "system": [["zenodo.org", None], ["borealisdata.example", None]],
        "single": [["olrc2.storage.example", None], ["mixed.example.org", None]],
        "withdrawn": [["files.example.net", ""], ["files.example.net", "rec-c"]],
    }


def test_speed_is_computed_from_the_counts_and_a_figure_is_worded_in_one_place() -> None:
    """Spec stage-retries §5.6: the page formats the service's reliability figure in one place; under 20
    attempts there is no figure, and the page says how many there were."""
    figures = [
        {"attempts": 922000, "unanswered": 63800, "percent": 93},
        {"attempts": 19, "unanswered": 0, "percent": None},
    ]
    out = run_js(
        "print([speed({ bytes: 6e9, minutes: 10 }), speed(null), ...input.map(reliableWords),"
        " ...input.map(reliableHelp), reliableWords(undefined), reliableHelp(undefined)]);",
        {"hosts.js": "speed", "dom.js": "reliableWords, reliableHelp"},
        figures,
    )
    assert out == [
        1e7,
        None,
        "93%",
        "—",
        "63,800 of 922,000 attempts in seven days got no answer",
        "19 attempts in seven days: too few for a figure",
        "—",
        "",
    ]


def test_the_hosts_of_a_pool_are_a_table_with_each_hosts_figure() -> None:
    """Spec stage-retries §5.7: where a buffer is defined and where its plan waits, the pool's hosts with their
    datasets, weight share and reliability; a pool that names no host says so."""
    hosts = [
        {"host": "ftp.example.org", "datasets": 20, "share": 0.25, "reliability": {"attempts": 100, "unanswered": 7, "percent": 93},
         "rest": {"since": 1000, "until": 2000, "jobs": 3}},
        {"host": "zenodo.org", "datasets": 3, "share": 0.75, "reliability": {"attempts": 0, "unanswered": 0, "percent": None}},
    ]  # fmt: skip
    out = run_js(
        """
        const made = poolHosts({ hosts: input });
        print({ rows: walk(made).filter(n => n.tag === "tr").map(textOf), none: textOf(poolHosts(null)),
                links: walk(made).filter(n => n.tag === "a").map(a => a.attrs.href) });
        """,
        {"hosts.js": "poolHosts"},
        hosts,
    )
    assert out["rows"][1:] == ["ftp.example.org · rests, one job at a time2025.0%93%", "zenodo.org375.0%—"]
    assert out["links"] == ["#hosts/ftp.example.org", "#hosts/zenodo.org"] and out["none"] == "No host to list."


def test_the_page_has_a_hosts_tab() -> None:
    assert 'data-tab="hosts"' in FILES["index.html"] and 'data-view="hosts"' in FILES["index.html"]
    index = FILES["index.html"]
    assert index.index('data-tab="cache"') < index.index('data-tab="hosts"') < index.index('data-tab="decisions"')
    assert has("hosts: viewHosts")
    requested = requested_paths()
    for path in ("/hosts", "/hosts/x"):
        assert ("GET", path) in requested and resolve("GET", path) == "read", path


def hosts_page(arg: str, answer: dict, auto: bool, presses: list[list[str]], typed: str = "") -> dict:
    """Show the Hosts page (`arg` empty) or a host's page over a fake service answering `answer`, then press each
    [row's first text, button word] (a row of None: the button anywhere on the page, the field filled with `typed`
    first when there is one)."""
    return run_js(
        """
        S.meta = { auto_approve: input.auto };
        const posts = [], gets = [];
        globalThis.fetch = async (path, options) => {
            if (options?.method === "POST") posts.push(JSON.parse(options.body));
            else gets.push(path);
            return { ok: true, status: 200, text: async () => JSON.stringify(options?.method ? {} : input.answer) };
        };
        await viewHosts(input.arg);
        const root = document.getElementById("hostsBody");
        const text = textOf(root), links = walk(root).filter(n => n.tag === "a").map(a => a.attrs.href);
        for (const [first, word] of input.presses) {
            const at = first === null ? root : walk(root).find(n => n.tag === "tr" && textOf(n.kids[0]) === first);
            if (first === null && input.typed) walk(root).find(n => n.tag === "input").value = input.typed;
            byText(at, word).fire("click");
            await new Promise(done => setTimeout(done, 10));
        }
        print({ text, links, posts, gets, rows: walk(root).filter(n => n.tag === "tr").map(textOf) });
        """,
        {"api.js": "S", "hosts.js": "viewHosts"},
        {"arg": arg, "answer": answer, "auto": auto, "presses": presses, "typed": typed},
    )


def test_the_hosts_pages_buttons_post_what_each_row_is_for() -> None:
    """Each button of the Hosts page posts the host for the datasets that wait for it, for all datasets, takes a
    system approval back, or approves a withdrawn row again for what it was for; the field approves for all. The
    base policy's hosts cannot be withdrawn."""
    out = hosts_page(
        "",
        HOSTS_ANSWER,
        True,
        [
            ["objectstore.example.nl", "For its datasets"],
            ["objectstore.example.nl", "For all datasets"],
            ["borealisdata.example", "Withdraw"],
            ["olrc2.storage.example", "For all datasets"],
            ["mixed.example.org", "For its datasets"],
            [None, "Approve"],
        ],
        typed=" new.example.org ",
    )
    assert "Hosts a dataset needs are approved automatically for that dataset." in out["text"]
    for words in ("Waiting for approval", "Approved for all datasets", "Approved for single datasets", "Withdrawn",
                  "Approve a host for all datasets", "base policy", "6.0 GB", "10.0 MB/s", "99%", "reliable"):  # fmt: skip
        assert words in out["text"], words
    assert "#hosts/objectstore.example.nl" in out["links"] and "#datasets/rec-c" in out["links"]
    assert out["posts"] == [
        {"action": "approve", "hosts": ["objectstore.example.nl"], "records": ["rec-a", "rec-b"]},
        {"action": "approve", "hosts": ["objectstore.example.nl"], "all": True},
        {"action": "withdraw", "hosts": ["borealisdata.example"], "all": True},
        {"action": "approve", "hosts": ["olrc2.storage.example"], "all": True},
        {"action": "approve", "hosts": ["mixed.example.org"], "records": ["rec-d", "rec-e"]},
        {"action": "approve", "hosts": ["new.example.org"], "all": True},
    ]
    assert out["gets"] == ["/hosts"] * 7  # shown, and shown again after each post
    # a host approved for one dataset that two more wait for: in Waiting with the two, and in single datasets
    mixed = [row for row in out["rows"] if row.startswith("mixed.example.org")]
    assert mixed[0] == "mixed.example.org2record URLFor its datasetsFor all datasets"
    assert mixed[1].startswith("mixed.example.org3for 1 dataset by page") and mixed[1].endswith("For all datasets")
    again = hosts_page("", HOSTS_ANSWER, False, [["files.example.net", "Approve again"]])
    assert again["posts"] == [{"action": "approve", "hosts": ["files.example.net"], "all": True}]
    assert "approved automatically" not in again["text"].replace("not approved automatically", "")
    offered = run_js(
        "print(input.map(entry => hostButtons(entry)));",
        {"hosts.js": "hostButtons"},
        [*HOSTS_ANSWER["hosts"][:5], HOSTS_ANSWER["hosts"][-1]],
    )
    assert offered == [[], ["Withdraw"], ["For all datasets"], ["For its datasets", "For all datasets"],
                       ["For its datasets", "For all datasets"], ["For its datasets", "For all datasets"]]  # fmt: skip


def test_a_hosts_table_is_sorted_by_a_click_on_a_header_and_hosts_in_domain_order() -> None:
    """A click on a header of a table of the Hosts page sorts its rows, a second one the other way; hosts are in
    domain order (a top-level domain's names together, a domain before the names under it) and a number's largest
    comes first, a row without one last either way. The other tables stay as they were."""
    names = ["b.zenodo.org", "figshare.com", "Zenodo.org", "ebi.ac.uk", "a-b.org", "*.zenodo.org", "dl.figshare.com"]
    ordered = run_js("print([...input].sort(byDomain));", {"hosts.js": "byDomain"}, names)
    assert ordered == [
        "figshare.com", "dl.figshare.com", "a-b.org", "Zenodo.org", "*.zenodo.org", "b.zenodo.org", "ebi.ac.uk",
    ]  # fmt: skip
    carried = {"minutes": 1, "answers": {"200": 1}, "final": {}, "last_minute": 29000000}
    hosts = [
        _host_entry("zenodo.org", "datasets", rows=1, by=["page"], summary={**carried, "bytes": 5}),
        _host_entry("dl.figshare.com", "datasets", rows=1, by=["page"]),
        _host_entry("b.zenodo.org", "datasets", rows=1, by=["page"], summary={**carried, "bytes": 9}),
        _host_entry("figshare.com", "base"),
        _host_entry("ebi.ac.uk", "base"),
    ]
    out = run_js(
        """
        S.meta = { auto_approve: false };
        globalThis.fetch = async () => ({ ok: true, status: 200, text: async () => JSON.stringify(input) });
        await viewHosts("");
        const root = document.getElementById("hostsBody");
        const card = title => walk(root).find(n => n.attrs.class === "card" && textOf(n.kids[0]) === title);
        const hostsOf = title => walk(card(title)).filter(n => n.tag === "td" && n.kids[0]?.tag === "a").map(textOf);
        const press = word => walk(card("Approved for single datasets"))
            .find(n => n.tag === "th" && textOf(n).startsWith(word)).fire("click");
        const seen = [hostsOf("Approved for single datasets")];
        for (const word of ["host", "host", "fetched", "fetched"]) {
            press(word);
            seen.push(hostsOf("Approved for single datasets"));
        }
        const heads = walk(card("Approved for single datasets")).filter(n => n.tag === "th").map(textOf);
        print({ seen, heads, other: hostsOf("Approved for all datasets") });
        """,
        {"api.js": "S", "hosts.js": "viewHosts"},
        {"days": 7.0, "base_read": True, "hosts": hosts},
    )
    assert out["seen"] == [
        ["zenodo.org", "dl.figshare.com", "b.zenodo.org"],  # as the server gave them
        ["dl.figshare.com", "zenodo.org", "b.zenodo.org"],
        ["b.zenodo.org", "zenodo.org", "dl.figshare.com"],
        ["b.zenodo.org", "zenodo.org", "dl.figshare.com"],  # the most fetched first, the host that carried nothing last
        ["zenodo.org", "b.zenodo.org", "dl.figshare.com"],
    ]
    assert "fetched ▲" in out["heads"] and "host" in out["heads"]
    assert out["other"] == ["figshare.com", "ebi.ac.uk"]


def test_a_hosts_page_shows_its_approval_its_window_and_its_datasets() -> None:
    answer = {
        "host": "objectstore.example.nl",
        "days": 7.0,
        "base_read": False,
        "levels": [
            {
                "level": 1,
                "minutes": 2,
                "bytes": 1200,
                "bytes_per_second": 10.0,
                "answers": {"200": 3, "503": 1},
                "final": {"503": 1},
                "jobs_per_minute": 1.0,
                "failed_share": 0.25,
                "reliability": {"attempts": 4, "unanswered": 1, "percent": None},
            },  # fmt: skip
        ],
        "reliability": {"attempts": 40, "unanswered": 10, "percent": 75},
        "daily": [{"day": 28800, "attempts": 40, "unanswered": 10, "percent": 75}],
        "approval": {k: v for k, v in HOSTS_ANSWER["hosts"][3].items() if k != "summary"},
        "datasets": [
            {"record": "rec-a", "why": ["refused"], "state": "waiting", "status": "needs human"},
            {"record": "rec-z", "why": [], "state": "dataset", "status": None},
        ],
    }
    out = hosts_page("objectstore.example.nl", answer, False, [[None, "For its datasets"]])
    assert out["gets"][0] == "/hosts/objectstore.example.nl"
    assert "The csub base policy cannot be read." in out["text"]
    for words in ("1.2 KB", "1 given up", "refused by job", "needs human", "for this dataset",
                  "75% reliable: 10 of 40 attempts in seven days got no answer.", "By day: 01-21 75%."):  # fmt: skip
        assert words in out["text"], words
    assert "#datasets/rec-a" in out["links"] and "#datasets/rec-z" in out["links"] and "#hosts" in out["links"]
    assert out["posts"] == [{"action": "approve", "hosts": ["objectstore.example.nl"], "records": ["rec-a", "rec-b"]}]
    # a host approved for one dataset offers its waiting datasets the approval on its own page too
    mixed = {k: v for k, v in HOSTS_ANSWER["hosts"][-1].items() if k != "summary"}
    out = hosts_page("mixed.example.org", {**answer, "host": "mixed.example.org", "approval": mixed}, False,
                     [[None, "For its datasets"]])  # fmt: skip
    assert out["posts"] == [{"action": "approve", "hosts": ["mixed.example.org"], "records": ["rec-d", "rec-e"]}]


def test_the_hosts_page_says_jobs_held_and_the_limit() -> None:
    """Spec host-slots §5.8: the Hosts page has a column for each host's slots held now and the limit that holds."""
    hosts = [
        _host_entry("zenodo.org", "base", slots={"held": 2, "limit": 3, "learned": 7}),
        _host_entry("idle.example.org", "datasets", rows=1, by=["page"], slots={"held": 0, "limit": 3, "learned": 3}),
    ]
    out = hosts_page("", {"days": 7.0, "base_read": True, "hosts": hosts}, False, [])
    assert "2 of 3" in next(row for row in out["rows"] if row.startswith("zenodo.org"))
    assert "0 of 3" in next(row for row in out["rows"] if row.startswith("idle.example.org"))
    assert sum(row.startswith("host") and "jobs" in row for row in out["rows"]) == 2  # a header in both tables


def test_a_hosts_page_gives_the_learned_limit_its_reason_and_its_levels() -> None:
    """Spec host-slots §5.8: a host's page gives the slots held, the limit that holds, the limit learned with one
    sentence of why, the levels it was read from, and the jobs that wait, each linked to its dataset or buffer."""
    slots = {
        "held": 3,
        "limit": 3,
        "learned": 7,
        "why": "7: at 8 its jobs waited 44% of their time, over 62 minutes",
        "levels": [
            {"level": 3, "minutes": 240, "wait_share": 0.2, "full": False},
            {"level": 8, "minutes": 62, "wait_share": 0.44, "full": True},
            {"level": 9, "minutes": 12, "wait_share": 0.5, "full": None},
        ],
        "waiting": [
            {"reservation": "mia-41-i41-e2-crop-1", "root": "o/buffers#7", "at": 1_800_000_000.0, "number": 41},
            {"reservation": "o-snippets/issue-5/run-1/agent-0", "root": "o/snippets#5", "at": 1.8e9, "number": None},
        ],
    }
    entry = {k: v for k, v in HOSTS_ANSWER["hosts"][0].items() if k != "summary"}
    answer = {"host": "zenodo.org", "days": 7.0, "base_read": True, "levels": [], "approval": entry, "datasets": []}
    out = hosts_page("zenodo.org", {**answer, "slots": slots}, False, [])
    for words in (
        "3 of 3 jobs hold a slot now.",
        "Learned limit 7: at 8 its jobs waited 44% of their time, over 62 minutes.",
        "The limit that holds is 3: learned limits are shown and not yet applied.",
        "324020.0%clean",
        "86244.0%full",
        "91250.0%too few minutes",
        "mia-41-i41-e2-crop-141",
        "o-snippets/issue-5/run-1/agent-0o/snippets#5",
    ):
        assert words in out["text"], words
    assert "#find/41" in out["links"]
    held = hosts_page("zenodo.org", {**answer, "slots": {**slots, "limit": 7, "levels": [], "waiting": []}}, False, [])
    assert "The limit that holds" not in held["text"] and "3 of 7 jobs hold a slot now." in held["text"]
    assert "No minute of the last seven days says how the host took its jobs." in held["text"]


def test_a_host_that_rests_says_so_where_its_jobs_are_counted() -> None:
    """Spec stage-retries §5.7: a host that rests says so in its jobs cell, and its page says since when, why and
    when its next job may start."""
    rest = {"since": 1_000_000.0, "until": 4_000_000_000.0, "jobs": 3}
    slots = {
        "held": 0,
        "limit": 3,
        "learned": 3,
        "why": "3: no host gets more",
        "levels": [],
        "waiting": [],
        "rest": rest,
    }
    entry = {k: v for k, v in HOSTS_ANSWER["hosts"][0].items() if k != "summary"}
    answer = {"host": "zenodo.org", "days": 7.0, "base_read": True, "levels": [], "approval": entry, "datasets": []}
    page = hosts_page("zenodo.org", {**answer, "slots": slots}, False, [])["text"]
    assert "This host rests: its last 3 jobs that asked it gave up on it, the first of them " in page
    assert "It takes one job at a time until a job is served, and the next may start in " in page
    over = hosts_page("zenodo.org", {**answer, "slots": {**slots, "rest": {**rest, "until": 2_000_000.0}}}, False, [])
    assert "It takes one job at a time until a job is served." in over["text"]
    listed = {**HOSTS_ANSWER, "hosts": [{**HOSTS_ANSWER["hosts"][0], "slots": {"held": 0, "limit": 3, "rest": rest}}]}
    (row,) = [row for row in hosts_page("", listed, False, [])["rows"] if row.startswith("zenodo.org")]
    assert "0 of 3 · rests, next job in " in row


def test_the_hosts_card_says_which_host_the_dataset_waits_for() -> None:
    """Spec host-slots §5.8: a dataset's Hosts card gives each host's slots held and its limit and marks the host
    a job of the dataset waits for, so the way from a dataset that waits to the reason is one click."""
    needs = [
        {**CARD_ENTRIES[0], "slots": {"held": 3, "limit": 3, "waiting": True}},
        {**CARD_ENTRIES[1], "slots": {"held": 1, "limit": 3, "waiting": False}},
    ]
    rows = run_js(
        'print(walk(hostsCard("rec-a", { needs: input }, () => {})).filter(n => n.tag === "tr").map(textOf));',
        {"hosts.js": "hostsCard"},
        needs,
    )
    assert "jobs" in rows[0]
    assert "3 of 3 · this dataset waits for a slot" in rows[1]
    assert "1 of 3" in rows[2] and "waits" not in rows[2]


def test_the_page_names_each_dimensionalitys_crop_and_the_buffers_axes() -> None:
    """A buffer's datasets may be of several dimensionalities, each with its own crop: the designer and the
    prepare step say them from the plan's answer, and the z patch of the designer takes 1, a plane."""
    said = run_js(
        "print([cropsLine(input.deep), cropsLine(input.planes), cropsLine({}), cropsLine(null)]);",
        {"spec.js": "cropsLine"},
        {
            "deep": {"crop_sizes": {"2D": "256 × 256", "3D": "32 × 256 × 256"}, "axes": "zyx"},
            "planes": {"crop_sizes": {"2D": "256 × 256"}},
        },
    )
    assert said == ["2D 256 × 256 · 3D 32 × 256 × 256; axes z, y, x", "2D 256 × 256; axes y, x", "", ""]
    assert '<select id="patchZ"><option>1</option>' in (UI_DIR / "index.html").read_text()


def test_a_jobs_subject_is_read_from_its_address_by_the_served_pattern() -> None:
    """Spec share-layout §5.1: the page parses an address with the pattern buffer-api serves with the roots."""
    served = {"address_pattern": r"^subject-(\d+)/", "snippet_address_pattern": r"^[^/]+--[^/]+/ticket-(\d+)/"}
    script = (
        "const [meta, record] = input;"
        "print([subjectOf(record, 'subject-7/p7-e1/plan-1', meta), subjectOf(record, 'issue-7/p7-e1/plan-1', meta),"
        " subjectOf({ service: 'mia-data' }, 'issue-9/i9-e2/match-1', {}),"
        " jobName('o--s/ticket-49/01a1/round-1', meta), jobName('o__s/issue-49/01a1/round-1', {}),"
        " jobName('issue-9/i9-e2/match-1', meta)]);"
    )
    found = run_js(script, {"job.js": "subjectOf", "operations.js": "jobName"}, [served, {"service": "mia-buffers"}])
    assert found == [
        {"kind": "prep", "number": 7},
        None,
        {"kind": "dataset", "number": 9},
        "snippets #49 round-1",
        "snippets #49 round-1",
        "match-1",
    ]


def test_the_page_says_a_repair_step_in_the_servers_words() -> None:
    """A case's plan is shown in the words of the repair agent's own entries: the two tables hold the same steps."""
    from mia_buffers.repair import STEP_WORDS

    assert run_js("print(STEP_WORDS);", {"operations.js": "STEP_WORDS"}) == STEP_WORDS
