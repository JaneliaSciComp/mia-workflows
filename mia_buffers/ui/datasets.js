// The Datasets list, and the cards of a dataset's own page.
import {
  $,
  assetPill,
  bufferCount,
  bufferLink,
  bufferLinks,
  card,
  code,
  cropPng,
  datasetLink,
  el,
  fmtBytes,
  folderLink,
  ghIcon,
  helpLink,
  kv,
  link,
  num,
  pill,
  plural,
  short,
  statePill,
  SUBJECT_HASH,
  thumb,
  tipOn,
  VERDICT_KIND,
  when,
} from "./dom.js";
import { S } from "./api.js";
import { COLUMN_HELP, pagedTable, pageOf, TABLE_STATE } from "./table.js";
import { BUTTON_HELP, prepareButton } from "./actions.js";
import { specFromDatasets } from "./designer.js";
import { stateOf } from "./buffers.js";

// ---- datasets: every dataset of the catalog with what the registry knows about it, one page at a time
// `lacks`: what the catalog record lacks whatever buffer asks for it (an array shape, a voxel size, a data URL)
const DS_FILTER = { state: "", modality: "", dims: "", licence: "", lacks: "" };
const CHOSEN = new Set(); // the checked datasets
// what the state column says of a dataset by its status, for the statuses no pill explains by itself
const STATUS_TIP = {
  "working": "A preparation round is working on it. Nothing here waits for a person.",
  "done": "Its last round was ended by a person, or ended with no crops saved. Restart on its page runs it again.",
  "not started": "No round has run for it yet.",
};
// the catalog the list is read from: its commit (linked into the catalog repo at that commit), how many datasets
// it holds and when it was synced
export const catalogLine = (catalog, repo) => {
  const commit = el("span", { class: "mono", title: catalog.ref }, short(catalog.ref, 8));
  return el(
    "div",
    { class: "catalog" },
    "Sourced from catalog: ",
    repo ? link(`https://github.com/${repo}/tree/${catalog.ref}`, commit, "the catalog repo at this commit") : commit,
    ` · ${plural(catalog.count, "dataset")} · synced `,
    when(catalog.synced_at),
  );
};
// The columns of a list of datasets: the Datasets list and a buffer's Prepare step show the same ones.
export const datasetCols = () => [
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
  { key: "crops", label: "preview", cell: x => thumb(x) },
  {
    key: "state",
    label: "state",
    title:
      'Its preparation, then its raw cache\'s state, then "staged" when a pyramid of it exists, then what its catalog record lacks. Hover a pill for what it means.',
    cell: x => {
      const state =
        x.state === "shelved" && x.reason
          ? pill("shelved", "", [{ t: x.reason }])
          : STATUS_TIP[x.state]
            ? pill(x.state, "", [{ b: x.state, t: STATUS_TIP[x.state] }])
            : statePill(x.state);
      const pills = el("span", { class: "pills" }, state);
      if (x.raw) pills.append(" ", assetPill(x.raw.state));
      if (x.staged) pills.append(" ", pill("staged", "pool"));
      if (x.quarantined) pills.append(" ", assetPill("quarantined"));
      // what the record lacks, whatever buffer asks for it: each is a filter of this list, and each is
      // marked, also a missing voxel size that a buffer may assume
      const lacking = (x.lacks || []).map(name => pill(`no ${name}`, "warn"));
      pills.append(...lacking.flatMap(node => [" ", node]));
      if (x.gaps?.length)
        pills.append(
          " ",
          pill(
            "cannot start",
            "warn",
            x.gaps.map(t => ({ t })),
          ),
        );
      return pills;
    },
  },
  { key: "stage", label: "stage", title: "The stage of its preparation round.", cell: x => x.stage || "" },
  { key: "dims", label: "dims", cell: x => x.dims || "" },
  { key: "modality", label: "modality", cell: x => x.modality || "" },
  { key: "licence", label: "licence", cell: x => x.licence || "" },
  { key: "bytes", label: "size", num: true, cell: x => (x.bytes ? fmtBytes(x.bytes) : "") },
  { key: "raw", label: "raw cache", num: true, cell: x => (x.raw?.bytes ? fmtBytes(x.raw.bytes) : "") },
  {
    key: "staged",
    label: "staged",
    title: "How many staged artifacts of it are on disk.",
    num: true,
    cell: x => (x.staged ? num(x.staged) : ""),
  },
  { key: "buffers", label: "buffers", num: true, cell: x => bufferCount(x.buffers) },
  { key: "updated", label: "updated", cell: x => when(x.updated_at) },
];
// What can be done with the checked datasets: a box of its own colour, shown only while something is checked.
// `show` draws it for what `chosen` holds now. `owner`: the buffer the request is filed for (its Prepare step);
// without one the box also opens New buffer on the checked. `done` runs once a request was filed.
export function chosenBox(chosen, done, owner) {
  const resume = el("span"),
    restart = el("span"),
    count = el("b");
  const spec =
    owner == null
      ? el(
          "button",
          { type: "button", class: "btn", title: BUTTON_HELP.specFrom, onclick: () => specFromDatasets([...chosen]) },
          "Create buffer",
        )
      : null;
  const box = el("span", { class: "chosen", hidden: true }, count, resume, restart, spec);
  const filed = sent => {
    for (const id of sent) chosen.delete(id);
    if (done) done();
  };
  const show = () => {
    box.hidden = !chosen.size;
    if (!chosen.size) return;
    count.textContent = `${plural(chosen.size, "dataset")} selected`;
    prepareButton(resume, [...chosen], null, filed, "Resume", owner, false);
    prepareButton(restart, [...chosen], null, filed, "Restart", owner, true);
  };
  return { box, show };
}
export function viewDatasetList(_arg, params) {
  const root = $("datasetsBody");
  if (!S.ref) {
    root.replaceChildren(
      el("div", { class: "empty" }, "No catalog synced; run ", el("code", {}, "mia-buffers catalog sync"), "."),
    );
    return;
  }
  // a link into the list (Preparation's "in progress") names its filters; a bare #datasets keeps what was set
  if (params && [...params.keys()].length) {
    for (const name of Object.keys(DS_FILTER)) DS_FILTER[name] = params.get(name) || "";
    const state = TABLE_STATE.get("datasets");
    if (state) {
      state.offset = 0;
      state.q = "";
      delete state.last;
    }
  }
  const filters = () => Object.fromEntries(Object.entries(DS_FILTER).filter(([, value]) => value));
  const selects = Object.fromEntries(
    Object.keys(DS_FILTER).map(name => {
      const select = el("select", {
        "aria-label": name === "lacks" ? "filter by what the catalog record lacks" : `filter by ${name}`,
      });
      select.addEventListener("change", () => {
        DS_FILTER[name] = select.value;
        list.reload(true);
      });
      return [name, select];
    }),
  );
  const fill = facets => {
    // each box offers the values the catalog has, with how many datasets carry them
    for (const [name, select] of Object.entries(selects)) {
      const values = Object.entries(facets?.[name] || {});
      if (DS_FILTER[name] && !values.some(([value]) => value === DS_FILTER[name])) values.push([DS_FILTER[name], 0]);
      select.replaceChildren(
        el("option", { value: "" }, name === "lacks" ? "lacks…" : `any ${name}`),
        ...values.map(([value, n]) => el("option", { value }, `${value} (${num(n)})`)),
      );
      select.value = DS_FILTER[name];
    }
  };
  const { box, show: showChosen } = chosenBox(CHOSEN);
  const list = pagedTable("datasets", {
    source: pageOf("/catalog/datasets", "rows", filters),
    sort: "dataset",
    search: "search id, title, modality, licence",
    tools: Object.values(selects),
    empty: "No dataset matches these filters.",
    select: { chosen: CHOSEN, id: row => row.id, onchange: showChosen },
    onPage: page => {
      fill(page.out.facets);
      showChosen();
    },
    cols: datasetCols(),
  });
  root.replaceChildren(
    el("div", { class: "viewhead" }, el("h2", {}, "Datasets"), catalogLine(S.catalogs[0], S.meta.catalog_repo)),
    el(
      "p",
      { class: "small" },
      "Every dataset of the catalog and what is known about it. Open one for its record, crops, decisions, cache and timeline. Check datasets to prepare them in one request, or to start a buffer from them. ",
      el("a", { href: "#preparation", title: "every preparation request, with its stage" }, "Preparation requests"),
    ),
    el("div", { class: "actions" }, box),
    list,
  );
}
// what a dataset's own page shows besides its state, buttons and timeline (GET /catalog/datasets/<record>)
export function datasetCards(d) {
  const row = d.row,
    rec = d.record || {},
    ds = d.dataset || {},
    meta = S.meta,
    roots = meta.roots || {},
    data = a => a.data || {};
  const imaging = rec.imaging || {},
    ann = rec.annotations || {},
    files = rec.data || {};
  const join = xs => [].concat(xs ?? []).join(", "); // a record may give one value where a list is expected
  const voxel = imaging.voxel_size_nm
    ? ["z", "y", "x"]
        .filter(axis => imaging.voxel_size_nm[axis] != null)
        .map(axis => `${axis} ${imaging.voxel_size_nm[axis]}`)
        .join(" · ")
    : "";
  // Under the name stand the links to what the workflows made of the dataset: its issue and its saved crops (the
  // subject's page adds its workflow and its round's crops). Every address of the catalog record is in the Links
  // card. A record is untrusted: `link` makes a link of an http(s) address only, and any other is shown as text.
  const links = el(
    "div",
    { class: "links" },
    !d.subject ? ghIcon(meta.datasets_repo, row.issue, true) || null : null,
    ds.folder && roots.storage_root ? el("span", {}, "saved crops ", folderLink(roots.storage_root, ds.folder)) : null,
  );
  const seen = new Set();
  const once = url => url && !seen.has(url) && seen.add(url);
  // an address with a row of its own
  const named = (url, text = String(url)) => {
    seen.add(url);
    return link(url, text);
  };
  const listed = urls =>
    []
      .concat(urls ?? [])
      .filter(once)
      .map(url => link(url, String(url))); // each address once
  const inCatalog = d.path && meta.catalog_repo ? `https://github.com/${meta.catalog_repo}` : "";
  const addresses = [
    ["dataset page", rec.landing_url ? [named(rec.landing_url)] : []],
    ["doi", rec.doi ? [named(`https://doi.org/${rec.doi}`, String(rec.doi))] : []],
    [
      "paper",
      [].concat(rec.publications ?? []).flatMap(paper => {
        const url = paper?.url || (paper?.doi ? `https://doi.org/${paper.doi}` : "");
        return url ? [named(url, String(paper.title || url))] : [];
      }),
    ],
    [
      "download",
      files.download_url
        ? [
            [
              named(files.download_url),
              ...[files.download_method, files.access].filter(Boolean).map(word => ` · ${word}`),
            ],
          ]
        : [],
    ],
    ["code", rec.ml?.baseline_code_url ? [named(rec.ml.baseline_code_url)] : []],
    [
      "catalog record",
      inCatalog
        ? [link(`${inCatalog}/blob/${d.ref}/${d.path.split("/").map(encodeURIComponent).join("/")}`, d.path)]
        : [],
    ],
    // ponytail: a search, not the pull request itself. The catalog's agents open one per record from the branch
    // claude/dataset/<id>; a record that came in another way finds none. The upgrade is the PR's number, read
    // from the merges of the catalog mirror at catalog sync.
    [
      "catalog PR",
      inCatalog
        ? [
            link(
              `${inCatalog}/pulls?q=${encodeURIComponent(`is:pr head:claude/dataset/${row.id}`)}`,
              `pull requests from claude/dataset/${row.id}`,
              "the pull request that brought this record into the catalog: the ones opened from its branch",
            ),
          ]
        : [],
    ],
    ["sample files", listed(rec.technical?.sample?.urls)],
    ["evidence", listed(rec.provenance?.evidence_urls)],
    ["inspected", listed(rec.technical?.inspected_urls)],
  ].filter(([, lines]) => lines.length);
  const cards = [links];
  if (!row.in_catalog)
    cards.push(
      el(
        "div",
        { class: "notice" },
        "This dataset's record is not in the newest synced catalog: only what the registry holds is shown.",
      ),
    );
  if (d.record)
    cards.push(
      card(
        "Record",
        null,
        el("p", {}, el("b", {}, rec.title || row.id)),
        rec.description ? el("p", { class: "small" }, rec.description) : null,
        kv([
          ["modality", join(imaging.modality)],
          ["dimensionality", imaging.dimensionality],
          ["voxel size (nm)", voxel],
          ["channels", imaging.channels == null ? "" : String(imaging.channels)],
          ["organism", join(imaging.organism)],
          ["sample", imaging.sample],
          ["size", files.size_bytes ? fmtBytes(files.size_bytes) : ""],
          ["items", files.n_items == null ? "" : num(files.n_items)],
          ["formats", join(files.formats)],
          [
            "annotations",
            ann.present ? [join(ann.types), ann.source, ann.coverage].filter(Boolean).join(" · ") || "present" : "none",
          ],
          ["licence", rec.license?.spdx ? link(rec.license.url, rec.license.spdx) : ""],
          ["repository", [rec.repository, rec.accession].filter(Boolean).join(" ")],
          ["published", rec.date_published],
        ]),
      ),
    );
  if (addresses.length)
    cards.push(
      card(
        "Links",
        "Every address the catalog record carries, and the record's place in the catalog repository.",
        kv(
          addresses.map(([kind, lines]) => [
            kind,
            el("div", {}, ...lines.map(line => el("div", {}, ...[].concat(line)))),
          ]),
        ),
      ),
    );
  cards.push(
    card(
      "Preparation",
      "What mia-data made of it: a binding to a reader, and reviewed crops.",
      kv([
        ["state", el("span", { class: "pills" }, statePill(row.state))],
        ["stage", row.stage],
        ["reason", ds.reason],
        ["crops saved", ds.crops == null ? "" : num(ds.crops)],
        ["saved", ds.published_at ? when(ds.published_at) : ""],
        [
          "binding",
          ds.binding_hash
            ? el(
                "span",
                {},
                code(ds.binding_hash, 12),
                ds.binding_commit ? " at snippets " : "",
                code(ds.binding_commit, 10),
              )
            : "",
        ],
        ds.revoked_at
          ? ["revoked", el("span", {}, when(ds.revoked_at), ds.revoked_by ? ` by ${ds.revoked_by}` : "")]
          : null,
        ["updated", when(row.updated_at)],
        [
          "preparation requests",
          d.requests.length
            ? el(
                "span",
                {},
                ...d.requests.flatMap((r, i) => [i ? " " : "", el("a", { href: SUBJECT_HASH.prep(r.key) }, r.key)]),
              )
            : "none named it",
        ],
      ]),
    ),
  );
  if (ds.folder && (ds.previews || []).length)
    cards.push(
      card(
        "Crops",
        `${num(ds.crops || ds.previews.length)} saved; the first ${num(ds.previews.length)} with their annotation overlay. Hover one for its full size, click to open it.`,
        helpLink("#docs/guide/what-evidence-merits-approval", "How should I assess a crop?"),
        el(
          "div",
          { class: "gallery" },
          ...ds.previews.map(id =>
            tipOn(
              el(
                "a",
                { href: cropPng(ds, id, "overlay"), target: "_blank", rel: "noopener" },
                el("img", { src: cropPng(ds, id, "overlay"), loading: "lazy", alt: `crop ${id} with its overlay` }),
              ),
              [{ t: `${id} · click to open it` }, { full: cropPng(ds, id, "overlay") }],
            ),
          ),
        ),
      ),
    );
  cards.push(
    card(
      "Decisions",
      "Every verdict about this dataset, newest first: its crops and its staged artifacts, by a person or a judge.",
      pagedTable("dataset-decisions:" + row.id, {
        source: pageOf("/decisions", "assessments", () => ({ record: row.id })),
        search: false,
        empty: "No decision yet.",
        cols: [
          { label: "when", cell: r => when(r.at) },
          { label: "gate", cell: r => r.gate },
          {
            label: "about",
            cell: r => el("span", {}, `${(r.subject?.kind || "").replace("_", " ")} `, code(r.subject?.ref, 24)),
          },
          { label: "verdict", cell: r => pill(r.verdict, VERDICT_KIND[r.verdict] ?? "") },
          { label: "by", cell: r => r.by },
          { label: "confidence", num: true, cell: r => (r.confidence == null ? "" : Number(r.confidence).toFixed(2)) },
          { label: "summary", wrap: true, cell: r => r.note || r.summary || "" },
        ],
      }),
    ),
  );
  const raw = d.raw_asset;
  cards.push(
    card(
      "Cache",
      "What its readers took whole, in the raw cache, and each staged artifact: this dataset staged for one crop geometry by one recipe.",
      raw
        ? kv([
            [
              "raw cache",
              el(
                "span",
                { class: "pills" },
                assetPill(data(raw).state),
                ...[
                  data(raw).bytes ? fmtBytes(data(raw).bytes) : "",
                  data(raw).last_used ? el("span", {}, "last used ", when(data(raw).last_used)) : "",
                  folderLink(roots.raw_root, raw.key),
                ]
                  .filter(Boolean)
                  .flatMap((part, i) => [i ? " · " : " ", part]),
                " ",
                bufferLinks(raw.refs),
              ),
            ],
          ])
        : el("div", { class: "small" }, "Not in the raw cache."),
      pagedTable("dataset-staged:" + row.id, {
        source: pageOf("/assets/staged", "assets", () => ({ record: row.id })),
        sort: "last_used",
        dir: "desc",
        search: false,
        empty: "Not staged yet.",
        cols: [
          {
            key: "artifact",
            label: "staged artifact",
            title: COLUMN_HELP.artifact,
            cell: a => el("code", { title: a.key }, short(a.key.split("/").pop(), 16)),
          },
          {
            label: "files",
            title: "Opens the staged artifact's directory.",
            cell: a => folderLink(roots.staged_root, data(a).levels_key && `${data(a).levels_key}/${row.id}/${a.key}`),
          },
          {
            key: "state",
            label: "state",
            title: "Whether the artifact is on disk. Hover a state for what it means.",
            cell: a => {
              const pills = el("span", { class: "pills" }, assetPill(data(a).state));
              if (data(a).quarantined) pills.append(" ", assetPill("quarantined"));
              return pills;
            },
          },
          { key: "bytes", label: "bytes", num: true, cell: a => (data(a).bytes ? fmtBytes(data(a).bytes) : "") },
          { key: "last_used", label: "last used", cell: a => when(data(a).last_used) },
          { key: "buffers", label: "buffers", num: true, cell: a => bufferCount(a.refs) },
          { key: "levels_key", label: "levels key", cell: a => el("code", {}, data(a).levels_key || "") },
          { label: "binding", cell: a => el("code", {}, short(data(a).binding_hash, 10)) },
          { label: "harness", cell: a => el("code", {}, short(data(a).harness_commit, 10)) },
        ],
      }),
    ),
  );
  cards.push(
    card(
      "Buffers",
      "Each buffer whose pool holds this dataset, the newest first.",
      pagedTable("dataset-buffers:" + row.id, {
        source: pageOf("/buffers", "buffers", () => ({ record: row.id })),
        search: false,
        empty: "In no buffer's pool.",
        cols: [
          {
            key: "buffer",
            label: "buffer",
            title: "The version's id: what a training run names.",
            cell: b => bufferLink(b.id),
          },
          {
            key: "spec",
            label: "buffer",
            title: "The buffer the version belongs to. It opens the buffer's page.",
            cell: b => (b.spec ? el("a", { href: SUBJECT_HASH.buffer(b.spec) }, b.spec) : b.config?.spec_name || ""),
          },
          {
            label: "in its pool",
            title: "Where this dataset stands in that version's sourcing. Hover a status for what it means.",
            cell: b => statePill(b.board?.status),
          },
          { label: "reason", wrap: true, cell: b => b.board?.reason || "" },
          {
            key: "updated",
            label: "buffer state",
            title: "The version's newest event, and when it happened.",
            cell: b => (b.latest_event ? el("span", {}, statePill(stateOf(b)), " ", when(b.latest_event.at)) : ""),
          },
        ],
      }),
    ),
  );
  return cards;
}
