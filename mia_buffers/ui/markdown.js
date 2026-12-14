// A timeline entry's markdown, built as DOM nodes.
import { el, link, tipOn } from "./dom.js";

// ---- a timeline entry's markdown: the subset a round writes, built as DOM nodes. Nothing here is ever parsed as
// HTML (a body can carry text from a sandboxed job), and only an http(s) URL becomes a link.
// A round's crops table names its images by buffer-api's gallery route (`<page>/gallery/<round>/<sha>/<crop>/…`),
// or, in an entry written while galleries went to a branch on GitHub, by a file of that branch
// (`…/galleries/<record>/<round>/<sha>/<crop>/…?raw=true`). Either names a file of the round's workspace, which
// buffer-api serves (`GET /gallery/…`): the image is a picture from this origin, whatever host the URL names,
// small in its table and at its own size in the tooltip while the pointer is on it. Any other image is a link:
// the page loads nothing from a host a timeline body names.
const GALLERY_IMAGE =
  /^https?:\/\/[^\s?#]+\/(?:gallery|galleries\/[^/]+)\/(i\d+-e\d+)\/([0-9a-f]{40})\/([A-Za-z0-9_-][A-Za-z0-9._-]*)\/(raw|overlay)\.png(?:\?raw=true)?$/;
function cropImage(round, sha, crop, kind, look = "crop") {
  // kind: raw or overlay; look: the picture's classes
  const src = `/gallery/${round}/${sha}/${crop}/${kind}.png`;
  return tipOn(
    el(
      "a",
      { href: src, target: "_blank", rel: "noopener" },
      el("img", { class: look, src, loading: "lazy", alt: `${kind} of crop ${crop}` }),
    ),
    [{ t: `${kind} of crop ${crop} · click to open it` }, { full: src }],
  );
}
function mdImage(alt, url) {
  const m = GALLERY_IMAGE.exec(url);
  return m ? cropImage(m[1], m[2], m[3], m[4]) : link(url, alt || url);
}
// A judge's findings table (`item | severity | note`) names the crops it judged by id and carries no picture. The
// crops tables of a timeline say where each crop's pictures are: `cropsOf` adds a body's crops to a map of crop id
// -> {round, sha}, and `markdown` given that map shows a finding's overlay beside it. The timeline reads its entries
// oldest first, so a finding gets the picture of the newest crops table before it. A `suspect` or `bad` finding
// has its severity in that severity's colour, and its picture a border of the same; `ok` is plain. A note wraps.
const FLAGGED = ["suspect", "bad"];
const GALLERY_CROP =
  /\/(?:gallery|galleries\/[^/\s]+)\/(i\d+-e\d+)\/([0-9a-f]{40})\/([A-Za-z0-9_-][A-Za-z0-9._-]*)\/raw\.png(?:\?raw=true)?/g;
export function cropsOf(text, crops) {
  for (const m of text.matchAll(GALLERY_CROP)) crops[m[3]] = { round: m[1], sha: m[2] };
  return crops;
}
// `code`, **bold**, *italic*, [text](url), ![alt](url) and bare URLs (one ends before the sentence's punctuation)
const inlineToken = () =>
  /(`+)([\s\S]+?)\1|\*\*(.+?)\*\*|\*(?=\S)(.+?)(?<=\S)\*|\[([^\]]+)\]\((https?:\/\/[^\s)]+)\)|!\[([^\]]*)\]\((https?:\/\/[^\s)]+)\)|https?:\/\/[^\s)>\]"'`]*[^\s)>\]"'`.,:;!?]/g;
export function mdInline(text) {
  const out = [],
    token = inlineToken();
  let last = 0,
    m;
  while ((m = token.exec(text))) {
    out.push(text.slice(last, m.index));
    last = m.index + m[0].length;
    if (m[1]) out.push(el("code", {}, m[2].trim()));
    else if (m[3] != null) out.push(el("strong", {}, ...mdInline(m[3])));
    else if (m[4] != null) out.push(el("em", {}, ...mdInline(m[4])));
    else if (m[5] != null) out.push(link(m[6], m[5].includes("://") ? m[5] : mdInline(m[5])));
    else if (m[8] != null) out.push(mdImage(m[7], m[8]));
    else out.push(link(m[0], m[0]));
  }
  out.push(text.slice(last));
  return out.filter(part => part !== "");
}
// What a timeline entry says, as one line of inline markdown of at most `limit` characters: the first line under
// its heading (`**Stage:** …`) that is prose, so neither a labelled line (`**Folders:** …`) nor a table or a fold.
// A stage's or a result's heading is left out (the lifecycle shows the stage) unless nothing else is there; any
// other heading (an action, a judge's verdict) leads the line. `cut`: there is more of it to read in the entry.
const LABELLED = /^\*\*[^*]+:\*\*/;
// A stage's or a result's entry without its heading (`**Stage:** …`, `**Result:** …`), for a row that names the
// stage itself. Any other entry is left as it is.
export const underHeading = body => (body || "").replace(/^\s*\*\*(Stage|Result):\*\*[^\n]*\n?/, "");
export function gist(body, limit = 220) {
  const paras = (body || "")
    .replace(/<!--[\s\S]*?-->/g, "")
    .split(/\n\s*\n/)
    .map(para => para.trim().split("\n"))
    .filter(para => para[0]);
  const head = paras.length && LABELLED.test(paras[0][0]) ? paras[0][0] : "";
  const said = paras.slice(head ? 1 : 0).find(para => !LABELLED.test(para[0]) && !/^(<details|\|)/.test(para[0]));
  const line = said ? said[0].replace(/^>\s*/, "") : "";
  const whole = /^\*\*(Stage|Result):\*\*/.test(head) ? line || head : [head, line].filter(Boolean).join(" · ");
  if (whole.length <= limit) return { text: whole, cut: (said?.length || 0) > 1 };
  // between two words, and never inside a link, a code span or a bold run
  let end = 0;
  for (const m of whole.matchAll(inlineToken())) {
    if (m.index >= limit) break;
    if (m.index + m[0].length > limit) return { text: whole.slice(0, m.index).trimEnd() + "…", cut: true };
    end = m.index + m[0].length;
  }
  return { text: whole.slice(0, Math.max(whole.lastIndexOf(" ", limit), end) || limit).trimEnd() + "…", cut: true };
}
// A result in two parts, for a row that folds the second: `lead`, the paragraph that says what the result comes
// to (the one a round labels `**What it needs:**`, else the first), and `rest`, the body without it. A body of at
// most `limit` characters is all lead, and so is one that begins with a fold, a table or code. A paragraph inside
// a fold or after one is never the lead.
export function leadOf(body, limit = 700) {
  const text = (body || "").replace(/<!--[\s\S]*?-->/g, "").trim(),
    paras = text.split(/\n\s*\n/),
    block = paras.findIndex(para => /^(<details|`{3,}|~{3,}|\|)/.test(para)),
    above = paras.slice(0, block < 0 ? paras.length : block);
  if (text.length <= limit || !above.length) return { lead: text, rest: "" };
  const at = Math.max(
    above.findIndex(para => para.startsWith("**What it needs:**")),
    0,
  );
  return { lead: paras[at], rest: paras.filter((_, n) => n !== at).join("\n\n") };
}
// paragraphs, headings, fenced code, pipe tables, lists, quotes and a <details> fold; comments (markers) are dropped.
// A fold is built closed: whoever shows the nodes says which one is open. `crops` (see cropsOf) is optional.
// `skip` (optional): a Set of the blocks to leave out, "table", "fold" or "list"; a list left out leaves its length
// on the line before it ("Servable now: 116").
export function markdown(text, crops, skip) {
  // ponytail: a nested list is flattened into its parent and `---` is a paragraph; a real parser when a round writes more
  const lines = text.replace(/<!--[\s\S]*?-->/g, "").split("\n"),
    out = [];
  const fence = /^\s*(`{3,}|~{3,})/,
    heading = /^(#{1,6})\s+(.*)$/,
    item = /^\s*(?:[-*+]|(\d+)[.)])\s+(.*)$/,
    fold = /^<details><summary>(.*)<\/summary>\s*$/,
    rule = /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/;
  const tableAt = i => lines[i].includes("|") && (lines[i + 1] || "").includes("|") && rule.test(lines[i + 1]);
  const starts = i =>
    !lines[i].trim() ||
    fence.test(lines[i]) ||
    heading.test(lines[i]) ||
    lines[i].startsWith(">") ||
    item.test(lines[i]) ||
    tableAt(i) ||
    fold.test(lines[i]);
  const texts = row =>
    row
      .trim()
      .replace(/^\||\|$/g, "")
      .split(/(?<!\\)\|/)
      .map(cell => cell.trim().replace(/\\\|/g, "|"));
  const cells = row => texts(row).map(mdInline);
  const broken = rows => rows.flatMap((row, n) => (n ? [el("br"), ...mdInline(row)] : mdInline(row))); // a newline is a line break, as in an issue comment
  for (let i = 0; i < lines.length; ) {
    const line = lines[i];
    let m;
    if (!line.trim()) i++;
    else if ((m = fence.exec(line))) {
      const code = [],
        closes = row => row.trim().startsWith(m[1]) && /^[`~]+$/.test(row.trim());
      for (i++; i < lines.length && !closes(lines[i]); i++) code.push(lines[i]);
      i++;
      out.push(el("pre", {}, el("code", {}, code.join("\n"))));
    } else if ((m = heading.exec(line))) {
      out.push(el("h" + Math.min(6, m[1].length + 2), {}, ...mdInline(m[2])));
      i++;
    } else if ((m = fold.exec(line))) {
      // the one tag a round writes (a long crops table)
      const folded = [];
      for (i++; i < lines.length && lines[i].trim() !== "</details>"; i++) folded.push(lines[i]);
      i++;
      if (!skip?.has("fold"))
        out.push(el("details", {}, el("summary", {}, ...mdInline(m[1])), ...markdown(folded.join("\n"), crops)));
    } else if (tableAt(i)) {
      const rows = [];
      // a column whose rule ends in a colon (`---:`) is right-aligned, as in an issue comment
      const right = texts(lines[i + 1]).map(mark => /^-+:$/.test(mark));
      for (i += 2; i < lines.length && lines[i].includes("|"); i++) rows.push(lines[i]);
      if (skip?.has("table")) continue;
      // a judge's findings: folded like a crops table, each finding with the overlay of the crop it names
      const judged = texts(line).join("|") === "item|severity|note",
        at = row => crops?.[texts(row)[0]],
        flag = row => (judged && FLAGGED.includes(texts(row)[1]) ? `sev-${texts(row)[1]}` : "");
      const pictured = judged && rows.some(at);
      const picture = row =>
        at(row) ? [cropImage(at(row).round, at(row).sha, texts(row)[0], "overlay", `crop ${flag(row)}`.trim())] : [];
      const marked = row =>
        cells(row).map((cell, n) => (n === 1 && flag(row) ? [el("span", { class: flag(row) }, ...cell)] : cell));
      const head = [...(pictured ? [["overlay"]] : []), ...cells(line)];
      const aligned = n => (right[n - (pictured ? 1 : 0)] ? { class: "num" } : {});
      const body = rows.map(row => [...(pictured ? [picture(row)] : []), ...marked(row)]);
      const table = el(
        "div",
        { class: "tablewrap" },
        el(
          "table",
          { class: "plain" },
          el("thead", {}, el("tr", {}, ...head.map((cell, n) => el("th", aligned(n), ...cell)))),
          el(
            "tbody",
            {},
            ...body.map(row =>
              el(
                "tr",
                {},
                ...row.map((cell, n) =>
                  el("td", judged && n === row.length - 1 ? { class: "wrap" } : aligned(n), ...cell),
                ),
              ),
            ),
          ),
        ),
      );
      out.push(
        judged
          ? el("details", {}, el("summary", {}, `${rows.length} ${rows.length === 1 ? "finding" : "findings"}`), table)
          : table,
      );
    } else if (line.startsWith(">")) {
      const quoted = [];
      for (; i < lines.length && lines[i].startsWith(">"); i++) quoted.push(lines[i].replace(/^> ?/, ""));
      out.push(el("blockquote", {}, ...markdown(quoted.join("\n"), crops)));
    } else if ((m = item.exec(line))) {
      const list = el(m[1] ? "ol" : "ul", {}),
        items = [];
      for (; i < lines.length && lines[i].trim(); i++) {
        if ((m = item.exec(lines[i]))) items.push([m[2]]);
        else if (/^\s/.test(lines[i]))
          items.at(-1).push(lines[i].trim()); // an indented line continues its item
        else break;
      }
      list.append(...items.map(rows => el("li", {}, ...broken(rows))));
      if (skip?.has("list")) out.at(-1)?.append(` ${items.length}`);
      else out.push(list);
    } else {
      const rows = [line];
      for (i++; i < lines.length && !starts(i); i++) rows.push(lines[i]);
      out.push(el("p", {}, ...broken(rows)));
    }
  }
  return out;
}
