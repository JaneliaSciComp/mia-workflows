// The hosts a dataset's jobs may download from: how each stands, the buttons that approve it for the dataset or for
// all datasets or take an approval back, and the one call to the route that does it.
import { card, el, KIND_WORDS } from "./dom.js";
import { api, banner, JSON_HEADERS } from "./api.js";

const RAW_GITHUB = "raw.githubusercontent.com"; // approved for one dataset at a time, never for all
// why a dataset needs a host, by the words of `needs`
const WHY_WORDS = { record: "record URL", refused: "a job was refused it" };
// what each button of the card does, said on hover
const HOST_HELP = {
  "For this dataset":
    "Approve this host for this dataset's jobs only. Nothing is started: a round that stopped for it is resumed by the repair agent.",
  "For all datasets":
    "Approve this host for the jobs of every dataset, now and later. Nothing is started: a round that stopped for it is resumed by the repair agent.",
  "Withdraw":
    "Take back this dataset's approval of the host. A job that is running keeps it; the dataset's later jobs do not get it.",
};

// The approval row an entry stands by: the system's for a host approved for all datasets, the dataset's own for one
// approved for it, its withdrawn one for a host that waits; none for a host the base policy allows.
function standingRow(entry) {
  const row = entry.approval;
  if (!row || entry.state === "base") return null;
  if (entry.state === "system") return row.record === "" ? row : null; // the dataset's own row can stand beside it
  if (entry.state === "dataset") return row.record ? row : null;
  return row.state === "withdrawn" ? row : null;
}
// How an entry of `needs` stands, in words: who approved it and when, or that nobody did.
export function standingWords(entry) {
  const row = standingRow(entry),
    by = row ? ` ${row.at.slice(0, 10)} ${row.by === "auto" ? "automatically" : `by ${row.by}`}` : "";
  if (entry.state === "base") return "allowed by the base policy";
  if (entry.state === "system") return "approved for all datasets" + by;
  if (entry.state === "dataset") return "approved for this dataset" + by;
  return row ? "withdrawn" + by : "not approved";
}

// The buttons an entry offers, in order; a system approval is withdrawn on the Hosts page, never here.
export function cardButtons(entry) {
  const raw = entry.host === RAW_GITHUB;
  if (entry.state === "waiting") return raw ? ["For this dataset"] : ["For this dataset", "For all datasets"];
  if (entry.state === "dataset") return raw ? ["Withdraw"] : ["For all datasets", "Withdraw"];
  return [];
}

// Approve or withdraw hosts (`POST /hosts/actions`); true when done, false after the banner said why not.
export async function sendHosts(body) {
  try {
    await api("/hosts/actions", { method: "POST", headers: JSON_HEADERS, body: JSON.stringify(body) });
    return true;
  } catch (e) {
    banner(`Hosts not changed (${e.status || "network error"}): ${e.message}`);
    return false;
  }
}

// The Hosts card of a dataset's page from `GET /datasets/<record>/hosts`: one row per host it needs, with its
// buttons, which call `reload` once their post is done. Null when there is nothing to show.
export function hostsCard(record, answer, reload) {
  const hosts = (...kids) =>
    card(
      "Hosts",
      "Each host this dataset's jobs download from or were refused, and whether they may reach it.",
      ...kids,
    );
  if (!answer) return null; // the request failed: the banner says how
  if (answer.needs === null) return hosts(el("div", { class: "empty" }, "The csub base policy cannot be read."));
  if (!answer.needs?.length) return null;
  const body = {
    "For this dataset": entry => ({ action: "approve", hosts: [entry.host], records: [record] }),
    "For all datasets": entry => ({ action: "approve", hosts: [entry.host], all: true }),
    "Withdraw": entry => ({ action: "withdraw", hosts: [entry.approval?.host || entry.host], records: [record] }),
  };
  const row = entry => {
    const buttons = cardButtons(entry).map(word =>
      el(
        "button",
        {
          type: "button",
          class: "btn",
          title: HOST_HELP[word],
          onclick: async e => {
            e.target.disabled = true;
            if (await sendHosts(body[word](entry))) reload();
            else e.target.disabled = false;
          },
        },
        word,
      ),
    );
    const made = standingRow(entry);
    return el(
      "tr",
      {},
      el("td", { class: "mono" }, entry.host),
      el("td", {}, entry.why.map(why => WHY_WORDS[why] || why).join(", ")),
      el(
        "td",
        {},
        standingWords(entry),
        made?.kind && made.number != null
          ? el(
              "span",
              {},
              " (",
              el("a", { href: `#find/${made.number}` }, `${KIND_WORDS[made.kind] || made.kind} ${made.number}`),
              ")",
            )
          : null,
      ),
      el("td", {}, ...buttons),
    );
  };
  const head = [
    ["host", "The host, or a pattern *.<domain> that stands for every host under that domain."],
    [
      "needed because",
      "record URL: the dataset's catalog record names a file there. A job was refused it: csub refused one of its jobs a download from there.",
    ],
    ["status", "Whether the dataset's jobs may download from it, and who approved that and when."],
    ["", "What can be done about it here."],
  ];
  return hosts(
    el(
      "table",
      { class: "plain hosts" },
      el("thead", {}, el("tr", {}, ...head.map(([label, help]) => el("th", { title: help }, label)))),
      el("tbody", {}, ...answer.needs.map(row)),
    ),
  );
}
