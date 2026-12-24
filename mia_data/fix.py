"""A fix of a dataset's catalog record, as the debugger leaves it (spec record-fixes §5.2, §5.3): which fields
of the record it changes, whether it may go to the catalog, and the words of its pull request. Pure: the
activity that files the fix (`Activities.propose_fix`) reads the files and talks to GitHub."""

from __future__ import annotations

import dataclasses
import json
import re
from collections.abc import Sequence
from dataclasses import dataclass

import yaml

from mia_core.untrusted import SECRET_RE, neutralize

from .models import FixResult

FIX_BYTES = 256 * 1024  # a fixed record larger than this is no record
BRANCH = "mia/fix/{record}"  # one branch per record, and so one open pull request per record
SOURCE_FILE = "record.catalog.yaml"  # the record's text as the catalog holds it, as the debugger is given it
FIXED_FILE = "record.fixed.yaml"  # the debugger's edit of it
BASE_FILE = "fix_base.json"  # in the round's state directory: where the text was read ({path, ref, pr})
FROZEN = ("id", "schema_version")  # what no fix may change: the record's identity and the schema it keeps to
WHY_CHARS, EVIDENCE_CHARS, EVIDENCE_LINES, VALUE_CHARS, TITLE_CHARS, NAME_CHARS = 500, 300, 10, 300, 240, 200
# ponytail: a line that holds ` #` inside a quoted value reads as a comment and refuses the fix; the upgrade
# is a scanner that knows YAML's quotes.
COMMENT_RE = re.compile(r"(^|\s)#")
MISSING = object()  # a field one of the two records does not have


class FixRefused(Exception):
    """A fix that is not filed; the text says why, as a person reads it."""


class NothingChanged(FixRefused):
    """A fix that changes nothing in the record it was made from."""


@dataclass
class Change:
    """One field a fix changes, with the debugger's reason and evidence for it."""

    field: str  # a dotted path into the record, list positions as numbers
    was: object
    now: object
    why: str = ""
    evidence: list[str] = dataclasses.field(default_factory=list)


def changed_fields(before: object, after: object, path: str = "") -> list[str]:
    """The dotted paths of the values that differ between two records, sorted. A list whose length differs is
    one change, the list's own."""
    if isinstance(before, dict) and isinstance(after, dict):
        keys = sorted({*before, *after}, key=str)
        inner = [
            changed_fields(before.get(key, MISSING), after.get(key, MISSING), f"{path}.{key}" if path else str(key))
            for key in keys
        ]
        return sorted(name for names in inner for name in names)
    if isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        inner = [
            changed_fields(old, new, f"{path}.{at}") for at, (old, new) in enumerate(zip(before, after, strict=True))
        ]
        return sorted(name for names in inner for name in names)
    return [] if before == after else [path]


def _at(record: object, path: str) -> object:
    """The value at a dotted path of a record; None where the record has none."""
    for part in path.split("."):
        if isinstance(record, dict) and part in record:
            record = record[part]
        elif isinstance(record, list) and part.isdigit() and int(part) < len(record):
            record = record[int(part)]
        else:
            return None
    return record


def record_path(record: dict) -> str:
    """Where the catalog keeps a record's file: datasets/<dimensionality>/<first modality>/<id>.yaml."""
    held = record.get("imaging")
    imaging = held if isinstance(held, dict) else {}
    modality = imaging.get("modality")
    first = modality[0] if isinstance(modality, list) and modality else None
    return f"datasets/{imaging.get('dimensionality')}/{first}/{record.get('id')}.yaml"


def _key_twice(node: yaml.Node) -> bool:
    """Whether a mapping of a parsed record names a key twice: the parser keeps the last and shows no other."""
    if isinstance(node, yaml.MappingNode):
        keys = [(key.tag, key.value) for key, _ in node.value if isinstance(key, yaml.ScalarNode)]
        return len(keys) != len(set(keys)) or any(_key_twice(value) for _, value in node.value)
    return isinstance(node, yaml.SequenceNode) and any(_key_twice(item) for item in node.value)


def _one_mapping(text: str) -> dict:
    """The one mapping a record's text holds; refused when it is anything else, and when it holds text that
    the parsed record does not show (an anchor's name, a key given twice) or that grows when it is read (an
    alias)."""
    try:
        events = list(yaml.parse(text, Loader=yaml.SafeLoader))
        if any(isinstance(event, yaml.AliasEvent) or getattr(event, "anchor", None) for event in events):
            raise FixRefused("the fixed record uses an anchor or an alias")
        if any(_key_twice(node) for node in yaml.compose_all(text, Loader=yaml.SafeLoader)):
            raise FixRefused("the fixed record names a key twice")
        documents = list(yaml.safe_load_all(text))
    except (yaml.YAMLError, ValueError, RecursionError):  # a date that is none, brackets nested past the parser
        documents = []
    if len(documents) != 1 or not isinstance(documents[0], dict):
        raise FixRefused("the fixed record is not one YAML mapping")
    return documents[0]


def _without(text: str, private: Sequence[str]) -> str:
    """Words a job wrote, with every word that holds one of the `private` names replaced."""
    names = "|".join(re.escape(name) for name in private if len(name) > 3)
    return re.sub(rf"\S*(?:{names})\S*", "…", text) if names else text


def check_fix(source: str, fixed: str, entries: object, private: Sequence[str] = ()) -> list[Change]:
    """The changes a fix makes, each with its reason: `source` is the record's text as the catalog holds it,
    `fixed` the debugger's edit of it, `entries` its `record_fix` list ({field, why, evidence}). Raises
    FixRefused unless the fix may be filed: one mapping of a record's size that changes something, leaves the
    record's identity and its file's place alone, gives a reason for every field it changes (an entry at the
    field or above it) and adds nothing a parsed record does not show (a comment). `private` are the names
    of this installation (its directories, hosts and the round): the catalog is public, so a fixed record that
    names one is refused, as is one that adds what has the shape of a credential (`SECRET_RE`), and a reason or a
    line of evidence is kept without the words that do."""
    if len(fixed.encode()) > FIX_BYTES:
        raise FixRefused("the fixed record is larger than a record may be")
    after, before = _one_mapping(fixed), yaml.safe_load(source)
    reasons = entries if isinstance(entries, list) else None
    if reasons is None or not all(isinstance(entry, dict) and isinstance(entry.get("field"), str) for entry in reasons):
        raise FixRefused("record_fix is not a list of changes")
    fields = changed_fields(before, after)
    if not fields:
        raise NothingChanged("the fixed record changes nothing")
    if any(name == frozen or name.startswith(f"{frozen}.") for name in fields for frozen in FROZEN):
        raise FixRefused("a fix may not change the record's id or schema_version")
    if record_path(before) != record_path(after):
        raise FixRefused("a fix that moves the record's file is not filed yet")
    changes = []
    for name in fields:
        covering = [entry for entry in reasons if name == entry["field"] or name.startswith(entry["field"] + ".")]
        if not covering:
            raise FixRefused(f"no reason is given for `{_name(name)}`")
        entry = max(covering, key=lambda entry: len(entry["field"]))  # the nearest one above the field
        evidence = entry.get("evidence") if isinstance(entry.get("evidence"), list) else []
        why = _without(entry.get("why") if isinstance(entry.get("why"), str) else "", private)
        said = [_without(line, private) for line in evidence if isinstance(line, str)]
        changes.append(Change(_name(name), _at(before, name), _at(after, name), why, said))
    held = set(source.splitlines())
    added = [line for line in fixed.splitlines() if line not in held]
    if any(COMMENT_RE.search(line) for line in added):
        raise FixRefused("the fixed record adds a comment")
    if any(SECRET_RE.search(line) for line in added):
        raise FixRefused("the fixed record adds what has the shape of a credential")
    if any(_without(line, private) != line for line in added):
        raise FixRefused("the fixed record names a path, a host or a job of this installation")
    return changes


def _said(text: str, limit: int) -> str:
    """Words a job wrote, as they go to GitHub: on one line, cut, with no marker of ours."""
    return neutralize(" ".join(text.split())[:limit])


def _plain(text: str, limit: int) -> str:
    """Words a job wrote, outside a code span: they notify nobody and refer to no issue."""
    return re.sub(r"#(?=\d)", "#\u200b", _said(text, limit).replace("@", "@\u200b"))


def _name(path: str) -> str:
    """A field's path as it is shown. A record's keys are the debugger's to write, so a path is a job's words."""
    return _plain(path, NAME_CHARS).replace("`", "'")


def _shown(value: object) -> str:
    """A record's value as a pull request shows it, in a code span and so as it is written."""
    text = "nothing" if value is None else str(value)
    if isinstance(value, dict | list | bool | int | float):
        try:
            text = json.dumps(value, ensure_ascii=False, default=str)
        except (TypeError, ValueError):  # a mapping whose key is a date or a list: as Python writes it
            pass
    return f"`{_said(text, VALUE_CHARS).replace('`', chr(39))}`"


def pr_title(record: dict, changes: list[Change]) -> str:
    """The pull request's title: the fields changed and the dataset's short name."""
    fields = ", ".join(change.field for change in changes)
    return _plain(f"Fix {fields}: {record.get('short_name') or record.get('id')}", TITLE_CHARS)


def pr_body(changes: list[Change]) -> str:
    """The pull request's body, also the comment for a later fix: each changed field with what it was, what
    it is now, why, and the evidence. It names nothing of this installation."""
    blocks = []
    for change in changes:
        lines = [f"**`{change.field}`**", f"- was: {_shown(change.was)}", f"- now: {_shown(change.now)}"]
        if change.why:
            lines.append(f"- why: {_plain(change.why, WHY_CHARS)}")
        if change.evidence:
            lines.append("- evidence:")
            lines.extend(f"  - {_plain(line, EVIDENCE_CHARS)}" for line in change.evidence[:EVIDENCE_LINES])
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def fix_line(result: FixResult) -> str:
    """What a round says became of its debugger's fix, as one line of its entry; "" when there was none."""
    fields = ", ".join(f"`{name}`" for name in result.fields)
    if result.refused:
        return f"**The fix for the catalog was refused:** {result.refused}"
    if result.filed:  # with no fields: the fix an earlier round proposed, which this one waits for
        return f"**Proposed to the catalog:** [#{result.pr}]({result.url})" + (f": {fields}" if fields else "")
    if not fields:
        return ""
    return f"**A fix for the catalog was written and not filed** (this installation files none): {fields}"
