"""Rendering mia-buffers' timeline entries: the plan, a manual-drop request, the staged board, the ready notice."""

from __future__ import annotations

from collections.abc import Sequence

from mia_buffers.models import StagedSummary
from mia_buffers.plan import crop_text, human_bytes
from mia_data.status import render_links, safe_text

COMMENT_LIMIT = 60_000  # the most characters of an entry: the plan's table and the staged board are cut to fit


def counted(n: int, one: str = "dataset") -> str:
    """`1 dataset`, `3 datasets`: a sentence counts the datasets, and a table names them."""
    return f"{n} {one}{'' if n == 1 else 's'}"


def _in_pool(row: dict) -> bool:
    return bool(row.get("admitted")) and bool((row.get("fit") or {}).get("ok"))


def _voxel(row: dict) -> str:
    voxel = row.get("voxel_size_nm") or {}
    cell = "×".join(f"{voxel[axis]:g}" for axis in ("y", "x") if voxel.get(axis) is not None)
    return f"{cell} (assumed)" if cell and row.get("assumed") else cell


def render_plan_comment(plan: dict, link: str | None, dropped: dict[str, str] | None = None) -> str:
    """The plan as a timeline entry: errors, warnings, the pool as a table (cut at COMMENT_LIMIT), a link to
    the browsable copy of plan.md and plan.json. Each row says the dataset's dimensionality, the estimate of
    what its crops stage (`planned_bytes`, uncompressed) and of what staging them reads from the source
    (`source_bytes`), and the lines above the table what a crop of each
    dimensionality is and the estimate for the whole pool. The splits' names stand once, in the table's head:
    every row of a plan has the same ones in the same order, and a row gives its counts alone. `dropped` (record id -> reason) lists datasets that
    left the pool during sourcing; they are kept out of the table and the count."""
    rows = plan.get("rows") or []
    dropped = dropped or {}
    pool = [row for row in rows if _in_pool(row) and row.get("id") not in dropped]
    head = [
        f"**Plan** for `{safe_text(plan.get('spec_name'))}` · spec `{safe_text(str(plan.get('spec_hash'))[:12])}` · "
        f"catalog `{safe_text(str(plan.get('catalog_ref') or 'unpinned')[:12])}`",
        "",
        f"{len(pool)} in the pool of {plan.get('n_seen', len(rows))} seen.",  # older plan.json: every record is a row
        "",
    ]
    crops = sorted({(row.get("dims") or "", crop_text(row["plan_rule"])) for row in pool if row.get("plan_rule")})
    if crops:
        staged = human_bytes(sum(int(row.get("planned_bytes") or 0) for row in pool))
        read = sum(int(row.get("source_bytes") or 0) for row in pool)  # 0 in a plan written before it was estimated
        head += [
            f"Crops {' · '.join(f'{dims}: {crop}' for dims, crop in crops)}. "
            f"An estimated {staged} to stage in all, uncompressed"
            + (f", reading at most {human_bytes(read)} from the sources." if read else "."),
            "",
        ]
    if plan.get("errors"):
        head += ["**Errors**", "", *(f"- {safe_text(error)}" for error in plan["errors"]), ""]
    if plan.get("warnings"):
        head += ["**Warnings**", "", *(f"- {safe_text(warning)}" for warning in plan["warnings"]), ""]
    if dropped:
        head += ["**Dropped**", "", *(f"- `{safe_text(rid)}`: {safe_text(why)}" for rid, why in dropped.items()), ""]
    tail = render_links({"Full plan": link}) if link else ""
    names = " / ".join((pool[0].get("splits") or {}) if pool else {})
    table = [
        f"| id | dims | modality | voxel nm | weight | splits{f': {names}' if names else ''} | est. bytes "
        "| est. read | notes |",
        "|---|---|---|---|---|---|---:|---:|---|",  # the bytes are right-aligned
    ]
    budget = COMMENT_LIMIT - len("\n".join(head)) - len(tail) - 200
    truncated = False
    for row in pool:
        splits = " / ".join(str(count) for count in (row.get("splits") or {}).values())
        line = (
            f"| `{safe_text(row.get('id'))}` | {safe_text(row.get('dims') or '')} | "
            f"{safe_text(row.get('modality_group') or '')} | {_voxel(row)} | {float(row.get('weight') or 0):.5f} | "
            f"{splits} | {human_bytes(int(row['planned_bytes'])) if row.get('planned_bytes') else ''} | "
            f"{human_bytes(int(row['source_bytes'])) if row.get('source_bytes') else ''} | "
            f"{safe_text('; '.join(row.get('notes') or []))} |"
        )
        if budget - len(line) - 1 < 0:
            truncated = True
            break
        table.append(line)
        budget -= len(line) + 1
    if truncated:
        table.append(f"\n(truncated: {len(table) - 2} of {len(pool)} pool rows shown; the full plan is linked below)")
    return "\n".join([*head, *table, "", tail]).rstrip() + "\n"


def render_drop_comment(
    record: str, incoming_link: str | None, files: list[list[str]], missing: list[str] | None = None
) -> str:
    """Ask a human to place a dataset's files: one line per file, `name` ← url."""
    lines = [
        f"`{safe_text(record)}` cannot be downloaded by a job"
        + (": these files are still missing" if missing else "; please place its files under the raw cache's")
        + (" `incoming/` directory:" if not missing else ":"),
        "",
    ]
    wanted = set(missing) if missing else None  # None: list every file
    lines += [
        f"- `incoming/{safe_text(name)}` ← {safe_text(url)}" for url, name in files if wanted is None or name in wanted
    ]
    lines += [
        "",
        "Copy the files into `incoming/`, then click *Files are in place* on the buffer spec's page (it is "
        "refused while a file there changed in the last minute). Plain files only (no symlinks); the worker "
        "verifies and stages them.",
        "",
    ]
    return "\n".join(lines) + render_links({"Incoming": incoming_link})


def render_staged(
    datasets: list[tuple[str, str, str]],
    groups: dict[str, tuple[int, int]],
    min_fraction: float,
    summary: StagedSummary,
) -> str:
    """The staged gate's comment (spec §15): every dataset's outcome (`(record, status, reason)`, a failure with its
    error), each weighting group's servable/total against `min_fraction` with the short ones marked, volumes per
    split, bytes on disk, how many datasets still wait, at a gate that opened while jobs run how many still
    run and the shares of the weight in play, and what to do next. The table names the datasets, the sentences
    count them."""
    served = sum(1 for _, status, _ in datasets if status == "servable")
    lines: list[str] = []
    budget = COMMENT_LIMIT - 2_000  # room for the head, the groups, the summary and the call to action
    for record, status, reason in datasets:
        cut = reason if len(reason) <= 300 else reason[:300] + "…"
        line = f"| `{safe_text(record)}` | {safe_text(status)} | {safe_text(cut)} |"
        if budget - len(line) - 1 < 0:
            lines.append(
                f"\n(truncated: {len(lines)} of {len(datasets)} datasets shown; the board on the web UI has them all)"
            )
            break
        lines.append(line)
        budget -= len(line) + 1
    rows = "\n".join(lines)
    marks = ", ".join(
        f"`{safe_text(group)}` {servable}/{total}" + (" **below**" if servable / total < min_fraction else "")
        for group, (servable, total) in sorted(groups.items())
    )
    splits = ", ".join(f"{safe_text(split)} {count}" for split, count in summary.servable.items())
    waiting = f"\nWaiting: {counted(len(summary.waiting))}." if summary.waiting else ""
    if summary.running:
        shares = ", ".join(f"{summary.shares.get(name, 0):.0%} {name}" for name in ("servable", "failed", "unfinished"))
        waiting += (
            f"\nStill running: {counted(len(summary.running))}."
            f"\nOf the weight in play: {shares} (ready.finished_weight {summary.finished_weight:g})."
        )
    return (
        f"**Staged:** {served} of {len(datasets)} datasets servable.\n\n| dataset | outcome | detail |\n|---|---|---|\n"
        f"{rows}\n\nWeighting groups against ready.min_fraction {min_fraction:g}: {marks}.\n"
        f"Volumes servable per split: {splits or 'none'}. On disk: {summary.bytes / 1e6:.1f} MB.{waiting}\n\n"
        + (
            "Next: approve to serve it as it is; the datasets still running join the buffer as they land."
            if summary.running
            else "Next: approve to serve it as it is, or edit the spec and run it again."
        )
    )


def render_ready(
    buffer_id: str, service_url: str, servable: list[str], short: Sequence[str] = (), min_fraction: float = 1.0
) -> str:
    """The ready notice: the buffer id, the service and the lines that open the buffer in a trainer; `short` names
    the weighting groups (as "group servable/total") the approve accepted below `min_fraction`."""
    datasets = "\n".join(f"- `{safe_text(record)}`" for record in servable)
    accepted = (
        f"below ready.min_fraction {min_fraction:g}: {', '.join(safe_text(g) for g in short)}, approved\n\n"
        if short
        else ""
    )
    return (
        f"**Buffer:** `{safe_text(buffer_id)}` at {safe_text(service_url)}\n\nServable now:\n{datasets}\n\n{accepted}"
        "```python\n# pip install mia-buffers\nfrom mia_buffers.client import BufferDataset\n\n"
        f'URL = "{safe_text(service_url)}"\n'
        f'train_ds = BufferDataset(URL, "{safe_text(buffer_id)}", "train", n_samples=4000)\n'
        f'val_ds = BufferDataset(URL, "{safe_text(buffer_id)}", "val")\n```\n'
    )
