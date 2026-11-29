"""Check that every column the LookML views read (${TABLE}.column) exists in the dbt model the view points at,
so a renamed column fails CI instead of breaking the Looker dashboard."""
from __future__ import annotations

import re
from pathlib import Path

from elt import config

TABLE_RE = re.compile(r"sql_table_name:\s*(\w+)\.(\w+)")
COL_RE = re.compile(r"\$\{TABLE\}\.(\w+)")


def check(manifest: dict, folder: Path | None = None) -> list[str]:
    folder = folder or config.ROOT / "lookml"
    cols = {(m["schema"], m["name"]): set(m["columns"]) for m in manifest["nodes"].values()
            if m["resource_type"] == "model"}
    problems = []
    for view in sorted(folder.glob("*.view.lkml")):
        text = view.read_text(encoding="utf-8")
        m = TABLE_RE.search(text)
        if not m or (m.group(1), m.group(2)) not in cols:
            problems.append(f"{view.name}: table {m.group(0) if m else '?'} is not a dbt model")
            continue
        for c in set(COL_RE.findall(text)) - cols[(m.group(1), m.group(2))]:
            problems.append(f"{view.name}: column {c} not in {m.group(1)}.{m.group(2)}")
    return problems
