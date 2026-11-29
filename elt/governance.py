"""Warehouse governance checks, run on dbt's manifest after every build. CI fails if any check fails.

Rules:
  1. Every model has a description and an owner (meta.owner).
  2. Every mart model has an enforced contract and a description for every column.
  3. Columns tagged pii only appear in models marked contains_pii, and those are never public.
  4. Every mart has a uniqueness test on its key.
  5. Every exposure (dashboard or sync) depends only on mart models.
  6. Every source table has a description.
"""
from __future__ import annotations

import json
from pathlib import Path

from elt import config

MANIFEST = config.ROOT / "transform" / "target" / "manifest.json"


def load_manifest(path: Path = MANIFEST) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def check(manifest: dict) -> dict:
    nodes = manifest["nodes"]
    models = {k: v for k, v in nodes.items() if v["resource_type"] == "model"}
    tests = [v for v in nodes.values() if v["resource_type"] == "test"]
    problems: list[str] = []
    marts = {k: v for k, v in models.items() if "/marts/" in "/" + v["original_file_path"]}
    for k, m in models.items():
        name = m["name"]
        if not m.get("description"):
            problems.append(f"{name}: no description")
        if not m["config"].get("meta", {}).get("owner"):
            problems.append(f"{name}: no owner")
        pii_cols = [c for c, col in m["columns"].items() if col.get("meta", {}).get("pii")]
        if pii_cols and not m["config"].get("meta", {}).get("contains_pii"):
            problems.append(f"{name}: PII column {pii_cols} but model not marked contains_pii")
        if m["config"].get("meta", {}).get("contains_pii") and m.get("access") == "public":
            problems.append(f"{name}: contains PII but access is public")
    for k, m in marts.items():
        name = m["name"]
        if not m["config"].get("contract", {}).get("enforced"):
            problems.append(f"{name}: contract not enforced")
        for c, col in m["columns"].items():
            if not col.get("description"):
                problems.append(f"{name}.{c}: no column description")
        has_unique = any(t.get("test_metadata", {}).get("name") in ("unique", "unique_combination") and k in t["depends_on"]["nodes"]
                         for t in tests)
        if not has_unique:
            problems.append(f"{name}: no uniqueness test on its key")
    for e in manifest.get("exposures", {}).values():
        for dep in e["depends_on"]["nodes"]:
            if dep not in marts:
                problems.append(f"exposure {e['name']}: depends on non-mart {dep}")
    for s in manifest.get("sources", {}).values():
        if not s.get("description"):
            problems.append(f"source {s['source_name']}.{s['name']}: no description")
    catalog = [{"model": m["name"], "schema": m["schema"], "owner": m["config"].get("meta", {}).get("owner", ""),
                "access": m.get("access", ""), "contract": bool(m["config"].get("contract", {}).get("enforced")),
                "pii": bool(m["config"].get("meta", {}).get("contains_pii")), "columns": len(m["columns"])}
               for m in sorted(models.values(), key=lambda m: (m["schema"], m["name"]))]
    return {"models": len(models), "marts": len(marts), "tests": len(tests), "problems": problems, "catalog": catalog}


if __name__ == "__main__":
    r = check(load_manifest())
    print(json.dumps({k: v for k, v in r.items() if k != "catalog"}, indent=2))
    raise SystemExit(1 if r["problems"] else 0)
