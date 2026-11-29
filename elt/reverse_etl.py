"""Reverse ETL: sync the marketing audience from the warehouse into the CRM (what Hightouch does).

Only changes are sent. Each row is hashed; the hashes from the last successful sync are kept in a snapshot,
so a run sends new rows (insert), changed rows (update) and rows that left the audience (delete), in batches.
The snapshot is saved only after every batch succeeds, so a failed run is simply retried next time.
"""
from __future__ import annotations

import hashlib
import json
import urllib.request
from pathlib import Path

import duckdb

from elt import config

SNAPSHOT = "audience_snapshot.json"


def _hash(row: dict) -> str:
    return hashlib.sha256(json.dumps(row, sort_keys=True, default=str).encode()).hexdigest()


def _send(method: str, url: str, body: dict) -> None:
    req = urllib.request.Request(url, data=json.dumps(body).encode(), method=method,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        if r.status != 200:
            raise RuntimeError(f"CRM returned {r.status}")


def read_audience(con: duckdb.DuckDBPyConnection) -> dict[str, dict]:
    cur = con.execute("select * from marketing.marketing_audience")
    cols = [d[0] for d in cur.description]
    return {r[0]: dict(zip(cols, (str(v) if v is not None else None for v in r))) for r in cur.fetchall()}


def plan(current: dict[str, dict], previous: dict[str, str]) -> dict[str, list]:
    hashes = {k: _hash(v) for k, v in current.items()}
    return {
        "insert": [k for k in hashes if k not in previous],
        "update": [k for k in hashes if k in previous and previous[k] != hashes[k]],
        "delete": [k for k in previous if k not in hashes],
        "hashes": hashes,
    }


def sync(con: duckdb.DuckDBPyConnection, crm_url: str, state_dir: Path | None = None, batch_size: int = 500) -> dict:
    state_dir = state_dir or config.STATE
    state_dir.mkdir(parents=True, exist_ok=True)
    snap = state_dir / SNAPSHOT
    previous = json.loads(snap.read_text()) if snap.exists() else {}
    current = read_audience(con)
    p = plan(current, previous)
    upserts = [current[k] for k in p["insert"] + p["update"]]
    for i in range(0, len(upserts), batch_size):
        _send("POST", f"{crm_url}/contacts/batch", {"contacts": upserts[i:i + batch_size]})
    for i in range(0, len(p["delete"]), batch_size):
        _send("DELETE", f"{crm_url}/contacts/batch", {"external_ids": p["delete"][i:i + batch_size]})
    snap.write_text(json.dumps(p["hashes"]), encoding="utf-8")
    return {"audience": len(current), "inserted": len(p["insert"]), "updated": len(p["update"]),
            "deleted": len(p["delete"]), "batches": -(-len(upserts) // batch_size) + -(-len(p["delete"]) // batch_size)}
