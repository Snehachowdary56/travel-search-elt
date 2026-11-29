"""Pipeline steps. Airflow calls these one task at a time (dags/travel_search_elt.py);
run_all() runs the same steps in order without Airflow, for CI and the report."""
from __future__ import annotations

import gzip
import json
import os
import random
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from elt import config, extract_load as el, governance, reverse_etl
from elt.api_stub import CRMAPI, HotelAPI
from elt.generate import _ts, update_users

DBT_DIR = config.ROOT / "transform"


def _env() -> dict:
    return {**os.environ, "ELT_WAREHOUSE": str(config.WAREHOUSE)}


def dbt(*args: str) -> dict:
    exe = str(Path(sys.executable).with_name("dbt"))
    t = time.time()
    out = subprocess.run([exe, *args, "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)],
                         capture_output=True, text=True, env=_env())
    if out.returncode != 0:
        raise RuntimeError(f"dbt {' '.join(args)} failed:\n{out.stdout[-3000:]}")
    line = next((l for l in out.stdout.splitlines() if "Done. PASS=" in l), "")
    counts = {k: int(v) for k, v in (p.split("=") for p in line.split("Done. ")[-1].split()) if v.isdigit()} if line else {}
    return {"seconds": round(time.time() - t, 1), **counts}


def step_load_events() -> dict:
    with el.connect() as con:
        return el.load_events(con)


def step_load_users() -> dict:
    with el.connect() as con:
        return el.load_users(con)


def step_load_hotels() -> dict:
    hotels = json.loads((config.DATA / "hotels.json").read_text(encoding="utf-8"))
    with HotelAPI(hotels) as api, el.connect() as con:
        r = el.load_hotels(con, api.url)
        r["api_requests"] = api.requests  # includes the first request, which failed with 503 and was retried
        return r


def step_freshness() -> dict:
    return dbt("source", "freshness")


def step_dbt_build(full_refresh: bool = False) -> dict:
    return dbt("build", *(["--full-refresh"] if full_refresh else []))


def step_governance() -> dict:
    manifest = governance.load_manifest()
    r = governance.check(manifest)
    from elt import lookml_check
    r["problems"] += lookml_check.check(manifest)
    if r["problems"]:
        raise RuntimeError("governance check failed: " + "; ".join(r["problems"]))
    return r


def step_reverse_etl(crm: CRMAPI | None = None) -> dict:
    import duckdb
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    try:
        if crm is not None:
            return reverse_etl.sync(con, crm.url)
        with CRMAPI() as c:
            return reverse_etl.sync(con, c.url)
    finally:
        con.close()


def land_next_hour(n_new: int = 20000, n_late: int = 300, n_dupes: int = 50) -> dict:
    """Simulate the next hour arriving: new events, late events for earlier days, retried duplicates,
    and users changing their marketing consent in the app database."""
    rng = random.Random(7)
    start = datetime.fromisoformat(config.START_DATE).replace(tzinfo=timezone.utc)
    hour = start + timedelta(days=config.DAYS, hours=1)
    import duckdb
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    sample = con.execute("select event_id, event_type, user_id, session_id, platform, event_ts, properties "
                         "from raw.events using sample 2000 rows").fetchall()
    users = [r[0] for r in con.execute("select user_id from raw.app_users").fetchall()]
    con.close()
    events = []
    for i in range(n_new):
        u = rng.choice(users)
        events.append({"event_id": f"n{i:07d}", "event_type": "search", "user_id": u, "session_id": f"s{i}",
                       "platform": rng.choice(["ios", "android", "web"]),
                       "event_ts": _ts(hour + timedelta(seconds=rng.randint(0, 3599))), "app_version": "5.2.1",
                       "properties": {"search_id": f"q{i:07d}", "city": "Toronto", "checkin": "2027-01-15",
                                      "nights": 2, "guests": 2}})
    for i in range(n_late):
        events.append({"event_id": f"l{i:07d}", "event_type": "search", "user_id": rng.choice(users),
                       "session_id": f"ls{i}", "platform": "web",
                       "event_ts": _ts(start + timedelta(days=rng.randint(0, config.DAYS - 1), hours=rng.randint(0, 23))),
                       "properties": {"search_id": f"lq{i:07d}", "city": "Paris", "checkin": "2027-02-01",
                                      "nights": 3, "guests": 1}})
    for r in sample[:n_dupes]:
        events.append({"event_id": r[0], "event_type": r[1], "user_id": r[2], "session_id": r[3], "platform": r[4],
                       "event_ts": r[5], "properties": json.loads(r[6])})
    folder = config.LANDING / "events" / f"date={hour.date().isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    with gzip.open(folder / f"hour={hour.hour:02d}.jsonl.gz", "wt", encoding="utf-8") as f:
        for ev in events:
            f.write(json.dumps(ev) + "\n")
    changed = update_users(config.APP_DB, users, hour, rng, n=500)
    return {"new": n_new, "late": n_late, "duplicates": n_dupes, "users_changed": changed}


def run_all() -> dict:
    """Full run, then an incremental run after the next hour of data arrives."""
    report: dict = {}
    with CRMAPI() as crm:
        t = time.time()
        report["load_events"] = step_load_events()
        report["load_events"]["seconds"] = round(time.time() - t, 1)
        report["load_users"] = step_load_users()
        report["load_hotels"] = step_load_hotels()
        report["dbt_full"] = step_dbt_build(full_refresh=True)
        report["freshness"] = step_freshness()
        report["governance"] = step_governance()
        report["sync_1"] = step_reverse_etl(crm)
        report["next_hour"] = land_next_hour()
        report["load_events_2"] = step_load_events()
        report["load_users_2"] = step_load_users()
        report["dbt_incremental"] = step_dbt_build()
        report["sync_2"] = step_reverse_etl(crm)
        report["rerun_load"] = step_load_events()  # nothing new: must load 0 rows
        report["crm_contacts"] = len(crm.contacts)
    return report
