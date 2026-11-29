"""Extract and load (the EL in ELT): land raw data in the warehouse unchanged, ready for dbt to transform.

* Events: new hourly files only (a load ledger makes reruns safe), schema drift handled by name,
  invalid rows quarantined in raw.event_errors with a reason instead of failing the load.
* Users: incremental by updated_at from the app database, with a saved cursor, upserted by user_id
  (the same pattern a tool like Fivetran uses).
* Hotels: full refresh from a paginated REST API, with retries and backoff on 5xx errors.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import time
import urllib.error
import urllib.request
from pathlib import Path

import duckdb

from elt import config

EVENT_COLUMNS = {"event_id": "VARCHAR", "event_type": "VARCHAR", "user_id": "VARCHAR", "session_id": "VARCHAR",
                 "platform": "VARCHAR", "event_ts": "VARCHAR", "app_version": "VARCHAR", "properties": "JSON"}


def connect(path: Path | None = None) -> duckdb.DuckDBPyConnection:
    path = path or config.WAREHOUSE
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute("create schema if not exists raw")
    con.execute("""create table if not exists raw.load_ledger (source varchar, item varchar, checksum varchar,
                   rows_loaded bigint, rows_rejected bigint, loaded_at timestamp default current_timestamp)""")
    con.execute("""create table if not exists raw.events (event_id varchar, event_type varchar, user_id varchar,
                   session_id varchar, platform varchar, event_ts varchar, app_version varchar, properties json,
                   _file varchar, _loaded_at timestamp)""")
    con.execute("""create table if not exists raw.event_errors (event_id varchar, reason varchar, payload json,
                   _file varchar, _loaded_at timestamp)""")
    con.execute("create table if not exists raw.sync_state (source varchar primary key, cursor_value varchar)")
    return con


def _md5(path: Path) -> str:
    return hashlib.md5(path.read_bytes()).hexdigest()


def load_events(con: duckdb.DuckDBPyConnection, landing: Path | None = None) -> dict:
    landing = landing or config.LANDING
    done = {r[0] for r in con.execute("select item from raw.load_ledger where source = 'events'").fetchall()}
    files = sorted(p for p in (landing / "events").glob("date=*/hour=*.jsonl.gz") if str(p) not in done)
    loaded = rejected = 0
    cols = "{" + ", ".join(f"'{k}': '{v}'" for k, v in EVENT_COLUMNS.items()) + "}"
    for f in files:
        con.execute("begin")
        con.execute(f"""create or replace temp table _batch as
            select * from read_json('{f}', format='newline_delimited', columns={cols})""")
        con.execute("""create or replace temp table _checked as select *,
            case when user_id is null then 'missing user_id'
                 when try_cast(event_ts as timestamp) is null then 'invalid event_ts'
                 when try_cast(properties->>'price_cents' as bigint) < 0 then 'negative price'
                 when event_type not in ('search','results_view','deal_click','booking') then 'unknown event_type'
            end as reason from _batch""")
        con.execute(f"""insert into raw.events select event_id, event_type, user_id, session_id, platform, event_ts,
            app_version, properties, '{f.name}', now() from _checked where reason is null""")
        con.execute(f"""insert into raw.event_errors select event_id, reason, to_json(_batch_row), '{f.name}', now()
            from (select c.event_id, c.reason, struct_pack(event_id := c.event_id, user_id := c.user_id,
                  event_ts := c.event_ts, properties := c.properties) as _batch_row from _checked c
                  where c.reason is not null)""")
        ok, bad = con.execute("select count(*) filter (where reason is null), count(*) filter (where reason is not null) "
                              "from _checked").fetchone()
        con.execute("insert into raw.load_ledger (source, item, checksum, rows_loaded, rows_rejected) values "
                    "('events', ?, ?, ?, ?)", [str(f), _md5(f), ok, bad])
        con.execute("commit")
        loaded += ok
        rejected += bad
    return {"files": len(files), "rows_loaded": loaded, "rows_rejected": rejected}


def _cursor(con, source: str) -> str | None:
    row = con.execute("select cursor_value from raw.sync_state where source = ?", [source]).fetchone()
    return row[0] if row else None


def load_users(con: duckdb.DuckDBPyConnection, app_db: Path | None = None) -> dict:
    app_db = app_db or config.APP_DB
    cur = _cursor(con, "app_users")
    src = sqlite3.connect(app_db)
    q = "select user_id, email, country, signup_at, marketing_opt_in, updated_at from users"
    rows = src.execute(q + (" where updated_at > ? order by updated_at" if cur else " order by updated_at"),
                       [cur] if cur else []).fetchall()
    src.close()
    con.execute("""create table if not exists raw.app_users (user_id varchar primary key, email varchar,
                   country varchar, signup_at varchar, marketing_opt_in integer, updated_at varchar)""")
    if rows:
        con.execute("begin")
        con.executemany("insert or replace into raw.app_users values (?,?,?,?,?,?)", rows)
        new_cursor = max(r[5] for r in rows)
        con.execute("insert or replace into raw.sync_state values ('app_users', ?)", [new_cursor])
        con.execute("insert into raw.load_ledger (source, item, checksum, rows_loaded, rows_rejected) values "
                    "('app_users', ?, '', ?, 0)", [new_cursor, len(rows)])
        con.execute("commit")
    return {"rows_synced": len(rows), "cursor": _cursor(con, "app_users"), "incremental": cur is not None}


def get_json(url: str, retries: int = 4, backoff: float = 0.2) -> dict:
    for attempt in range(retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=10) as r:
                return json.loads(r.read())
        except urllib.error.HTTPError as e:
            if e.code < 500 or attempt == retries:
                raise
            time.sleep(backoff * 2 ** attempt)
    raise RuntimeError("unreachable")


def load_hotels(con: duckdb.DuckDBPyConnection, base_url: str, page_size: int = 100) -> dict:
    page, rows, pages = 1, [], 0
    while page:
        body = get_json(f"{base_url}/hotels?page={page}&page_size={page_size}")
        rows.extend(body["data"])
        pages += 1
        page = body["next_page"]
    con.execute("begin")
    con.execute("""create or replace table raw.hotels (hotel_id varchar, name varchar, city varchar,
                   star_rating integer, base_price_cents bigint, _loaded_at timestamp)""")
    con.executemany("insert into raw.hotels values (?,?,?,?,?, now())",
                    [(h["hotel_id"], h["name"], h["city"], h["star_rating"], h["base_price_cents"]) for h in rows])
    con.execute("insert into raw.load_ledger (source, item, checksum, rows_loaded, rows_rejected) values "
                "('hotels_api', ?, '', ?, 0)", [f"{pages} pages", len(rows)])
    con.execute("commit")
    return {"rows": len(rows), "pages": pages}
