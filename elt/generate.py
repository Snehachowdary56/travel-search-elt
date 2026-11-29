"""Generate realistic sample data for three sources, with known problems planted in it.

1. Event logging platform: hourly gzipped JSONL files of app events (search, results_view, deal_click, booking).
   Planted problems: duplicate events (client retries), late events (written to the next hour's file),
   malformed events (missing user, bad timestamp, negative price) and schema drift (a new field mid-week).
2. App database (SQLite): the users table, with updated_at for incremental extraction.
3. Hotel inventory API: served by elt/api_stub.py from the hotels list written here.

All data is made up. The answer key returned by generate_all() is what the tests check against.
"""
from __future__ import annotations

import gzip
import json
import random
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from elt import config

CITIES = ["Toronto", "Vancouver", "Montreal", "Calgary", "New York", "Miami", "Las Vegas", "Cancun", "London", "Paris",
          "Tokyo", "Orlando", "Chicago", "Boston", "Seattle"]
PLATFORMS = ["ios", "android", "web"]


def _ts(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def write_users(path: Path, n: int, rng: random.Random, start: datetime) -> list[str]:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    con = sqlite3.connect(path)
    con.execute("""create table users (user_id text primary key, email text, country text, signup_at text,
                   marketing_opt_in integer, updated_at text)""")
    ids, rows = [], []
    for i in range(n):
        uid = f"u{i:06d}"
        ids.append(uid)
        signup = start - timedelta(days=rng.randint(1, 900))
        rows.append((uid, f"user{i}@example.com", rng.choice(["CA", "CA", "CA", "US", "US", "GB"]), _ts(signup),
                     1 if rng.random() < 0.6 else 0, _ts(signup)))
    con.executemany("insert into users values (?,?,?,?,?,?)", rows)
    con.commit()
    con.close()
    return ids


def update_users(path: Path, user_ids: list[str], when: datetime, rng: random.Random, n: int = 500) -> int:
    """Simulate app activity: some users change their email or marketing consent (picked up incrementally)."""
    con = sqlite3.connect(path)
    picked = rng.sample(user_ids, n)
    for uid in picked:
        con.execute("update users set marketing_opt_in = 1 - marketing_opt_in, updated_at = ? where user_id = ?",
                    (_ts(when), uid))
    con.commit()
    con.close()
    return n


def write_hotels(path: Path, n: int, rng: random.Random) -> list[dict]:
    hotels = []
    for i in range(n):
        city = CITIES[i % len(CITIES)]
        hotels.append({"hotel_id": f"h{i:05d}", "name": f"Hotel {i:05d} {city}", "city": city,
                       "star_rating": rng.choice([2, 3, 3, 4, 4, 5]), "base_price_cents": rng.randint(70, 450) * 100})
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(hotels), encoding="utf-8")
    return hotels


def write_events(landing: Path, user_ids: list[str], hotels: list[dict], start: datetime, days: int,
                 per_day: int, rng: random.Random) -> dict:
    """Write hourly event files. Returns the answer key."""
    by_city: dict[str, list[dict]] = {}
    for h in hotels:
        by_city.setdefault(h["city"], []).append(h)
    key = {"valid_unique": 0, "duplicates": 0, "malformed": 0, "late": 0, "files": 0, "searches": 0, "bookings": 0,
           "booking_revenue_cents": 0}
    hours = days * 24
    buckets: list[list[dict]] = [[] for _ in range(hours + 1)]
    drift_from = days // 2  # app release adds app_version halfway through
    target = days * per_day
    made = 0
    while made < target:
        uid = rng.choice(user_ids)
        session_start = start + timedelta(seconds=rng.randint(0, days * 86400 - 3600))
        sid = uuid.UUID(int=rng.getrandbits(128)).hex
        platform = rng.choice(PLATFORMS)
        day_idx = (session_start - start).days
        city = rng.choice(CITIES)
        t = session_start
        session = []
        for _ in range(rng.choice([1, 1, 2, 3])):
            sq = uuid.UUID(int=rng.getrandbits(128)).hex
            checkin = (t + timedelta(days=rng.randint(3, 120))).date().isoformat()
            session.append(("search", t, {"search_id": sq, "city": city, "checkin": checkin,
                                          "nights": rng.randint(1, 7), "guests": rng.randint(1, 4)}))
            t += timedelta(seconds=rng.randint(1, 20))
            session.append(("results_view", t, {"search_id": sq, "results": rng.randint(5, 60)}))
            for _ in range(rng.choice([0, 0, 1, 1, 2])):
                t += timedelta(seconds=rng.randint(5, 120))
                h = rng.choice(by_city[city])
                price = int(h["base_price_cents"] * rng.uniform(0.7, 1.1))
                session.append(("deal_click", t, {"search_id": sq, "hotel_id": h["hotel_id"], "price_cents": price}))
                if rng.random() < 0.12:
                    t += timedelta(seconds=rng.randint(30, 600))
                    session.append(("booking", t, {"search_id": sq, "hotel_id": h["hotel_id"], "price_cents": price,
                                                   "booking_id": uuid.UUID(int=rng.getrandbits(128)).hex}))
        for etype, ts, props in session:
            hour = int((ts - start).total_seconds() // 3600)
            if hour >= hours:
                continue
            ev = {"event_id": uuid.UUID(int=rng.getrandbits(128)).hex, "event_type": etype, "user_id": uid,
                  "session_id": sid, "platform": platform, "event_ts": _ts(ts), "properties": props}
            if day_idx >= drift_from:
                ev["app_version"] = rng.choice(["5.2.0", "5.2.1"])
            if rng.random() < 0.01 and hour + 1 <= hours:  # arrives late, in the next hour's file
                buckets[hour + 1].append(ev)
                key["late"] += 1
            else:
                buckets[hour].append(ev)
            key["valid_unique"] += 1
            if etype == "search":
                key["searches"] += 1
            elif etype == "booking":
                key["bookings"] += 1
                key["booking_revenue_cents"] += props["price_cents"]
            made += 1
            if rng.random() < 0.005:  # client retry: same event sent twice
                buckets[hour].append(dict(ev))
                key["duplicates"] += 1
    # malformed events: counted separately, never valid
    for _ in range(int(target * 0.001)):
        hour = rng.randrange(hours)
        kind = rng.choice(["no_user", "bad_ts", "negative_price"])
        ev = {"event_id": uuid.UUID(int=rng.getrandbits(128)).hex, "event_type": "deal_click",
              "user_id": rng.choice(user_ids), "session_id": "x", "platform": "web",
              "event_ts": _ts(start + timedelta(hours=hour)), "properties": {"search_id": "x", "hotel_id": "h00000",
                                                                                "price_cents": 1000}}
        if kind == "no_user":
            ev["user_id"] = None
        elif kind == "bad_ts":
            ev["event_ts"] = "not-a-time"
        else:
            ev["properties"]["price_cents"] = -500
        buckets[hour].append(ev)
        key["malformed"] += 1
    for hour, events in enumerate(buckets):
        if not events:
            continue
        stamp = start + timedelta(hours=hour)
        folder = landing / "events" / f"date={stamp.date().isoformat()}"
        folder.mkdir(parents=True, exist_ok=True)
        with gzip.open(folder / f"hour={stamp.hour:02d}.jsonl.gz", "wt", encoding="utf-8") as f:
            for ev in events:
                f.write(json.dumps(ev, separators=(",", ":")) + "\n")
        key["files"] += 1
    return key


def generate_all(days: int | None = None, per_day: int | None = None, n_users: int = 20000) -> dict:
    rng = random.Random(config.SEED)
    days = days or config.DAYS
    per_day = per_day or config.EVENTS_PER_DAY
    start = datetime.fromisoformat(config.START_DATE).replace(tzinfo=timezone.utc)
    users = write_users(config.APP_DB, n_users, rng, start)
    hotels = write_hotels(config.DATA / "hotels.json", 600, rng)
    key = write_events(config.LANDING, users, hotels, start, days, per_day, rng)
    key.update({"users": n_users, "hotels": len(hotels), "days": days})
    (config.DATA / "answer_key.json").write_text(json.dumps(key, indent=2), encoding="utf-8")
    return key


if __name__ == "__main__":
    print(json.dumps(generate_all(), indent=2))
