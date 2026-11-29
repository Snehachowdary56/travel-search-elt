# Travel search ELT pipeline: Airflow, dbt, data quality, governance and reverse ETL

![CI](https://github.com/Snehachowdary56/travel-search-elt/actions/workflows/ci.yml/badge.svg)

**Live report:** https://snehachowdary56.github.io/travel-search-elt/

An ELT pipeline for a travel deals app: app events, the users table and a partner hotel API are loaded into a
warehouse, modelled and tested with **dbt**, orchestrated by **Airflow**, checked against governance rules, and the
marketing audience is synced back to a CRM (**reverse ETL**, the job Hightouch does). The warehouse is **DuckDB** so
everything runs locally and in CI; the same dbt models are written to move to Snowflake by switching the dbt target.
All data is generated sample data with known problems planted in it, so every result can be checked.

```
event logs (hourly JSONL) ─► load_events   new files only (load ledger), schema drift by name, bad rows quarantined
app database (SQLite)     ─► load_users    incremental by updated_at cursor, upsert by user_id (Fivetran-style)
partner hotel API         ─► load_hotels   paginated REST, retries with backoff on 5xx, no retry on 4xx
             │
     dbt source freshness ─► dbt build: staging ─► intermediate ─► core / analytics / marketing marts
             │
     governance check (owners, contracts, PII, tested keys) + LookML column check
             │
     reverse ETL: marketing_audience ─► CRM API (only inserts, updates and deletes are sent)
```

## Results (7 days of events, `python report.py`)

| | |
|---|---|
| Raw event rows loaded | **1,055,300** from 169 hourly files in 12 s |
| Duplicates removed (client retries) | **5,294**, deduplicated on `event_id` in dbt |
| Invalid rows quarantined | **1,050** (359 missing user, 353 negative price, 338 bad timestamp), load never fails |
| Unique events after the incremental hour | **1,070,306** = 1,050,006 + 20,000 new + 300 late; 50 retried duplicates not double counted |
| Reconciliation | 34,930 bookings and $7,936,042.94 revenue match the generator's answer key exactly |
| dbt | 12 models, 35 data tests, **47 passed, 0 failed**; full build 12.2 s, incremental 9.9 s |
| Governance | 0 problems across 12 models; the checks catch a missing owner, public PII, an unenforced contract, a missing column description |
| Reverse ETL | 5,769 contacts synced in 12 batches; the next run sent only the 4,765 rows that changed |
| Tests | 19 pytest tests plus `airflow dags test` end to end in CI |

## What each part does

**Extract and load (`elt/extract_load.py`)**
- *Event logs:* only files not yet in the load ledger are read, so reruns are safe. Files from before and after an app
  release (a new `app_version` field) load together by column name. Rows with a missing user, a bad timestamp or a
  negative price go to `raw.event_errors` with the reason, and the rest still load.
- *App database:* only rows with `updated_at` after the saved cursor are copied, then upserted by `user_id`.
- *Partner API:* follows `next_page` until done; a 503 is retried with exponential backoff, a 400 fails at once.

**Transform (`transform/`, dbt)**
- `staging`: types cast, JSON properties unpacked, duplicates removed with `qualify row_number()`.
- `core`: `fct_events` (**incremental** on load time, so late events still land), `fct_searches`, `fct_bookings`,
  `dim_users` (email hashed), `dim_hotels`.
- `analytics`: `search_funnel_daily` and `city_demand` for the Looker dashboard (LookML views in `lookml/`).
- `marketing`: `marketing_audience`, opted-in users who searched in the last 3 days without booking.
- Tests: `unique`, `not_null`, `relationships`, `accepted_values`, custom `non_negative` and `unique_combination`, plus
  singular tests (every booking follows a click; funnel never widens; revenue reconciles across 3 models; no email
  column in core or analytics). Source freshness is checked before every build.

**Governance (`elt/governance.py`)**: run on dbt's manifest after each build. Every model needs an owner and a
description; marts need enforced contracts, column descriptions and a tested key; PII columns only in models marked
`contains_pii`, never `public`; exposures only on marts. `elt/lookml_check.py` fails CI if a Looker view reads a
column that no longer exists.

**Reverse ETL (`elt/reverse_etl.py`)**: hashes each audience row, compares with the last successful sync, and sends
only inserts, updates and deletes in batches of 500. The snapshot is saved only after every batch succeeds.

**Orchestration (`dags/travel_search_elt.py`)**: hourly Airflow DAG, retries on load tasks, no retries on governance.

## Run it

```bash
pip install "apache-airflow==3.1.3" --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.1.3/constraints-3.13.txt
pip install -r requirements.txt
pytest -q                 # 19 tests on a 2-day dataset
python report.py          # 7 days, ~1M events, writes docs/index.html and docs/results.json
```
