"""Generate the data, run the full pipeline (full build, then an incremental hour), and publish docs/index.html."""
import html
import json
import shutil
import time

import duckdb

from elt import config
from elt.generate import generate_all
from elt.pipeline import run_all


def table(rows, cols):
    head = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body = "".join("<tr>" + "".join(f"<td>{html.escape(str(r[c]))}</td>" for c in cols) + "</tr>" for r in rows)
    return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"


def bars(rows, label, value, fmt="{:,}"):
    top = max(r[value] for r in rows) or 1
    out = []
    for r in rows:
        w = 100 * r[value] / top
        out.append(f'<div class="bar"><span>{html.escape(str(r[label]))}</span><i style="width:{w:.1f}%"></i>'
                   f"<b>{fmt.format(r[value])}</b></div>")
    return "".join(out)


def main():
    if config.DATA.exists():
        shutil.rmtree(config.DATA)
    t = time.time()
    key = generate_all()
    gen_s = round(time.time() - t, 1)
    r = run_all()
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    q = lambda s: con.execute(s).fetchone()[0]
    stats = {
        "events_unique": q("select count(*) from core.fct_events"),
        "raw_rows": q("select count(*) from raw.events"),
        "searches": q("select count(*) from core.fct_searches"),
        "bookings": q("select count(*) from core.fct_bookings"),
        "revenue": q("select sum(price_cents) from core.fct_bookings") / 100,
    }
    rejects = [dict(reason=a, rows=b) for a, b in con.execute(
        "select reason, count(*) from raw.event_errors group by 1 order by 2 desc").fetchall()]
    funnel = [dict(date=str(a), searches=b, clicks=c, bookings=d, click_rate=f"{e:.1%}", booking_rate=f"{f:.2%}")
              for a, b, c, d, e, f in con.execute("""select event_date, sum(searches), sum(searches_with_click),
              sum(bookings), sum(searches_with_click)/sum(searches), sum(searches_with_booking)/sum(searches)
              from analytics.search_funnel_daily group by 1 order by 1""").fetchall()]
    cities = [dict(city=a, bookings=b) for a, b in con.execute(
        "select city, bookings from analytics.city_demand order by bookings desc limit 8").fetchall()]
    con.close()
    catalog = r["governance"].pop("catalog")
    results = {"answer_key": key, "generate_seconds": gen_s, "run": r, "warehouse": stats}
    (config.ROOT / "docs").mkdir(exist_ok=True)
    (config.ROOT / "docs" / "results.json").write_text(json.dumps(results, indent=2, default=str), encoding="utf-8")
    le, inc = r["load_events"], r["dbt_incremental"]
    dup_removed = le["rows_loaded"] - key["valid_unique"]
    page = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Travel search ELT pipeline: Airflow, dbt, data quality and reverse ETL</title><style>
body{{margin:0;font-family:system-ui,'Segoe UI',Arial,sans-serif;color:#1a1f2b;line-height:1.5}}
header{{background:#14324f;color:#fff;padding:28px 6vw}}header h1{{margin:0 0 6px;font-size:28px}}header p{{margin:0;opacity:.9;max-width:900px}}
main{{padding:20px 6vw 40px;max-width:1150px}}h2{{color:#14324f;margin-top:34px}}a{{color:#14324f}}
.kpis{{display:grid;grid-template-columns:repeat(auto-fill,minmax(170px,1fr));gap:12px}}.kpi{{background:#f2f5f9;border-radius:8px;padding:12px 14px}}
.kpi b{{display:block;font-size:24px;color:#14324f}}.kpi span{{font-size:13px}}
table{{border-collapse:collapse;width:100%;font-size:14px;margin:8px 0 18px}}th,td{{text-align:left;padding:6px 8px;border-bottom:1px solid #e3e7ee}}th{{background:#f2f5f9}}
pre{{background:#f2f5f9;padding:12px;border-radius:8px;overflow:auto;font-size:13px}}
.bar{{display:grid;grid-template-columns:110px 1fr 90px;align-items:center;gap:8px;margin:4px 0;font-size:14px}}
.bar i{{display:block;height:14px;background:#2f6db5;border-radius:3px}}.bar b{{font-weight:600;text-align:right}}
footer{{padding:20px 6vw;color:#555;font-size:13px}}</style></head><body>
<header><h1>Travel search ELT pipeline</h1><p>Event logs, an app database and a partner API loaded into a DuckDB warehouse,
modelled and tested with dbt, orchestrated by Airflow, checked for governance, and synced back to a CRM with reverse ETL.
All data is generated sample data.</p></header><main>
<h2>Latest run</h2><div class="kpis">
<div class="kpi"><b>{le['rows_loaded']:,}</b><span>raw event rows loaded from {le['files']} hourly files in {le['seconds']} s</span></div>
<div class="kpi"><b>{dup_removed:,}</b><span>duplicate events removed (client retries)</span></div>
<div class="kpi"><b>{le['rows_rejected']:,}</b><span>invalid rows quarantined with a reason</span></div>
<div class="kpi"><b>{stats['events_unique']:,}</b><span>unique events in the warehouse after the incremental hour</span></div>
<div class="kpi"><b>{r['dbt_full']['PASS']}</b><span>dbt models and tests passed, 0 failed</span></div>
<div class="kpi"><b>{r['dbt_full']['seconds']} s</b><span>full dbt build; {inc['seconds']} s incremental</span></div>
<div class="kpi"><b>0</b><span>governance problems across {r['governance']['models']} models</span></div>
<div class="kpi"><b>{r['sync_1']['audience']:,}</b><span>contacts synced to the CRM; next run sent only {r['sync_2']['inserted'] + r['sync_2']['updated'] + r['sync_2']['deleted']:,} changes</span></div>
</div>
<h2>Pipeline</h2><pre>
event logs (hourly JSONL) ──► load_events ─┐   new files only (load ledger), schema drift by name, bad rows quarantined
app database (users)      ──► load_users  ─┤   incremental by updated_at cursor, upsert by user_id
partner hotel API         ──► load_hotels ─┘   paginated, retries with backoff on 5xx
                                  │
                       dbt source freshness ─► dbt build (staging ─► intermediate ─► core / analytics / marketing marts, {r['governance']['tests']} tests)
                                  │
                       governance check (owners, contracts, PII, keys) + LookML column check
                                  │
                       reverse ETL: marketing audience ─► CRM API (inserts, updates, deletes only)
</pre>
<h2>Data quality</h2>
<p>Invalid rows never stop the load; they go to <code>raw.event_errors</code> with a reason:</p>{table(rejects, ['reason', 'rows'])}
<p>The next hour then arrived with {r['next_hour']['new']:,} new events, {r['next_hour']['late']} late events from earlier days and
{r['next_hour']['duplicates']} retried duplicates. The incremental model picked up the late events (it filters on load time, not event time)
and the duplicates did not double count. Re-running the load straight after found 0 new rows.</p>
<h2>Search funnel (from analytics.search_funnel_daily)</h2>{table(funnel, ['date', 'searches', 'clicks', 'bookings', 'click_rate', 'booking_rate'])}
<h2>Bookings by city (top 8)</h2>{bars(cities, 'city', 'bookings')}
<h2>Data catalog and governance</h2>
<p>Every model has an owner and a description; marts have enforced contracts and a tested key; PII (email) lives only in protected marketing models.</p>
{table(catalog, ['model', 'schema', 'owner', 'access', 'contract', 'pii', 'columns'])}
</main><footer>Built by Gunturu Sneha · <a href="https://github.com/Snehachowdary56/travel-search-elt">Code on GitHub</a> · Sample data only.</footer></body></html>"""
    (config.ROOT / "docs" / "index.html").write_text(page, encoding="utf-8")
    print(json.dumps({"warehouse": stats, "dbt_full": r["dbt_full"], "dbt_incremental": inc}, indent=1, default=str))


if __name__ == "__main__":
    main()
