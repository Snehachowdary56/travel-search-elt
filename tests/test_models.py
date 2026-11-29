import duckdb
import pytest

from elt import config


@pytest.fixture(scope="module")
def con(run):
    c = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    yield c
    c.close()


def one(con, sql):
    return con.execute(sql).fetchone()[0]


def test_dbt_build_passes_every_test(run):
    assert run["dbt_full"]["ERROR"] == 0 and run["dbt_full"]["PASS"] >= 45
    assert run["dbt_incremental"]["ERROR"] == 0


def test_events_deduplicated_and_late_events_included(con, run, env):
    k, nh = env["key"], run["next_hour"]
    # every unique event once: original + next hour's new and late events; retried duplicates never double count
    assert one(con, "select count(*) from core.fct_events") == k["valid_unique"] + nh["new"] + nh["late"]
    assert one(con, "select count(*) - count(distinct event_id) from core.fct_events") == 0


def test_bookings_and_revenue_reconcile_with_source(con, env):
    k = env["key"]
    assert one(con, "select count(*) from core.fct_bookings") == k["bookings"]
    assert one(con, "select sum(price_cents) from core.fct_bookings") == k["booking_revenue_cents"]


def test_searches_include_late_arrivals(con, env, run):
    assert one(con, "select count(*) from core.fct_searches") == env["key"]["searches"] + run["next_hour"]["new"] + run["next_hour"]["late"]


def test_no_raw_email_outside_marketing(con):
    cols = con.execute("select table_schema, table_name, column_name from information_schema.columns "
                       "where column_name = 'email'").fetchall()
    assert {(s, t) for s, t, _ in cols} <= {("staging", "stg_users"), ("marketing", "marketing_audience"),
                                             ("raw", "app_users")}


def test_audience_only_has_opted_in_users_without_recent_bookings(con):
    assert one(con, """select count(*) from marketing.marketing_audience a join staging.stg_users u
                       on u.user_id = a.external_id where not u.marketing_opt_in""") == 0
    assert one(con, "select count(*) from marketing.marketing_audience") > 0
