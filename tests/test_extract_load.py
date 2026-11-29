import json
import random
import urllib.error

import pytest

from elt import config, extract_load as el
from elt.api_stub import HotelAPI


def test_generator_answer_key_is_consistent(env):
    k = env["key"]
    assert k["valid_unique"] >= 8000 and k["duplicates"] > 0 and k["malformed"] > 0 and k["late"] > 0


def test_events_loaded_and_bad_rows_quarantined(run, env):
    k = env["key"]
    first = run["load_events"]
    assert first["rows_loaded"] == k["valid_unique"] + k["duplicates"]  # raw keeps duplicates; dbt removes them
    assert first["rows_rejected"] == k["malformed"]


def test_rerun_loads_nothing(run):
    assert run["rerun_load"] == {"files": 0, "rows_loaded": 0, "rows_rejected": 0}


def test_users_sync_is_incremental(run):
    assert run["load_users"]["incremental"] is False and run["load_users"]["rows_synced"] == 2000
    assert run["load_users_2"] == {"rows_synced": 500, "cursor": run["load_users_2"]["cursor"], "incremental": True}
    assert run["load_users_2"]["cursor"] > run["load_users"]["cursor"]


def test_hotel_api_retries_after_503_and_reads_every_page(run):
    h = run["load_hotels"]
    assert h["rows"] == 600 and h["pages"] == 6 and h["api_requests"] == 7


def test_client_errors_are_not_retried():
    with HotelAPI([], fail_first=False) as api:
        with pytest.raises(urllib.error.HTTPError) as e:
            el.get_json(api.url + "/hotels?page=x")
        assert e.value.code == 400 and api.requests == 1


def test_reject_reasons_are_recorded(run):
    import duckdb
    con = duckdb.connect(str(config.WAREHOUSE), read_only=True)
    reasons = {r[0] for r in con.execute("select distinct reason from raw.event_errors").fetchall()}
    con.close()
    assert reasons <= {"missing user_id", "invalid event_ts", "negative price"} and reasons
