import copy
import json

from elt import governance, lookml_check, reverse_etl
from elt.dag_check import dag_tasks


def test_governance_passes_on_real_project(run):
    assert run["governance"]["problems"] == [] and run["governance"]["marts"] == 8


def test_governance_catches_broken_rules(run):
    m = copy.deepcopy(governance.load_manifest())
    nodes = {n["name"]: n for n in m["nodes"].values() if n["resource_type"] == "model"}
    nodes["fct_bookings"]["config"]["meta"].pop("owner")
    nodes["marketing_audience"]["access"] = "public"
    nodes["city_demand"]["config"]["contract"]["enforced"] = False
    nodes["dim_hotels"]["columns"]["city"]["description"] = ""
    problems = governance.check(m)["problems"]
    assert "fct_bookings: no owner" in problems
    assert "marketing_audience: contains PII but access is public" in problems
    assert "city_demand: contract not enforced" in problems
    assert "dim_hotels.city: no column description" in problems


def test_lookml_matches_models(run, tmp_path):
    m = governance.load_manifest()
    assert lookml_check.check(m) == []
    (tmp_path / "x.view.lkml").write_text("view: x { sql_table_name: analytics.city_demand ;;\n"
                                          " dimension: c { sql: ${TABLE}.town ;; } }")
    assert lookml_check.check(m, tmp_path) == ["x.view.lkml: column town not in analytics.city_demand"]


def test_reverse_etl_plan():
    prev = {"a": reverse_etl._hash({"x": 1}), "b": reverse_etl._hash({"x": 2}), "c": "old"}
    p = reverse_etl.plan({"a": {"x": 1}, "b": {"x": 3}, "d": {"x": 4}}, prev)
    assert (p["insert"], p["update"], p["delete"]) == (["d"], ["b"], ["c"])


def test_sync_sends_only_changes_and_crm_matches_audience(run):
    s1, s2 = run["sync_1"], run["sync_2"]
    assert s1["inserted"] == s1["audience"] and s1["updated"] == s1["deleted"] == 0
    assert s2["inserted"] + s2["updated"] + s2["deleted"] > 0
    assert run["crm_contacts"] == s2["audience"]


def test_dag_order():
    tasks = dag_tasks()
    assert tasks == ["load_events", "load_users", "load_hotels", "source_freshness", "dbt_build",
                     "governance_check", "reverse_etl_sync"]
