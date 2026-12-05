import json
from types import SimpleNamespace

import pytest

from data_engineer_agent.mcp_servers import dbt_server
from data_engineer_agent.mcp_servers.dbt_server import DbtSelectorError, parse_selector


@pytest.mark.parametrize(
    ("select", "expected"),
    [
        ("fct_orders", ["fct_orders"]),
        ("stg_orders+ tag:daily", ["stg_orders+", "tag:daily"]),
        ("+dim_customers", ["+dim_customers"]),
        ("models/marts", ["models/marts"]),
        ("@fct_orders", ["@fct_orders"]),
    ],
)
def test_valid_selectors(select, expected):
    assert parse_selector(select) == expected


@pytest.mark.parametrize(
    "select",
    ["", "   ", "--full-refresh", "fct_orders --vars x", "a;rm -rf /", "$(whoami)", "x`id`"],
)
def test_invalid_selectors(select):
    with pytest.raises(DbtSelectorError):
        parse_selector(select)


def _write_dbt_target(project, nodes, results):
    target = project / "target"
    target.mkdir(parents=True, exist_ok=True)
    (target / "manifest.json").write_text(json.dumps({"nodes": nodes}))
    (target / "run_results.json").write_text(json.dumps({"results": results}))


def test_failed_test_sql_matches_hashed_file_names(tmp_path, monkeypatch):
    # dbt shortens long test file names with a hash: the name must come from the manifest.
    compiled = "target/compiled/shop/models/staging/_staging.yml/relationships_stg_orders_9641.sql"
    (tmp_path / compiled).parent.mkdir(parents=True)
    nodes = {
        "test.shop.relationships_stg_orders_customer_id.1": {
            "resource_type": "test",
            "name": "relationships_stg_orders_customer_id__customer_id",
            "compiled_path": compiled,
        },
        "test.shop.not_null_stg_orders_customer_id.2": {
            "resource_type": "test",
            "name": "not_null_stg_orders_customer_id",
            "compiled_code": "select 2",
        },
        "model.shop.stg_orders": {"resource_type": "model", "name": "stg_orders_customer_id"},
    }
    results = [
        {"unique_id": "test.shop.relationships_stg_orders_customer_id.1", "status": "fail"},
        {"unique_id": "test.shop.not_null_stg_orders_customer_id.2", "status": "pass"},
    ]
    _write_dbt_target(tmp_path, nodes, results)
    (tmp_path / compiled).write_text("select 1")
    monkeypatch.setattr(
        dbt_server, "get_settings", lambda: SimpleNamespace(dbt_project_dir=str(tmp_path))
    )

    found = json.loads(dbt_server.get_failed_test_sql("stg_orders_customer_id"))

    assert [(m["test"], m["status"], m["sql"]) for m in found] == [
        ("relationships_stg_orders_customer_id__customer_id", "fail", "select 1"),
        ("not_null_stg_orders_customer_id", "pass", "select 2"),
    ]


def test_failed_test_sql_without_manifest(tmp_path, monkeypatch):
    monkeypatch.setattr(
        dbt_server, "get_settings", lambda: SimpleNamespace(dbt_project_dir=str(tmp_path))
    )
    assert "run test_models first" in dbt_server.get_failed_test_sql("x")
