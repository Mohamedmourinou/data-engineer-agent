"""Integration tests: need `docker compose up -d` (PostgreSQL with sample data)."""

import json

import psycopg
import pytest

from data_engineer_agent.config import get_settings
from data_engineer_agent.mcp_servers import postgres_server


def _postgres_available() -> bool:
    try:
        psycopg.connect(get_settings().postgres_dsn, connect_timeout=2).close()
        return True
    except psycopg.OperationalError:
        return False


pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not _postgres_available(), reason="PostgreSQL is not running"),
]


def test_lists_raw_tables():
    tables = {t["name"] for t in json.loads(postgres_server.list_tables("raw"))}
    assert tables == {"customers", "products", "orders", "order_items"}


def test_runs_a_query_and_truncates():
    result = json.loads(postgres_server.run_query("select id from raw.orders order by id", 5))
    assert result["rows"] == [[1], [2], [3], [4], [5]]
    assert result["truncated"] is True


def test_database_blocks_writes_even_if_guard_is_bypassed(monkeypatch):
    # Simulate a bug in the SQL guard: PostgreSQL's read-only transaction must still refuse.
    monkeypatch.setattr(postgres_server, "validate_read_only_sql", lambda q: q)
    result = json.loads(postgres_server.run_query("delete from raw.orders"))
    assert "read-only transaction" in result["error"]
    count = json.loads(postgres_server.run_query("select count(*) from raw.orders"))
    assert count["rows"][0][0] == 3002


def test_sql_errors_are_returned_to_the_model():
    result = json.loads(postgres_server.run_query("select * from raw.nope"))
    assert "does not exist" in result["error"]
