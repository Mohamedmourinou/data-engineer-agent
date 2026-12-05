import pytest

from data_engineer_agent.mcp_servers.sql_guard import UnsafeSQLError, validate_read_only_sql


@pytest.mark.parametrize(
    "query",
    [
        "select 1",
        "SELECT * FROM raw.orders;",
        "  with x as (select 1) select * from x  ",
        "explain select * from marts.fct_orders",
        "select 'please delete; thanks' as note",
        'select "update" from t',
        "select $$drop table x$$",
        "-- comment\nselect 1",
        "(select 1) union (select 2)",
    ],
)
def test_accepts_read_only_queries(query):
    assert validate_read_only_sql(query)


def test_strips_trailing_semicolon():
    assert validate_read_only_sql("select 1;  ") == "select 1"


@pytest.mark.parametrize(
    ("query", "message"),
    [
        ("", "Empty"),
        ("-- only a comment", "only contains comments"),
        ("delete from raw.orders", "read-only"),
        ("select 1; drop table raw.orders", "one SQL statement"),
        ("with x as (delete from raw.orders returning *) select * from x", "DELETE"),
        ("explain analyze delete from raw.orders", "ANALYZE"),
        ("select * from t /* unterminated", "Unterminated"),
        ("select 'oops", "Unterminated"),
        ("select pg_sleep(1); commit", "one SQL statement"),
    ],
)
def test_rejects_unsafe_queries(query, message):
    with pytest.raises(UnsafeSQLError, match=message):
        validate_read_only_sql(query)
