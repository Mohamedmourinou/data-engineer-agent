"""MCP server: read-only access to the PostgreSQL warehouse."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import psycopg
from mcp.server.fastmcp import FastMCP
from psycopg import sql

from data_engineer_agent.config import get_settings
from data_engineer_agent.mcp_servers.sql_guard import UnsafeSQLError, validate_read_only_sql

mcp = FastMCP("postgres", log_level="WARNING")

_SYSTEM_SCHEMAS = ("pg_catalog", "information_schema", "pg_toast")


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _connect() -> psycopg.Connection:
    settings = get_settings()
    conn = psycopg.connect(settings.postgres_dsn, connect_timeout=5)
    # Every query runs in a READ ONLY transaction: PostgreSQL rejects any write,
    # whatever the SQL guard let through.
    conn.read_only = True
    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SET statement_timeout = {}").format(sql.Literal(settings.sql_timeout_ms))
        )
    return conn


def _fetch(query: str | sql.Composed, params: tuple = ()) -> tuple[list[str], list[tuple]]:
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(query, params)
        columns = [d.name for d in cur.description or []]
        return columns, cur.fetchall()


@mcp.tool()
def list_schemas() -> str:
    """List the database schemas with how many tables and views each one contains."""
    columns, rows = _fetch(
        """
        SELECT table_schema AS schema,
               count(*) FILTER (WHERE table_type = 'BASE TABLE') AS tables,
               count(*) FILTER (WHERE table_type = 'VIEW') AS views
        FROM information_schema.tables
        WHERE table_schema <> ALL(%s)
        GROUP BY table_schema
        ORDER BY table_schema
        """,
        (list(_SYSTEM_SCHEMAS),),
    )
    return json.dumps([dict(zip(columns, r, strict=True)) for r in rows], ensure_ascii=False)


@mcp.tool()
def list_tables(schema: str) -> str:
    """List the tables and views of a schema with their approximate row counts.

    Args:
        schema: schema name, e.g. "raw", "staging" or "marts".
    """
    columns, rows = _fetch(
        """
        SELECT t.table_name AS name,
               t.table_type AS type,
               c.reltuples::bigint AS approx_rows
        FROM information_schema.tables AS t
        LEFT JOIN pg_namespace AS n ON n.nspname = t.table_schema
        LEFT JOIN pg_class AS c ON c.relname = t.table_name AND c.relnamespace = n.oid
        WHERE t.table_schema = %s
        ORDER BY t.table_name
        """,
        (schema,),
    )
    if not rows:
        return json.dumps(
            {"error": f"Schema '{schema}' not found or empty. Call list_schemas."},
            ensure_ascii=False,
        )
    return json.dumps([dict(zip(columns, r, strict=True)) for r in rows], ensure_ascii=False)


@mcp.tool()
def describe_table(schema: str, table: str) -> str:
    """Show the columns of a table or view (name, type, nullable) and its primary key.

    Args:
        schema: schema name, e.g. "raw".
        table: table or view name, e.g. "orders".
    """
    columns, rows = _fetch(
        """
        SELECT c.column_name AS column,
               c.data_type AS type,
               c.is_nullable = 'YES' AS nullable,
               EXISTS (
                   SELECT 1
                   FROM information_schema.table_constraints AS tc
                   JOIN information_schema.key_column_usage AS k
                     ON k.constraint_name = tc.constraint_name
                    AND k.table_schema = tc.table_schema
                   WHERE tc.constraint_type = 'PRIMARY KEY'
                     AND tc.table_schema = c.table_schema
                     AND tc.table_name = c.table_name
                     AND k.column_name = c.column_name
               ) AS primary_key
        FROM information_schema.columns AS c
        WHERE c.table_schema = %s AND c.table_name = %s
        ORDER BY c.ordinal_position
        """,
        (schema, table),
    )
    if not rows:
        return json.dumps(
            {"error": f"Table '{schema}.{table}' not found. Call list_tables."}, ensure_ascii=False
        )
    return json.dumps([dict(zip(columns, r, strict=True)) for r in rows], ensure_ascii=False)


@mcp.tool()
def run_query(query: str, max_rows: int = 50) -> str:
    """Run ONE read-only SQL query (SELECT / WITH / EXPLAIN) on PostgreSQL.

    Always qualify tables with their schema (e.g. raw.orders, marts.fct_orders).
    Prefer aggregations over fetching many raw rows.

    Args:
        query: a single read-only SQL statement.
        max_rows: maximum number of rows returned (capped by the server).
    """
    settings = get_settings()
    try:
        safe_query = validate_read_only_sql(query)
    except UnsafeSQLError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)

    limit = max(1, min(max_rows, settings.sql_max_rows))
    try:
        with _connect() as conn, conn.cursor() as cur:
            cur.execute(safe_query)
            if cur.description is None:
                return json.dumps({"columns": [], "rows": [], "row_count": 0}, ensure_ascii=False)
            columns = [d.name for d in cur.description]
            rows = cur.fetchmany(limit + 1)
    except psycopg.Error as exc:
        message = (exc.diag.message_primary if exc.diag else None) or str(exc)
        hint = exc.diag.message_hint if exc.diag else None
        return json.dumps({"error": message, "hint": hint}, ensure_ascii=False)

    truncated = len(rows) > limit
    rows = rows[:limit]
    return json.dumps(
        {
            "columns": columns,
            "rows": [list(r) for r in rows],
            "row_count": len(rows),
            "truncated": truncated,
        },
        default=_json_default,
        ensure_ascii=False,
    )


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
