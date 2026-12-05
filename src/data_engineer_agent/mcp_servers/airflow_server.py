"""MCP server: monitor and operate Airflow DAGs through the REST API."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from mcp.server.fastmcp import Context, FastMCP

from data_engineer_agent.config import get_settings
from data_engineer_agent.mcp_servers.airflow_client import AirflowClient, AirflowError


@dataclass
class AppContext:
    airflow: AirflowClient


@asynccontextmanager
async def lifespan(_server: FastMCP) -> AsyncIterator[AppContext]:
    settings = get_settings()
    client = AirflowClient(
        settings.airflow_url,
        settings.airflow_username,
        settings.airflow_password.get_secret_value(),
    )
    try:
        yield AppContext(airflow=client)
    finally:
        await client.aclose()


mcp = FastMCP("airflow", lifespan=lifespan, log_level="WARNING")


def _client(ctx: Context) -> AirflowClient:
    return ctx.request_context.lifespan_context.airflow


async def _call(coro) -> str:
    try:
        return json.dumps(await coro, default=str, ensure_ascii=False)
    except AirflowError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


@mcp.tool()
async def list_dags(ctx: Context) -> str:
    """List Airflow DAGs with their schedule, tags and paused status."""
    return await _call(_client(ctx).list_dags())


@mcp.tool()
async def list_dag_runs(dag_id: str, ctx: Context, limit: int = 10) -> str:
    """List the most recent runs of a DAG (newest first) with their state.

    Args:
        dag_id: the DAG id, e.g. "dbt_shop_pipeline".
        limit: number of runs to return.
    """
    return await _call(_client(ctx).list_dag_runs(dag_id, limit=max(1, min(limit, 50))))


@mcp.tool()
async def get_dag_run(dag_id: str, run_id: str, ctx: Context) -> str:
    """Get the state of one DAG run and of each of its tasks.

    Args:
        dag_id: the DAG id.
        run_id: the run id returned by list_dag_runs or trigger_dag.
    """
    return await _call(_client(ctx).get_dag_run(dag_id, run_id))


@mcp.tool()
async def get_task_logs(
    dag_id: str, run_id: str, task_id: str, ctx: Context, try_number: int = 1
) -> str:
    """Read the end of a task's log, to understand why it failed.

    Args:
        dag_id: the DAG id.
        run_id: the DAG run id.
        task_id: the task id, e.g. "dbt_test".
        try_number: attempt number (1 for the first try).
    """
    try:
        return await _client(ctx).get_task_logs(dag_id, run_id, task_id, try_number)
    except AirflowError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)


@mcp.tool()
async def trigger_dag(dag_id: str, ctx: Context, conf: dict | None = None) -> str:
    """Start a new DAG run now. Has side effects: needs human approval.

    Args:
        dag_id: the DAG id.
        conf: optional run configuration passed to the DAG.
    """
    return await _call(_client(ctx).trigger_dag(dag_id, conf))


@mcp.tool()
async def set_dag_paused(dag_id: str, paused: bool, ctx: Context) -> str:
    """Pause or unpause a DAG. A paused DAG does not run. Needs human approval.

    Args:
        dag_id: the DAG id.
        paused: true to pause, false to unpause.
    """
    return await _call(_client(ctx).set_paused(dag_id, paused))


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
