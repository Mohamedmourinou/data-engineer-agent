"""AirflowClient against a fake Airflow REST API (httpx.MockTransport)."""

import json

import httpx
import pytest

from data_engineer_agent.mcp_servers.airflow_client import AirflowClient, AirflowError


def make_client(handler) -> AirflowClient:
    return AirflowClient(
        "http://airflow.test", "admin", "secret", transport=httpx.MockTransport(handler)
    )


async def test_logs_in_and_lists_dags():
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path, request.headers.get("authorization")))
        if request.url.path == "/auth/token":
            assert json.loads(request.content) == {"username": "admin", "password": "secret"}
            return httpx.Response(201, json={"access_token": "tok"})
        return httpx.Response(
            200,
            json={
                "dags": [
                    {
                        "dag_id": "dbt_shop_pipeline",
                        "is_paused": False,
                        "timetable_summary": "@daily",
                        "tags": [{"name": "dbt"}],
                        "description": "Build and test",
                    }
                ],
                "total_entries": 1,
            },
        )

    client = make_client(handler)
    dags = await client.list_dags()

    assert dags == [
        {
            "dag_id": "dbt_shop_pipeline",
            "is_paused": False,
            "schedule": "@daily",
            "tags": ["dbt"],
            "description": "Build and test",
        }
    ]
    assert seen[1] == ("GET", "/api/v2/dags", "Bearer tok")
    await client.aclose()


async def test_trigger_sends_null_logical_date():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/token":
            return httpx.Response(201, json={"access_token": "tok"})
        assert request.method == "POST"
        assert request.url.path == "/api/v2/dags/dbt_shop_pipeline/dagRuns"
        assert json.loads(request.content) == {"logical_date": None, "conf": {"full": True}}
        return httpx.Response(
            200,
            json={"dag_id": "dbt_shop_pipeline", "dag_run_id": "manual__1", "state": "queued"},
        )

    client = make_client(handler)
    run = await client.trigger_dag("dbt_shop_pipeline", {"full": True})
    assert run["run_id"] == "manual__1"
    assert run["state"] == "queued"


async def test_relogs_once_when_token_expires():
    tokens = iter(["old", "new"])

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/token":
            return httpx.Response(201, json={"access_token": next(tokens)})
        if request.headers["authorization"] == "Bearer old":
            return httpx.Response(401, json={"detail": "expired"})
        return httpx.Response(200, json={"dags": []})

    assert await make_client(handler).list_dags() == []


async def test_structured_logs_are_flattened():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/token":
            return httpx.Response(201, json={"access_token": "tok"})
        assert request.url.params["full_content"] == "true"
        return httpx.Response(
            200,
            json={
                "content": [
                    {"timestamp": "T1", "level": "info", "event": "Running dbt test"},
                    {"timestamp": "T2", "level": "error", "event": "FAIL 1 relationships"},
                    "plain line",
                ]
            },
        )

    logs = await make_client(handler).get_task_logs("d", "r", "dbt_test")
    assert logs.splitlines() == [
        "T1 info Running dbt test",
        "T2 error FAIL 1 relationships",
        "plain line",
    ]


async def test_errors_are_readable():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/auth/token":
            return httpx.Response(201, json={"access_token": "tok"})
        return httpx.Response(404, json={"detail": "DAG not found"})

    with pytest.raises(AirflowError, match="404: DAG not found"):
        await make_client(handler).get_dag_run("missing", "r1")


async def test_unreachable_airflow_explains_what_to_do():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused")

    with pytest.raises(AirflowError, match="airflow standalone"):
        await make_client(handler).list_dags()
