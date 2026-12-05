"""Small async client for the Airflow 3 REST API (v2) with JWT authentication."""

from __future__ import annotations

from typing import Any
from urllib.parse import quote

import httpx


class AirflowError(RuntimeError):
    pass


def _q(value: str) -> str:
    return quote(value, safe="")


class AirflowClient:
    def __init__(
        self,
        base_url: str,
        username: str,
        password: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout: float = 20.0,
    ) -> None:
        self._username = username
        self._password = password
        self._token: str | None = None
        self._http = httpx.AsyncClient(
            base_url=base_url.rstrip("/"), timeout=timeout, transport=transport
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _login(self) -> str:
        try:
            resp = await self._http.post(
                "/auth/token", json={"username": self._username, "password": self._password}
            )
        except httpx.HTTPError as exc:
            raise AirflowError(
                f"Cannot reach Airflow at {self._http.base_url}: {exc}. "
                "Is `airflow standalone` running?"
            ) from exc
        if resp.status_code >= 400:
            raise AirflowError(
                f"Airflow login failed ({resp.status_code}). "
                "Check AIRFLOW_USERNAME / AIRFLOW_PASSWORD."
            )
        return resp.json()["access_token"]

    async def request(
        self, method: str, path: str, *, headers: dict[str, str] | None = None, **kwargs: Any
    ) -> Any:
        for attempt in range(2):
            if self._token is None:
                self._token = await self._login()
            all_headers = {**(headers or {}), "Authorization": f"Bearer {self._token}"}
            try:
                resp = await self._http.request(method, path, headers=all_headers, **kwargs)
            except httpx.HTTPError as exc:
                raise AirflowError(f"Airflow request failed: {exc}") from exc
            if resp.status_code == 401 and attempt == 0:
                self._token = None  # expired token: log in again once
                continue
            if resp.status_code >= 400:
                try:
                    detail = resp.json().get("detail", resp.text)
                except ValueError:
                    detail = resp.text
                raise AirflowError(f"{method} {path} -> {resp.status_code}: {detail}")
            return resp.json() if resp.content else None
        raise AirflowError("Airflow authentication failed twice.")

    # --- Endpoints ---------------------------------------------------------------------

    async def list_dags(self, limit: int = 100) -> list[dict]:
        data = await self.request("GET", "/api/v2/dags", params={"limit": limit})
        return [
            {
                "dag_id": d["dag_id"],
                "is_paused": d.get("is_paused"),
                "schedule": d.get("timetable_summary"),
                "tags": [t["name"] if isinstance(t, dict) else t for t in d.get("tags", [])],
                "description": d.get("description"),
            }
            for d in data.get("dags", [])
        ]

    async def list_dag_runs(self, dag_id: str, limit: int = 10) -> list[dict]:
        data = await self.request(
            "GET",
            f"/api/v2/dags/{_q(dag_id)}/dagRuns",
            params={"limit": limit, "order_by": "-run_after"},
        )
        return [_run_summary(r) for r in data.get("dag_runs", [])]

    async def trigger_dag(self, dag_id: str, conf: dict | None = None) -> dict:
        # Airflow 3 requires logical_date in the body; null means "no logical date".
        run = await self.request(
            "POST",
            f"/api/v2/dags/{_q(dag_id)}/dagRuns",
            json={"logical_date": None, "conf": conf or {}},
        )
        return _run_summary(run)

    async def set_paused(self, dag_id: str, paused: bool) -> dict:
        dag = await self.request("PATCH", f"/api/v2/dags/{_q(dag_id)}", json={"is_paused": paused})
        return {"dag_id": dag["dag_id"], "is_paused": dag["is_paused"]}

    async def get_dag_run(self, dag_id: str, run_id: str) -> dict:
        run = await self.request("GET", f"/api/v2/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}")
        tasks = await self.request(
            "GET", f"/api/v2/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances"
        )
        summary = _run_summary(run)
        summary["tasks"] = [
            {
                "task_id": t["task_id"],
                "state": t.get("state"),
                "try_number": t.get("try_number"),
                "duration_s": t.get("duration"),
            }
            for t in tasks.get("task_instances", [])
        ]
        return summary

    async def get_task_logs(
        self, dag_id: str, run_id: str, task_id: str, try_number: int = 1, tail: int = 80
    ) -> str:
        data = await self.request(
            "GET",
            f"/api/v2/dags/{_q(dag_id)}/dagRuns/{_q(run_id)}/taskInstances/{_q(task_id)}"
            f"/logs/{try_number}",
            params={"full_content": "true"},
            headers={"Accept": "application/json"},
        )
        lines = _log_lines(data)
        return "\n".join(lines[-tail:])


def _run_summary(run: dict) -> dict:
    return {
        "dag_id": run.get("dag_id"),
        "run_id": run.get("dag_run_id"),
        "state": run.get("state"),
        "run_type": run.get("run_type"),
        "start_date": run.get("start_date"),
        "end_date": run.get("end_date"),
        "conf": run.get("conf"),
    }


def _log_lines(data: Any) -> list[str]:
    """Flatten Airflow 3 structured logs (list of dicts or strings) into text lines."""
    content = data.get("content", data) if isinstance(data, dict) else data
    if isinstance(content, str):
        return content.splitlines()
    lines: list[str] = []
    for item in content or []:
        if isinstance(item, dict):
            ts = item.get("timestamp", "")
            level = item.get("level", "")
            event = item.get("event", "")
            lines.append(" ".join(str(p) for p in (ts, level, event) if p))
        else:
            lines.append(str(item))
    return lines
