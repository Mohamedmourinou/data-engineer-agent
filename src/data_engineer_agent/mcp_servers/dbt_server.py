"""MCP server: explore and operate the dbt project.

dbt is called through its CLI (DBT_BIN) instead of being imported, so it can live in
its own virtualenv: dbt and Airflow pin conflicting dependencies.
"""

from __future__ import annotations

import json
import re
import subprocess
from pathlib import Path

from mcp.server.fastmcp import FastMCP

from data_engineer_agent.config import get_settings

mcp = FastMCP("dbt", log_level="WARNING")

# Node selectors: model names, tags, paths, graph operators (+, @), wildcards.
_SELECTOR_RE = re.compile(r"^[A-Za-z0-9_.:/*+@,-]+$")
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")
_MAX_OUTPUT_CHARS = 6_000


class DbtSelectorError(ValueError):
    pass


def parse_selector(select: str) -> list[str]:
    """Split a dbt selection ("stg_orders+ tag:daily") into safe CLI arguments."""
    parts = select.split()
    if not parts:
        raise DbtSelectorError("Empty selector.")
    for part in parts:
        if part.startswith("-") or not _SELECTOR_RE.match(part):
            raise DbtSelectorError(f"Invalid dbt selector: {part!r}")
    return parts


def _run_dbt(args: list[str]) -> tuple[int, str]:
    settings = get_settings()
    cmd = [
        settings.dbt_bin,
        *args,
        "--project-dir",
        str(settings.dbt_project_dir),
        "--profiles-dir",
        str(settings.dbt_profiles_dir),
        "--no-use-colors",
    ]
    try:
        proc = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=settings.dbt_timeout_s,
            cwd=settings.dbt_project_dir,
            check=False,
        )
    except FileNotFoundError:
        return 127, f"dbt executable not found: {settings.dbt_bin!r}. Set DBT_BIN."
    except subprocess.TimeoutExpired:
        return 124, f"dbt timed out after {settings.dbt_timeout_s}s."
    output = _ANSI_RE.sub("", proc.stdout + proc.stderr)
    return proc.returncode, output


def _tail(text: str, limit: int = _MAX_OUTPUT_CHARS) -> str:
    return text if len(text) <= limit else "...(truncated)...\n" + text[-limit:]


def _json_lines(output: str) -> list[dict]:
    items = []
    for line in output.splitlines():
        line = line.strip()
        if line.startswith("{"):
            try:
                items.append(json.loads(line))
            except json.JSONDecodeError:
                continue
    return items


def _list_models() -> list[dict]:
    code, out = _run_dbt(["ls", "--resource-type", "model", "--output", "json", "--quiet"])
    if code != 0:
        raise RuntimeError(_tail(out))
    return _json_lines(out)


@mcp.tool()
def list_models() -> str:
    """List the dbt models with their path, materialization, schema and upstream models."""
    try:
        models = _list_models()
    except RuntimeError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)
    return json.dumps(
        [
            {
                "name": m["name"],
                "path": m.get("original_file_path"),
                "materialized": m.get("config", {}).get("materialized"),
                "schema": m.get("config", {}).get("schema"),
                "depends_on": [n.split(".")[-1] for n in m.get("depends_on", {}).get("nodes", [])],
            }
            for m in models
        ],
        ensure_ascii=False,
    )


@mcp.tool()
def get_model_sql(model: str) -> str:
    """Return the source SQL (Jinja) of a dbt model.

    Args:
        model: model name, e.g. "fct_orders".
    """
    try:
        models = _list_models()
    except RuntimeError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)
    match = next((m for m in models if m["name"] == model), None)
    if match is None:
        return json.dumps(
            {"error": f"Model {model!r} not found. Call list_models."}, ensure_ascii=False
        )
    project_dir = get_settings().dbt_project_dir.resolve()
    path = (project_dir / match["original_file_path"]).resolve()
    if not path.is_relative_to(project_dir):
        return json.dumps({"error": "Model path is outside the dbt project."}, ensure_ascii=False)
    return json.dumps(
        {"model": model, "path": match["original_file_path"], "sql": path.read_text()},
        ensure_ascii=False,
    )


@mcp.tool()
def preview_model(model: str, limit: int = 10) -> str:
    """Execute a model's query and return its first rows, without building it (dbt show).

    Args:
        model: model name, e.g. "dim_customers".
        limit: number of rows to return (max 100).
    """
    try:
        (name,) = parse_selector(model)
    except (DbtSelectorError, ValueError):
        return json.dumps({"error": f"Invalid model name: {model!r}"}, ensure_ascii=False)
    limit = max(1, min(limit, 100))
    code, out = _run_dbt(
        ["show", "--select", name, "--limit", str(limit), "--output", "json", "--quiet"]
    )
    if code != 0:
        return json.dumps({"error": _tail(out)}, ensure_ascii=False)
    start = out.find("{")
    try:
        return json.dumps(json.loads(out[start:]), ensure_ascii=False)
    except (ValueError, json.JSONDecodeError):
        return json.dumps({"output": _tail(out)}, ensure_ascii=False)


def _summary(command: str, code: int, output: str) -> str:
    done = re.search(r"Done\. (PASS=\d+.*)", output)
    failures = re.findall(r"^.*(?:ERROR|FAIL|WARN)\b.*$", output, re.MULTILINE)
    return json.dumps(
        {
            "command": command,
            "success": code == 0,
            "exit_code": code,
            "summary": done.group(1).strip() if done else None,
            "problems": failures[-20:],
            "log_tail": _tail(output, 2_500),
        },
        ensure_ascii=False,
    )


@mcp.tool()
def run_models(select: str) -> str:
    """Build dbt models in the warehouse (dbt run). Modifies tables: needs human approval.

    Args:
        select: dbt selector, e.g. "fct_orders", "stg_orders+", "marts" or "tag:daily".
    """
    try:
        selector = parse_selector(select)
    except DbtSelectorError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)
    code, out = _run_dbt(["run", "--select", *selector])
    return _summary(f"dbt run --select {select}", code, out)


@mcp.tool()
def test_models(select: str = "*") -> str:
    """Run dbt data tests (unique, not_null, relationships...) and report failures.

    Args:
        select: dbt selector, e.g. "stg_orders" or "*" for every test.
    """
    try:
        selector = parse_selector(select)
    except DbtSelectorError as exc:
        return json.dumps({"error": str(exc)}, ensure_ascii=False)
    code, out = _run_dbt(["test", "--select", *selector])
    return _summary(f"dbt test --select {select}", code, out)


def _load_json(path: Path) -> dict:
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return {}


@mcp.tool()
def get_failed_test_sql(test_name_contains: str) -> str:
    """Return the compiled SQL of dbt tests whose name contains a string (failures first).

    Run this query with the PostgreSQL tools to see the offending rows.

    Args:
        test_name_contains: part of the test name, e.g. "relationships_stg_orders".
    """
    project = Path(get_settings().dbt_project_dir)
    target = project / "target"
    manifest = _load_json(target / "manifest.json")
    if not manifest:
        return json.dumps(
            {"error": "No compiled tests yet: run test_models first."}, ensure_ascii=False
        )
    statuses = {
        r.get("unique_id"): r.get("status")
        for r in _load_json(target / "run_results.json").get("results", [])
    }
    # dbt shortens long test file names with a hash (relationships_stg_orders_96411f….sql):
    # match on the test name stored in the manifest, not on the file name.
    matches = []
    for uid, node in manifest.get("nodes", {}).items():
        if node.get("resource_type") != "test" or test_name_contains not in node.get("name", ""):
            continue
        compiled_path = node.get("compiled_path")
        sql = node.get("compiled_code")
        if compiled_path and (project / compiled_path).exists():
            sql = (project / compiled_path).read_text()
        if sql:
            matches.append({"test": node["name"], "status": statuses.get(uid), "sql": sql})
    if not matches:
        return json.dumps(
            {"error": f"No compiled test matching {test_name_contains!r}."}, ensure_ascii=False
        )
    matches.sort(key=lambda m: m["status"] not in ("fail", "error"))
    return json.dumps(matches[:5], ensure_ascii=False)


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
