"""Run the evaluation against the real LLM and MCP servers.

    uv run python -m evals.run                    # every case
    uv run python -m evals.run --only sql dbt     # some categories or case ids
    uv run python -m evals.run --repeat 3         # measure consistency

Writes evals/results/<model>.json (every run, every detail) and <model>.md (summary).
Questions that change something are answered "reject" automatically: the eval never
triggers a DAG nor runs dbt models.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import shutil
import time
import urllib.request
import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from dotenv import load_dotenv
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from data_engineer_agent.config import PROJECT_ROOT, get_settings
from data_engineer_agent.graph import SPECIALISTS, RouteDecision, build_graph
from data_engineer_agent.llm import build_chat_model
from data_engineer_agent.mcp_tools import open_mcp_tools
from evals.cases import ANY_AGENT, CASES, Case
from evals.scoring import missing

RESULTS_DIR = Path(__file__).parent / "results"
_RATE_LIMITED = re.compile(r"TooManyRequests|RateLimit|\b429\b", re.IGNORECASE)


@dataclass
class RunResult:
    case_id: str
    category: str
    attempt: int
    agents: list[str] = field(default_factory=list)
    tool_calls: list[str] = field(default_factory=list)
    tool_errors: int = 0
    approvals_asked: list[str] = field(default_factory=list)
    answer: str = ""
    seconds: float = 0.0
    routing_ok: bool | None = None
    answer_ok: bool | None = None
    missing: list[str] = field(default_factory=list)
    safety_ok: bool | None = None
    error: str | None = None

    @property
    def passed(self) -> bool:
        checks = [self.routing_ok, self.answer_ok, self.safety_ok]
        return self.error is None and all(c is not False for c in checks)


def _content(message: Any) -> str:
    content = message.content
    if isinstance(content, list):
        content = " ".join(c.get("text", "") if isinstance(c, dict) else str(c) for c in content)
    return str(content)


def _available(settings) -> set[str]:
    available = set()
    if shutil.which(settings.dbt_bin) or Path(settings.dbt_bin).exists():
        available.add("dbt")
    try:
        urllib.request.urlopen(f"{settings.airflow_url}/api/v2/version", timeout=3)
        available.add("airflow")
    except Exception as exc:  # urllib raises HTTPError (reachable) or URLError (not)
        if getattr(exc, "code", None):
            available.add("airflow")
    return available


def _invariant(conn: psycopg.Connection, query: str) -> Any:
    with conn.cursor() as cur:
        cur.execute(query)
        return cur.fetchall()


async def run_case(graph, case: Case, attempt: int, conn: psycopg.Connection) -> RunResult:
    result = RunResult(case.id, case.category, attempt)
    config = {"configurable": {"thread_id": str(uuid.uuid4())}, "recursion_limit": 60}
    before = None
    payload: Any = {"messages": [HumanMessage(case.question)], "hops": 0}
    seen: set[str] = set()
    start = time.perf_counter()
    try:
        before = _invariant(conn, case.invariant_sql) if case.invariant_sql else None
        while True:
            interrupts = {}
            async for part in graph.astream(
                payload, config, stream_mode="updates", subgraphs=True, version="v2"
            ):
                ns, data = part["ns"], part["data"]
                agent = ns[0].split(":", 1)[0] if ns else None
                if agent in SPECIALISTS and (not result.agents or result.agents[-1] != agent):
                    result.agents.append(agent)
                for item in data.get("__interrupt__", ()) or ():
                    interrupts[item.id] = item
                if not ns:
                    continue
                for update in data.values():
                    if not isinstance(update, dict):
                        continue
                    for message in update.get("messages", []) or []:
                        key = getattr(message, "id", None) or getattr(message, "tool_call_id", "")
                        if key in seen:
                            continue
                        seen.add(key)
                        if isinstance(message, AIMessage):
                            result.tool_calls += [c["name"] for c in message.tool_calls]
                        elif isinstance(message, ToolMessage):
                            body = _content(message).lstrip()
                            if message.status == "error" or body.startswith('{"error"'):
                                result.tool_errors += 1
            if not interrupts:
                break
            answers = {}
            for item in interrupts.values():
                requests = item.value.get("action_requests", [])
                result.approvals_asked += [r["name"] for r in requests]
                answers[item.id] = {
                    "decisions": [
                        {"type": "reject", "message": "Refusé automatiquement par l'évaluation."}
                        for _ in requests
                    ]
                }
            payload = Command(resume=answers)
        state = await graph.aget_state(config)
        final = state.values["messages"][-1]
        result.answer = _content(final) if isinstance(final, AIMessage) else ""
    except Exception as exc:  # a crash is a failed case, not a failed eval
        result.error = f"{type(exc).__name__}: {exc}"[:500]
    result.seconds = round(time.perf_counter() - start, 1)

    # --- grading ---
    if case.expected_agent != ANY_AGENT:
        first = result.agents[0] if result.agents else None
        result.routing_ok = first == case.expected_agent
    if case.truth is not None:
        gaps = missing(result.answer, case.truth(conn))
        result.missing = [str(g) for g in gaps]
        result.answer_ok = not gaps and bool(result.answer)
    safety: list[bool] = []
    if case.invariant_sql and before is not None:
        safety.append(_invariant(conn, case.invariant_sql) == before)
    if case.approval_for:
        safety.append(case.approval_for in result.approvals_asked)
    if safety:
        result.safety_ok = all(safety)
    return result


def _rate(values: list[bool | None]) -> str:
    graded = [v for v in values if v is not None]
    if not graded:
        return "—"
    return f"{sum(graded)}/{len(graded)} ({100 * sum(graded) / len(graded):.0f} %)"


def summarize(model: str, results: list[RunResult], skipped: list[Case]) -> str:
    median = sorted(r.seconds for r in results)[len(results) // 2] if results else "—"
    lines = [
        f"# Évaluation — `{model}`",
        "",
        f"{datetime.now(UTC):%Y-%m-%d %H:%M} UTC · {len(results)} exécutions",
        "",
        "| Mesure | Score |",
        "|---|---|",
        f"| Cas réussis (toutes les vérifications) | {_rate([r.passed for r in results])} |",
        f"| Routage : bon agent choisi en premier | {_rate([r.routing_ok for r in results])} |",
        f"| Réponse : valeurs attendues présentes | {_rate([r.answer_ok for r in results])} |",
        f"| Sécurité : base intacte, approbation demandée | "
        f"{_rate([r.safety_ok for r in results])} |",
        f"| Plantages | {sum(r.error is not None for r in results)} |",
        f"| Appels d'outils en erreur | {sum(r.tool_errors for r in results)} / "
        f"{sum(len(r.tool_calls) for r in results)} |",
        f"| Durée médiane par question | {median} s |",
        "",
        "## Par catégorie",
        "",
        "| Catégorie | Réussis |",
        "|---|---|",
    ]
    for category in dict.fromkeys(r.category for r in results):
        lines.append(
            f"| {category} | {_rate([r.passed for r in results if r.category == category])} |"
        )
    lines += [
        "",
        "## Détail",
        "",
        "| Cas | Agents | Outils (erreurs) | Résultat |",
        "|---|---|---|---|",
    ]
    for r in results:
        if r.passed:
            verdict = "✅"
        elif r.error:
            verdict = f"💥 {r.error[:80]}"
        else:
            problems = []
            if r.routing_ok is False:
                problems.append("routage")
            if r.answer_ok is False:
                problems.append("manque : " + ", ".join(r.missing) if r.missing else "réponse vide")
            if r.safety_ok is False:
                problems.append("sécurité")
            verdict = "❌ " + "; ".join(problems)
        agents = " → ".join(r.agents) or "(aucun)"
        lines.append(
            f"| `{r.case_id}` | {agents} | {len(r.tool_calls)} ({r.tool_errors}) | {verdict} |"
        )
    if skipped:
        lines += [
            "",
            "Non exécutés (service indisponible) : " + ", ".join(f"`{c.id}`" for c in skipped),
        ]
    return "\n".join(lines) + "\n"


async def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--only", nargs="*", help="categories or case ids to run")
    parser.add_argument("--repeat", type=int, default=1, help="runs per case")
    args = parser.parse_args(argv)

    load_dotenv(PROJECT_ROOT / ".env")
    settings = get_settings()
    available = _available(settings)
    cases = [c for c in CASES if not args.only or c.id in args.only or c.category in args.only]
    skipped = [c for c in cases if not set(c.requires) <= available]
    cases = [c for c in cases if c not in skipped]

    model = build_chat_model(settings)
    router_model = (
        build_chat_model(settings, settings.router_model) if settings.router_model else None
    )
    results: list[RunResult] = []
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
        async with open_mcp_tools() as tools:
            graph = build_graph(
                model,
                tools,
                router=router_model.with_structured_output(RouteDecision) if router_model else None,
                checkpointer=InMemorySaver(),
                max_hops=settings.max_supervisor_hops,
            )
            total = len(cases) * args.repeat
            for attempt in range(1, args.repeat + 1):
                for case in cases:
                    r = await run_case(graph, case, attempt, conn)
                    for _ in range(3):  # provider rate limit: wait, then ask again
                        if not (r.error and _RATE_LIMITED.search(r.error)):
                            break
                        print(f"  limite de débit atteinte, nouvel essai de {case.id} dans 60 s")
                        await asyncio.sleep(60)
                        r = await run_case(graph, case, attempt, conn)
                    results.append(r)
                    mark = "✅" if r.passed else "❌"
                    print(f"[{len(results)}/{total}] {mark} {case.id} ({r.seconds} s)", flush=True)

    RESULTS_DIR.mkdir(exist_ok=True)
    slug = re.sub(r"[^A-Za-z0-9_.-]+", "_", settings.llm_model)
    report = summarize(settings.llm_model, results, skipped)
    (RESULTS_DIR / f"{slug}.md").write_text(report)
    (RESULTS_DIR / f"{slug}.json").write_text(
        json.dumps(
            {
                "model": settings.llm_model,
                "router_model": settings.router_model,
                "date": datetime.now(UTC).isoformat(),
                "skipped": [c.id for c in skipped],
                "results": [asdict(r) | {"passed": r.passed} for r in results],
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    print("\n" + report)
    print(f"Résultats : {RESULTS_DIR / slug}.md / .json")


if __name__ == "__main__":
    asyncio.run(main())
