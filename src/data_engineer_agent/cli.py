"""Interactive terminal chat with the multi-agent assistant."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import uuid
from typing import Any

from dotenv import load_dotenv
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command
from rich.console import Console
from rich.markdown import Markdown
from rich.panel import Panel
from rich.prompt import Prompt

from data_engineer_agent.config import PROJECT_ROOT, get_settings
from data_engineer_agent.graph import SPECIALISTS, RouteDecision, build_graph
from data_engineer_agent.llm import build_chat_model
from data_engineer_agent.mcp_tools import open_mcp_tools

console = Console()

API_KEY_VARS = {
    "cohere": "COHERE_API_KEY",
    "anthropic": "ANTHROPIC_API_KEY",
    "openai": "OPENAI_API_KEY",
    "google_genai": "GOOGLE_API_KEY",
}

AGENT_STYLES = {
    "sql_analyst": "cyan",
    "dbt_engineer": "magenta",
    "airflow_operator": "yellow",
}

HELP = """[bold]Commands[/bold]: /new (new conversation)  /help  /quit
[bold]Try[/bold]:
  • Quel est le chiffre d'affaires par pays ?
  • Lance les tests dbt et explique-moi les échecs.
  • Montre-moi le SQL de fct_orders et sa lignée.
  • Le DAG dbt_shop_pipeline a-t-il échoué ? Pourquoi ?
  • Déclenche le DAG dbt_shop_pipeline."""


def _short(value: Any, limit: int = 160) -> str:
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False, default=str)
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _tool_text(message: ToolMessage) -> str:
    content = message.content
    if isinstance(content, list):
        content = " ".join(c.get("text", "") if isinstance(c, dict) else str(c) for c in content)
    return str(content)


def _check_api_key(model_spec: str) -> None:
    provider = model_spec.split(":", 1)[0]
    var = API_KEY_VARS.get(provider)
    if var and not os.environ.get(var):
        raise SystemExit(f"Missing {var}. Add it to {PROJECT_ROOT / '.env'} (see .env.example).")


class ChatSession:
    def __init__(self, graph) -> None:
        self.graph = graph
        self.thread_id = str(uuid.uuid4())

    @property
    def config(self) -> dict:
        return {"configurable": {"thread_id": self.thread_id}, "recursion_limit": 60}

    async def ask(self, text: str) -> None:
        payload: Any = {"messages": [HumanMessage(text)], "hops": 0}
        # Resuming after an approval replays the paused step: remember what was shown.
        self._shown: set[str] = set()
        self._current_agent: str | None = None
        while True:
            interrupts = await self._stream(payload)
            if not interrupts:
                break
            payload = Command(resume=self._review(interrupts))
        state = await self.graph.aget_state(self.config)
        final = state.values["messages"][-1]
        if isinstance(final, AIMessage) and final.content:
            console.print(Panel(Markdown(final.text), title="Réponse", border_style="green"))

    async def _stream(self, payload: Any) -> list:
        interrupts: dict[str, Any] = {}
        with console.status("[dim]Réflexion…[/dim]", spinner="dots") as status:
            async for part in self.graph.astream(
                payload,
                self.config,
                stream_mode="updates",
                subgraphs=True,
                version="v2",
            ):
                ns, data = part["ns"], part["data"]
                agent = ns[0].split(":", 1)[0] if ns else None
                if agent in SPECIALISTS and agent != self._current_agent:
                    self._current_agent = agent
                    style = AGENT_STYLES.get(agent, "white")
                    console.print(f"[bold {style}]▶ {agent}[/bold {style}]")
                    status.update(f"[dim]{agent} travaille…[/dim]")
                for item in data.get("__interrupt__", ()) or ():
                    interrupts[item.id] = item
                if not ns:
                    continue  # top-level updates repeat what the subgraph already showed
                for update in data.values():
                    if not isinstance(update, dict):
                        continue
                    for message in update.get("messages", []) or []:
                        self._show_step(message)
        return list(interrupts.values())

    def _show_step(self, message: Any) -> None:
        key = getattr(message, "id", None) or getattr(message, "tool_call_id", None)
        if key:
            if key in self._shown:
                return
            self._shown.add(key)
        if isinstance(message, AIMessage):
            for call in message.tool_calls:
                console.print(f"  [dim]🔧 {call['name']}({_short(call['args'], 120)})[/dim]")
        elif isinstance(message, ToolMessage):
            text = _tool_text(message)
            failed = message.status == "error" or text.lstrip().startswith('{"error"')
            mark = "[red]✗[/red]" if failed else "[green]✓[/green]"
            console.print(f"    {mark} [dim]{_short(text)}[/dim]")

    @staticmethod
    def _review(interrupts: list) -> dict:
        answers = {}
        for item in interrupts:
            request = item.value
            decisions = []
            for action in request.get("action_requests", []):
                args = json.dumps(action["args"], ensure_ascii=False, indent=2)
                console.print(
                    Panel(
                        f"[bold]{action['name']}[/bold]\n{args}",
                        title="⚠️  Approbation requise",
                        border_style="red",
                    )
                )
                choice = Prompt.ask("Autoriser ?", choices=["o", "n"], default="n")
                if choice == "o":
                    decisions.append({"type": "approve"})
                else:
                    reason = Prompt.ask("Raison (optionnel)", default="Refusé par l'utilisateur")
                    decisions.append({"type": "reject", "message": reason})
            answers[item.id] = {"decisions": decisions}
        return answers


async def run() -> None:
    load_dotenv(PROJECT_ROOT / ".env")
    settings = get_settings()
    _check_api_key(settings.llm_model)

    model = build_chat_model(settings)
    router_model = (
        build_chat_model(settings, settings.router_model) if settings.router_model else None
    )

    console.print("[dim]Démarrage des serveurs MCP…[/dim]")
    async with open_mcp_tools() as tools:
        graph = build_graph(
            model,
            tools,
            router=router_model.with_structured_output(RouteDecision) if router_model else None,
            checkpointer=InMemorySaver(),
            max_hops=settings.max_supervisor_hops,
        )
        counts = ", ".join(f"{name}: {len(ts)}" for name, ts in tools.items())
        console.print(
            Panel(
                f"[bold]Data Engineer Agent[/bold]\nLLM: {settings.llm_model}\n"
                f"Outils MCP — {counts}\n\n{HELP}",
                border_style="blue",
            )
        )
        session = ChatSession(graph)
        while True:
            try:
                text = (await asyncio.to_thread(Prompt.ask, "\n[bold blue]Toi[/bold blue]")).strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not text:
                continue
            if text in ("/quit", "/exit"):
                break
            if text == "/help":
                console.print(HELP)
                continue
            if text == "/new":
                session = ChatSession(graph)
                console.print("[dim]Nouvelle conversation.[/dim]")
                continue
            try:
                await session.ask(text)
            except KeyboardInterrupt:
                console.print("[dim]Interrompu.[/dim]")
            except Exception as exc:  # keep the chat alive on provider/network errors
                console.print(f"[red]Erreur : {type(exc).__name__}: {exc}[/red]")


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())
    console.print("[dim]À bientôt ![/dim]")


if __name__ == "__main__":
    main()
