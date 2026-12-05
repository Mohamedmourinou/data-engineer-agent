"""LangGraph supervisor graph: a router that delegates to specialist ReAct agents.

    START -> supervisor -> sql_analyst ------\
                       -> dbt_engineer ------+-> supervisor -> ... -> END
                       -> airflow_operator -/
                       -> respond -> END

Specialists are `create_agent` subgraphs. Tools with side effects pause the graph
(LangGraph interrupt) until a human approves or rejects the call.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Literal

from langchain.agents import create_agent
from langchain.agents.middleware import AgentMiddleware, HumanInTheLoopMiddleware
from langchain_core.language_models import BaseChatModel
from langchain_core.messages import AIMessage, HumanMessage, SystemMessage
from langchain_core.runnables import Runnable
from langchain_core.tools import BaseTool
from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.graph import END, START, MessagesState, StateGraph
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import Command
from pydantic import BaseModel, Field

from data_engineer_agent.graph import prompts

SPECIALISTS = ("sql_analyst", "dbt_engineer", "airflow_operator")
Route = Literal["sql_analyst", "dbt_engineer", "airflow_operator", "respond", "FINISH"]

TOOLSETS: dict[str, tuple[str, ...]] = {
    "sql_analyst": ("list_schemas", "list_tables", "describe_table", "run_query"),
    "dbt_engineer": (
        "list_models",
        "get_model_sql",
        "preview_model",
        "run_models",
        "test_models",
        "get_failed_test_sql",
        "describe_table",
        "run_query",
    ),
    "airflow_operator": (
        "list_dags",
        "list_dag_runs",
        "get_dag_run",
        "get_task_logs",
        "trigger_dag",
        "set_dag_paused",
    ),
}

# Tools that change something outside the conversation: a human must approve them.
APPROVAL_REQUIRED = frozenset({"run_models", "trigger_dag", "set_dag_paused"})

SPECIALIST_PROMPTS = {
    "sql_analyst": prompts.SQL_ANALYST_PROMPT,
    "dbt_engineer": prompts.DBT_ENGINEER_PROMPT,
    "airflow_operator": prompts.AIRFLOW_OPERATOR_PROMPT,
}


class RouteDecision(BaseModel):
    """Which team member acts next."""

    reasoning: str = Field(description="One short sentence justifying the choice.")
    next: Route = Field(description="The next agent, 'respond', or 'FINISH'.")


class SupervisorState(MessagesState):
    hops: int


def _with_turn_prompt(messages: Sequence, instruction: str) -> list:
    """End the history with a human turn.

    Some providers (e.g. Cohere) refuse a request whose last message is an AIMessage,
    which is what the history looks like after a specialist has answered.
    """
    messages = list(messages)
    if messages and not isinstance(messages[-1], HumanMessage):
        messages.append(HumanMessage(instruction))
    return messages


class HandoffTurnMiddleware(AgentMiddleware):
    """Give a specialist a human turn to answer when it takes over from another agent.

    The shared history then ends with the previous agent's AIMessage, which some
    providers refuse. The turn is added to the model request only, not to the state.
    """

    def _patch(self, request):
        if request.messages and isinstance(request.messages[-1], AIMessage):
            messages = _with_turn_prompt(
                request.messages, "Continue with your part of my request, using the work above."
            )
            return request.override(messages=messages)
        return request

    def wrap_model_call(self, request, handler):
        return handler(self._patch(request))

    async def awrap_model_call(self, request, handler):
        return await handler(self._patch(request))


def tools_for(agent: str, tools: Sequence[BaseTool]) -> list[BaseTool]:
    by_name = {t.name: t for t in tools}
    return [by_name[name] for name in TOOLSETS[agent] if name in by_name]


def build_specialist(name: str, model: BaseChatModel, tools: Sequence[BaseTool]):
    agent_tools = tools_for(name, tools)
    gated = {
        t.name: {"allowed_decisions": ["approve", "reject"]}
        for t in agent_tools
        if t.name in APPROVAL_REQUIRED
    }
    middleware: list[AgentMiddleware] = [HandoffTurnMiddleware()]
    if gated:
        middleware.append(
            HumanInTheLoopMiddleware(interrupt_on=gated, description_prefix="Approval required")
        )
    return create_agent(
        model,
        agent_tools,
        system_prompt=SPECIALIST_PROMPTS[name],
        middleware=middleware,
        name=name,
    )


def build_graph(
    model: BaseChatModel,
    tools: Mapping[str, Sequence[BaseTool]] | Sequence[BaseTool],
    *,
    router: Runnable | None = None,
    checkpointer: BaseCheckpointSaver | None = None,
    max_hops: int = 6,
) -> CompiledStateGraph:
    """Build the multi-agent graph.

    Args:
        model: chat model used by the specialists (and the router by default).
        tools: every available tool, flat or grouped by MCP server.
        router: runnable returning a RouteDecision; defaults to model.with_structured_output.
        checkpointer: required for conversation memory and human approval (interrupts).
        max_hops: safety limit on supervisor -> specialist round trips per user message.
    """
    all_tools = (
        [t for group in tools.values() for t in group]
        if isinstance(tools, Mapping)
        else list(tools)
    )
    router = router or model.with_structured_output(RouteDecision)

    async def supervisor(
        state: SupervisorState,
    ) -> Command[Literal["sql_analyst", "dbt_engineer", "airflow_operator", "respond", "__end__"]]:
        hops = state.get("hops", 0)
        if hops >= max_hops:
            return Command(
                goto=END,
                update={
                    "messages": [
                        AIMessage(
                            content="I stopped after too many steps. Try a more specific request.",
                            name="supervisor",
                        )
                    ]
                },
            )
        decision = await router.ainvoke(
            [
                SystemMessage(prompts.SUPERVISOR_PROMPT),
                *_with_turn_prompt(
                    state["messages"],
                    "Based on the conversation above, decide who acts next.",
                ),
            ]
        )
        if isinstance(decision, dict):
            decision = RouteDecision.model_validate(decision)
        target = decision.next
        if target == "FINISH":
            if isinstance(state["messages"][-1], HumanMessage):
                target = "respond"  # never end a turn without answering the user
            else:
                return Command(goto=END)
        return Command(goto=target, update={"hops": hops + 1})

    async def respond(state: SupervisorState) -> dict:
        reply = await model.ainvoke(
            [
                SystemMessage(prompts.RESPOND_PROMPT),
                *_with_turn_prompt(
                    state["messages"],
                    "Write the final answer to my last question using the work above.",
                ),
            ]
        )
        reply.name = "assistant"
        return {"messages": [reply]}

    builder = StateGraph(SupervisorState)
    builder.add_node("supervisor", supervisor)
    builder.add_node("respond", respond)
    for name in SPECIALISTS:
        builder.add_node(name, build_specialist(name, model, all_tools))
        builder.add_edge(name, "supervisor")
    builder.add_edge(START, "supervisor")
    builder.add_edge("respond", END)
    return builder.compile(checkpointer=checkpointer, name="data_engineer_agent")
