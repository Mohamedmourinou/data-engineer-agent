"""End-to-end tests of the supervisor graph with a scripted LLM and fake tools."""

from __future__ import annotations

import pytest
from langchain_core.messages import AIMessage, HumanMessage, ToolMessage
from langchain_core.tools import tool
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from data_engineer_agent.graph import build_graph
from tests.fakes import StrictScriptedChatModel, scripted_model, scripted_router, tool_call

calls: list[str] = []


@tool
def run_query(query: str, max_rows: int = 50) -> str:
    """Run a read-only SQL query."""
    calls.append(f"run_query:{query}")
    return '{"columns": ["n"], "rows": [[3002]]}'


@tool
def trigger_dag(dag_id: str) -> str:
    """Trigger a DAG."""
    calls.append(f"trigger_dag:{dag_id}")
    return '{"run_id": "manual__1", "state": "queued"}'


@pytest.fixture(autouse=True)
def _reset_calls():
    calls.clear()


def _config(thread: str) -> dict:
    return {"configurable": {"thread_id": thread}}


async def test_routes_question_to_sql_analyst_and_finishes():
    model = scripted_model(
        [
            tool_call("run_query", {"query": "select count(*) from raw.orders"}, "c1"),
            AIMessage(content="There are 3002 orders."),
        ]
    )
    graph = build_graph(
        model,
        [run_query, trigger_dag],
        router=scripted_router(["sql_analyst", "FINISH"]),
        checkpointer=InMemorySaver(),
    )

    result = await graph.ainvoke(
        {"messages": [HumanMessage("How many orders?")], "hops": 0},
        _config("t1"),
        version="v2",
    )

    assert calls == ["run_query:select count(*) from raw.orders"]
    assert not result.interrupts
    messages = result.value["messages"]
    assert any(isinstance(m, ToolMessage) for m in messages)
    assert messages[-1].content == "There are 3002 orders."


async def test_side_effect_tool_waits_for_approval_then_runs():
    model = scripted_model(
        [
            tool_call("trigger_dag", {"dag_id": "dbt_shop_pipeline"}, "c1"),
            AIMessage(content="DAG triggered: manual__1."),
        ]
    )
    graph = build_graph(
        model,
        [run_query, trigger_dag],
        router=scripted_router(["airflow_operator", "FINISH"]),
        checkpointer=InMemorySaver(),
    )
    config = _config("t2")

    paused = await graph.ainvoke(
        {"messages": [HumanMessage("Run the pipeline")], "hops": 0}, config, version="v2"
    )

    assert calls == []  # nothing ran yet
    assert len(paused.interrupts) == 1
    request = paused.interrupts[0].value
    assert request["action_requests"][0]["name"] == "trigger_dag"
    assert request["action_requests"][0]["args"] == {"dag_id": "dbt_shop_pipeline"}

    done = await graph.ainvoke(
        Command(resume={paused.interrupts[0].id: {"decisions": [{"type": "approve"}]}}),
        config,
        version="v2",
    )

    assert calls == ["trigger_dag:dbt_shop_pipeline"]
    assert done.value["messages"][-1].content == "DAG triggered: manual__1."


async def test_rejected_tool_call_never_runs():
    model = scripted_model(
        [
            tool_call("trigger_dag", {"dag_id": "dbt_shop_pipeline"}, "c1"),
            AIMessage(content="OK, I did not trigger it."),
        ]
    )
    graph = build_graph(
        model,
        [run_query, trigger_dag],
        router=scripted_router(["airflow_operator", "FINISH"]),
        checkpointer=InMemorySaver(),
    )
    config = _config("t3")
    paused = await graph.ainvoke(
        {"messages": [HumanMessage("Run the pipeline")], "hops": 0}, config, version="v2"
    )

    done = await graph.ainvoke(
        Command(
            resume={
                paused.interrupts[0].id: {"decisions": [{"type": "reject", "message": "Not now."}]}
            }
        ),
        config,
        version="v2",
    )

    assert calls == []
    assert done.value["messages"][-1].content == "OK, I did not trigger it."


async def test_finish_without_answer_falls_back_to_respond():
    model = scripted_model([AIMessage(content="Bonjour ! Je peux interroger ton entrepôt.")])
    graph = build_graph(
        model, [run_query], router=scripted_router(["FINISH"]), checkpointer=InMemorySaver()
    )

    result = await graph.ainvoke(
        {"messages": [HumanMessage("Bonjour")], "hops": 0}, _config("t4"), version="v2"
    )

    assert result.value["messages"][-1].content.startswith("Bonjour !")


async def test_hop_limit_stops_infinite_loops():
    model = scripted_model([AIMessage(content=f"answer {i}") for i in range(10)])
    graph = build_graph(
        model,
        [run_query],
        router=scripted_router(["sql_analyst"] * 10),
        checkpointer=InMemorySaver(),
        max_hops=2,
    )

    result = await graph.ainvoke(
        {"messages": [HumanMessage("loop")], "hops": 0}, _config("t5"), version="v2"
    )

    assert "too many steps" in result.value["messages"][-1].content


async def test_handoffs_never_send_a_request_ending_with_an_ai_message():
    # Cohere rejects requests whose last message is an AIMessage: chaining two
    # specialists, then the final answer, must still work with such a provider.
    model = StrictScriptedChatModel(
        messages=iter(
            [
                tool_call("run_query", {"query": "select 1"}, "c1"),
                AIMessage(content="SQL done."),
                AIMessage(content="dbt done."),
                AIMessage(content="Final answer."),
            ]
        )
    )
    graph = build_graph(
        model,
        [run_query, trigger_dag],
        router=scripted_router(["sql_analyst", "dbt_engineer", "respond"], strict=True),
        checkpointer=InMemorySaver(),
    )

    result = await graph.ainvoke(
        {"messages": [HumanMessage("Check the data, then the models.")], "hops": 0},
        _config("t-handoff"),
        version="v2",
    )

    messages = result.value["messages"]
    assert [m.content for m in messages if isinstance(m, AIMessage) and m.content] == [
        "SQL done.",
        "dbt done.",
        "Final answer.",
    ]
    assert not any(isinstance(m, HumanMessage) for m in messages[1:])  # state stays clean
