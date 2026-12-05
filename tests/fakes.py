"""Deterministic stand-ins for the LLM, so the graph can be tested without an API key."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, ToolMessage
from langchain_core.runnables import RunnableLambda

from data_engineer_agent.graph import RouteDecision


class ScriptedChatModel(GenericFakeChatModel):
    """Returns pre-written messages (which may contain tool calls), in order."""

    def bind_tools(self, tools: Any, **kwargs: Any) -> ScriptedChatModel:
        return self


def _require_human_or_tool_last(messages: list[BaseMessage]) -> None:
    # Like Cohere: a request must end with a human turn or a tool result.
    if not isinstance(messages[-1], (HumanMessage, ToolMessage)):
        raise ValueError("The last message is not an ToolMessage or HumanMessage")


class StrictScriptedChatModel(ScriptedChatModel):
    """ScriptedChatModel that rejects requests ending with an AIMessage, as Cohere does."""

    def _generate(self, messages: list[BaseMessage], *args: Any, **kwargs: Any) -> Any:
        _require_human_or_tool_last(messages)
        return super()._generate(messages, *args, **kwargs)

    def bind_tools(self, tools: Any, **kwargs: Any) -> StrictScriptedChatModel:
        return self


def scripted_model(messages: Iterable[AIMessage]) -> ScriptedChatModel:
    return ScriptedChatModel(messages=iter(list(messages)))


def scripted_router(routes: Iterable[str], *, strict: bool = False) -> RunnableLambda:
    queue = list(routes)

    async def route(messages: Any) -> RouteDecision:
        if strict:
            _require_human_or_tool_last(messages)
        return RouteDecision(reasoning="scripted", next=queue.pop(0))

    return RunnableLambda(route)


def tool_call(name: str, args: dict, call_id: str) -> AIMessage:
    return AIMessage(content="", tool_calls=[{"name": name, "args": args, "id": call_id}])
