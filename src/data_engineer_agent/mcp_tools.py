"""Start the MCP servers and load their tools as LangChain tools.

Sessions stay open for the whole application lifetime (one subprocess per server),
instead of spawning a new process for every tool call.
"""

from __future__ import annotations

import os
import sys
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager

from langchain_core.tools import BaseTool
from langchain_mcp_adapters.client import MultiServerMCPClient
from langchain_mcp_adapters.tools import load_mcp_tools

SERVERS = {
    "postgres": "data_engineer_agent.mcp_servers.postgres_server",
    "dbt": "data_engineer_agent.mcp_servers.dbt_server",
    "airflow": "data_engineer_agent.mcp_servers.airflow_server",
}

# Only these variables reach the MCP subprocesses: LLM API keys never do.
_FORWARDED_PREFIXES = ("POSTGRES_", "DBT_", "AIRFLOW_", "SQL_")
_FORWARDED_NAMES = ("PATH", "HOME", "LANG", "LC_ALL", "TZ", "VIRTUAL_ENV")


def server_env() -> dict[str, str]:
    return {
        k: v
        for k, v in os.environ.items()
        if k in _FORWARDED_NAMES or k.startswith(_FORWARDED_PREFIXES)
    }


def build_connections() -> dict:
    env = server_env()
    return {
        name: {
            "transport": "stdio",
            "command": sys.executable,
            "args": ["-m", module],
            "env": env,
        }
        for name, module in SERVERS.items()
    }


@asynccontextmanager
async def open_mcp_tools() -> AsyncIterator[dict[str, list[BaseTool]]]:
    """Yield {server_name: [tools]} while keeping every MCP session open."""
    client = MultiServerMCPClient(build_connections())
    async with AsyncExitStack() as stack:
        tools: dict[str, list[BaseTool]] = {}
        for name in SERVERS:
            session = await stack.enter_async_context(client.session(name))
            tools[name] = await load_mcp_tools(session, server_name=name)
        yield tools
