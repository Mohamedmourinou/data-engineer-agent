"""MCP servers exposing PostgreSQL, dbt and Airflow as tools.

Each module can be started on its own (stdio transport), so any MCP client
(this agent, Claude Code, Claude Desktop, Cursor...) can use it:

    python -m data_engineer_agent.mcp_servers.postgres_server
"""
