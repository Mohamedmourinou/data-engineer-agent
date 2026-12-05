"""First line of defence for SQL sent by the LLM.

The real protection is the read-only transaction opened by the PostgreSQL MCP server:
PostgreSQL itself refuses any write. This module only gives the model a clear, early
error message (and blocks things like multiple statements) so it can correct itself.
"""

from __future__ import annotations

import re

ALLOWED_FIRST_KEYWORDS = frozenset({"select", "with", "explain", "show", "values", "table"})

_FORBIDDEN_KEYWORDS = re.compile(
    r"\b(insert|update|delete|merge|drop|alter|create|truncate|grant|revoke|copy|call|"
    r"do|vacuum|analyze|refresh|lock|set|reset|commit|rollback|begin)\b",
    re.IGNORECASE,
)


class UnsafeSQLError(ValueError):
    """Raised when a query is not a single read-only statement."""


def _strip_comments_and_literals(sql: str) -> str:
    """Remove comments and replace string literals/quoted identifiers with placeholders.

    Keeps the structure of the query so keyword and `;` checks don't trip on text
    inside quotes (e.g. WHERE note = 'please delete; thanks').
    """
    out: list[str] = []
    i, n = 0, len(sql)
    while i < n:
        ch = sql[i]
        nxt = sql[i + 1] if i + 1 < n else ""
        if ch == "-" and nxt == "-":  # line comment
            end = sql.find("\n", i)
            i = n if end == -1 else end
            out.append(" ")
        elif ch == "/" and nxt == "*":  # block comment
            end = sql.find("*/", i + 2)
            if end == -1:
                raise UnsafeSQLError("Unterminated /* comment.")
            i = end + 2
            out.append(" ")
        elif ch in ("'", '"'):  # string literal or quoted identifier ('' / "" escape)
            j = i + 1
            while True:
                j = sql.find(ch, j)
                if j == -1:
                    raise UnsafeSQLError(f"Unterminated {ch} quote.")
                if j + 1 < n and sql[j + 1] == ch:
                    j += 2
                    continue
                break
            out.append("'_'" if ch == "'" else '"_"')
            i = j + 1
        elif ch == "$":  # dollar-quoted string: $$...$$ or $tag$...$tag$
            m = re.match(r"\$[A-Za-z_]*\$", sql[i:])
            if not m:
                out.append(ch)
                i += 1
                continue
            tag = m.group(0)
            end = sql.find(tag, i + len(tag))
            if end == -1:
                raise UnsafeSQLError("Unterminated dollar-quoted string.")
            out.append("'_'")
            i = end + len(tag)
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def validate_read_only_sql(sql: str) -> str:
    """Return the query without a trailing `;`, or raise UnsafeSQLError."""
    if not sql or not sql.strip():
        raise UnsafeSQLError("Empty query.")

    cleaned = _strip_comments_and_literals(sql).strip()
    cleaned = cleaned.rstrip(";").strip()
    if not cleaned:
        raise UnsafeSQLError("Query only contains comments.")
    if ";" in cleaned:
        raise UnsafeSQLError("Only one SQL statement is allowed per call.")

    first = cleaned.split(None, 1)[0].lower().lstrip("(")
    if first not in ALLOWED_FIRST_KEYWORDS:
        raise UnsafeSQLError(
            f"Only read-only queries are allowed (SELECT, WITH, EXPLAIN...), got '{first}'."
        )

    # Also catches EXPLAIN ANALYZE, which really executes the statement.
    forbidden = _FORBIDDEN_KEYWORDS.search(cleaned)
    if forbidden:
        raise UnsafeSQLError(
            f"Keyword '{forbidden.group(0).upper()}' is not allowed: this tool is read-only."
        )

    return sql.strip().rstrip(";").strip()
