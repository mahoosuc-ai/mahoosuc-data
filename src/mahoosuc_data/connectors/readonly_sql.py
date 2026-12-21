"""Read-only SQL Wave 1 DataConnector (strictly SELECT-only, mode=ro)."""

from __future__ import annotations

import re
import sqlite3
from pathlib import Path
from typing import Any

from mahoosuc_data.connectors.base import DataConnector, PullBatch

_FORBIDDEN_SQL_RE = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|ATTACH|DETACH|PRAGMA|REPLACE|CREATE|VACUUM|REINDEX)\b",
    re.IGNORECASE,
)
_SAFE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_readonly_select(query: str) -> str:
    cleaned = str(query or "").strip()
    if cleaned.endswith(";"):
        cleaned = cleaned[:-1].strip()
    if not cleaned:
        raise ValueError("Read-only SQL query cannot be empty")
    if ";" in cleaned:
        raise PermissionError("Multi-statement SQL queries are blocked")
    if not re.match(r"^\s*SELECT\b", cleaned, re.IGNORECASE):
        raise PermissionError("Only SELECT queries are permitted in ReadOnlySQLConnector")
    if _FORBIDDEN_SQL_RE.search(cleaned):
        raise PermissionError("Write/DDL/PRAGMA SQL keywords are blocked in ReadOnlySQLConnector")
    return cleaned


def _map_sql_type(decl: str) -> str:
    upper = (decl or "").upper()
    if "INT" in upper:
        return "integer"
    if any(tok in upper for tok in ("REAL", "NUM", "DEC", "FLOAT", "DOUBLE")):
        return "decimal"
    if "BOOL" in upper:
        return "boolean"
    if "DATE" in upper and "TIME" not in upper:
        return "date"
    if "TIME" in upper:
        return "datetime"
    return "string" if upper else "unknown"


class ReadOnlySQLConnector(DataConnector):
    """Read-only SQLite connector enforcing mode=ro and SELECT-only queries."""

    connector_type = "readonly_sql"

    def __init__(
        self,
        source_db_path: str | Path,
        *,
        query: str,
        watermark_column: str | None = None,
        table_name: str | None = None,
    ) -> None:
        self.source_db_path = Path(source_db_path).expanduser().resolve()
        self.query = _validate_readonly_select(query)
        self.watermark_column = watermark_column
        if watermark_column and not _SAFE_IDENT_RE.match(watermark_column):
            raise ValueError(f"Invalid watermark_column identifier: {watermark_column!r}")
        if table_name and not _SAFE_IDENT_RE.match(table_name):
            raise ValueError(f"Invalid table_name identifier: {table_name!r}")
        self.table_name = table_name

    def _open_ro(self) -> sqlite3.Connection:
        if not self.source_db_path.is_file():
            raise FileNotFoundError(f"Source SQLite DB not found: {self.source_db_path}")
        conn = sqlite3.connect(f"file:{self.source_db_path}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        return conn

    def auth_status(self) -> dict[str, Any]:
        return {"ok": self.source_db_path.is_file(), "source_db": str(self.source_db_path)}

    def health(self) -> dict[str, Any]:
        ok = self.source_db_path.is_file()
        return {"ok": ok, "connector_type": self.connector_type, "source_db": str(self.source_db_path)}

    def discover_schema(self) -> dict[str, str]:
        conn = self._open_ro()
        try:
            if self.table_name:
                info = conn.execute(f"PRAGMA table_info({self.table_name})").fetchall()
                if info:
                    return {row["name"]: _map_sql_type(row["type"]) for row in info}
            cur = conn.execute(f"SELECT * FROM ({self.query}) LIMIT 1")
            return {desc[0]: "unknown" for desc in (cur.description or [])}
        finally:
            conn.close()

    def pull_incremental(self, cursor: str | None, limit: int = 1000) -> PullBatch:
        schema = self.discover_schema()
        conn = self._open_ro()
        try:
            if self.watermark_column:
                if cursor is not None and cursor != "":
                    sql = (
                        f"SELECT * FROM ({self.query}) "
                        f"WHERE {self.watermark_column} > ? "
                        f"ORDER BY {self.watermark_column} ASC LIMIT ?"
                    )
                    rows = [dict(r) for r in conn.execute(sql, (cursor, int(limit))).fetchall()]
                else:
                    sql = (
                        f"SELECT * FROM ({self.query}) "
                        f"ORDER BY {self.watermark_column} ASC LIMIT ?"
                    )
                    rows = [dict(r) for r in conn.execute(sql, (int(limit),)).fetchall()]
                next_cursor = str(rows[-1][self.watermark_column]) if rows else cursor
                return PullBatch(
                    rows=rows,
                    next_cursor=next_cursor,
                    discovered_schema=schema,
                    is_full_sweep=False,
                    source_ref=str(self.source_db_path),
                )

            rows = [
                dict(r)
                for r in conn.execute(f"SELECT * FROM ({self.query}) LIMIT ?", (int(limit),)).fetchall()
            ]
            return PullBatch(
                rows=rows,
                next_cursor=cursor,
                discovered_schema=schema,
                is_full_sweep=True,
                source_ref=str(self.source_db_path),
            )
        finally:
            conn.close()
