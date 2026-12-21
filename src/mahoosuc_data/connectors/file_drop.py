"""File-drop Wave 1 DataConnector (confined inside $HERMES_HOME/customer_data)."""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

from mahoosuc_data import paths, profiler, staging
from mahoosuc_data.circuit_breaker import ConnectorAuthError
from mahoosuc_data.connectors.base import DataConnector, PullBatch
from mahoosuc_data.secrets import SecretResolutionError, resolve_secret_refs


class FileDropConnector(DataConnector):
    """Reads dropped CSV/TSV/JSON/NDJSON/XLSX files from a confined directory."""

    connector_type = "file_drop"

    def __init__(
        self,
        drop_dir: str | Path,
        *,
        home: Path | None = None,
        source_format: str | None = None,
        full_sweep_mode: bool = False,
        secret_refs: dict[str, str] | None = None,
    ) -> None:
        self.home = paths.resolve_home(home)
        self.root = paths.customer_data_root(self.home)
        self.drop_dir = paths.resolve_confined_path(
            drop_dir,
            allowed_root=self.root,
            label="drop_dir",
            allow_root=True,
        )
        self.source_format = source_format
        self.full_sweep_mode = full_sweep_mode
        self.secret_refs = secret_refs or {}

    def _list_drop_files(self) -> list[Path]:
        if not self.drop_dir.is_dir():
            return []
        exts = {f".{ext}" for ext in staging.SUPPORTED_FORMATS}
        files = [
            p
            for p in sorted(self.drop_dir.iterdir(), key=lambda x: x.name)
            if p.is_file() and not p.name.startswith(".") and p.suffix.lower() in exts
        ]
        return files

    def auth_status(self) -> dict[str, Any]:
        if self.secret_refs:
            try:
                resolve_secret_refs(self.secret_refs)
            except SecretResolutionError as exc:
                raise ConnectorAuthError(
                    str(exc),
                    status_code=401,
                    secret_ref=",".join(self.secret_refs.values()),
                ) from exc
        if not self.drop_dir.is_dir():
            return {"ok": False, "reason": f"Drop directory does not exist: {self.drop_dir}"}
        return {"ok": True, "drop_dir": str(self.drop_dir)}

    def health(self) -> dict[str, Any]:
        files = self._list_drop_files()
        return {
            "ok": self.drop_dir.is_dir(),
            "connector_type": self.connector_type,
            "drop_dir": str(self.drop_dir),
            "pending_files": len(files),
        }

    def discover_schema(self) -> dict[str, str]:
        files = self._list_drop_files()
        if not files:
            return {}
        latest = files[-1]
        headers, rows, _ = staging.read_confined_source_rows(
            latest,
            allowed_root=self.drop_dir,
            label="drop_file",
            source_format=self.source_format,
        )
        schema: dict[str, str] = {}
        for h in headers:
            non_null = [str(r.get(h)).strip() for r in rows[:200] if r.get(h) not in (None, "")]
            schema[h] = profiler._infer_column_type(non_null)
        return schema

    def pull_incremental(self, cursor: str | None, limit: int = 1000) -> PullBatch:
        files = self._list_drop_files()
        if not files:
            return PullBatch(rows=[], next_cursor=cursor, discovered_schema={}, is_full_sweep=False)

        if self.full_sweep_mode:
            target = files[-1]
            headers, rows, sha = staging.read_confined_source_rows(
                target,
                allowed_root=self.drop_dir,
                label="drop_file",
                source_format=self.source_format,
                max_rows=limit,
            )
            schema = {h: "unknown" for h in headers}
            for h in headers:
                non_null = [str(r.get(h)).strip() for r in rows[:200] if r.get(h) not in (None, "")]
                schema[h] = profiler._infer_column_type(non_null)
            return PullBatch(
                rows=rows[:limit],
                next_cursor=f"{target.name}:{sha}",
                discovered_schema=schema,
                is_full_sweep=True,
                source_ref=target.name,
            )

        collected: list[dict[str, Any]] = []
        schema: dict[str, str] = {}
        new_cursor = cursor
        for fpath in files:
            sha = hashlib.sha256(fpath.read_bytes()).hexdigest()
            token = f"{fpath.name}:{sha}"
            if cursor and token == cursor:
                continue
            if cursor and fpath.name <= cursor.split(":", 1)[0] and token == cursor:
                continue
            headers, rows, _ = staging.read_confined_source_rows(
                fpath,
                allowed_root=self.drop_dir,
                label="drop_file",
                source_format=self.source_format,
            )
            for h in headers:
                non_null = [str(r.get(h)).strip() for r in rows[:200] if r.get(h) not in (None, "")]
                schema[h] = profiler._infer_column_type(non_null)
            collected.extend(rows)
            new_cursor = token
            if len(collected) >= limit:
                collected = collected[:limit]
                break

        return PullBatch(
            rows=collected,
            next_cursor=new_cursor,
            discovered_schema=schema,
            is_full_sweep=False,
            source_ref=str(self.drop_dir),
        )
