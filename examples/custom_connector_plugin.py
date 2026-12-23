"""Minimal example: registering a custom connector via ``mahoosuc_data.extensions``.

Run directly:
    python3 examples/custom_connector_plugin.py
"""

from __future__ import annotations

from typing import Any

from mahoosuc_data import extensions
from mahoosuc_data.connectors.base import DataConnector, PullBatch


class StaticDemoConnector(DataConnector):
    """In-memory connector showing the minimal ``DataConnector`` contract."""

    connector_type = "static_demo"

    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or [
            {"lead_id": "DEMO-1", "name": "Acadia Kayak Co", "value": "12500.00"},
            {"lead_id": "DEMO-2", "name": "Katahdin Guide Service", "value": "TBD"},
        ]

    def health(self) -> dict[str, Any]:
        return {"ok": True, "connector_type": self.connector_type, "blind_spots": []}

    def auth_status(self) -> dict[str, Any]:
        return {"authenticated": True, "mode": "none"}

    def discover_schema(self) -> dict[str, str]:
        return {"lead_id": "string", "name": "string", "value": "decimal"}

    def pull_incremental(self, cursor: str | None, limit: int = 1000) -> PullBatch:
        sliced = list(self._rows[:limit])
        return PullBatch(
            rows=sliced,
            next_cursor=f"offset:{len(sliced)}",
            discovered_schema=self.discover_schema(),
            is_full_sweep=cursor is None,
            source_ref="static_demo://in-memory",
        )


def main() -> None:
    extensions.register_connector("static_demo", StaticDemoConnector)
    reg = extensions.get_registry()
    conn_cls = reg.require(extensions.EP_CONNECTORS, "static_demo")
    batch = conn_cls().pull_incremental(cursor=None)
    print(
        f"Registered custom connector '{conn_cls.connector_type}' -> "
        f"pulled {len(batch.rows)} rows (next_cursor={batch.next_cursor})"
    )


if __name__ == "__main__":
    main()
