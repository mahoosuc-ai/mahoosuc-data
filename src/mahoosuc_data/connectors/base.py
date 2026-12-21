"""Typed DataConnector interface (REQ-WF-08 / REQ-SYNC-01)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from mahoosuc_data.hashing import compute_plan_hash


@dataclass(frozen=True)
class PullBatch:
    """Normalized incremental or full-sweep batch returned by a DataConnector."""

    rows: list[dict[str, Any]]
    next_cursor: str | None
    discovered_schema: dict[str, str]
    is_full_sweep: bool = False
    source_ref: str = ""


class DataConnector(ABC):
    """Unified typed interface for all customer_data inbound/outbound connectors."""

    connector_type: str = "base"

    @abstractmethod
    def health(self) -> dict[str, Any]:
        """Return live connector reachability and blind-spot metadata."""

    @abstractmethod
    def auth_status(self) -> dict[str, Any]:
        """Verify referenced credentials without exposing raw secret values."""

    @abstractmethod
    def discover_schema(self) -> dict[str, str]:
        """Return upstream column -> inferred type mapping for drift detection."""

    @abstractmethod
    def pull_incremental(self, cursor: str | None, limit: int = 1000) -> PullBatch:
        """Pull new/changed records since *cursor* (or a full sweep)."""

    def preview_push(self, records: list[dict[str, Any]]) -> dict[str, Any]:
        """Build a deterministic dry-run outbound payload preview + SHA-256 hash."""
        payload = {"connector_type": self.connector_type, "records": records}
        return {
            "connector_type": self.connector_type,
            "record_count": len(records),
            "action_payload_hash": compute_plan_hash(payload),
            "payload": payload,
        }

    def execute_push(self, approved_batch: list[dict[str, Any]], idempotency_key: str) -> dict[str, Any]:
        """Fail-closed outbound push stub (enabled in Slice 3 under data.sync.push)."""
        raise PermissionError(
            "Outbound sync push is disabled in Slice 2; enabled in Slice 3 under data.sync.push"
        )
