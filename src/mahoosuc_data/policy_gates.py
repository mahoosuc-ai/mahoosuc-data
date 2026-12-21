"""Standalone OSS fail-closed policy & hash-bound approval gates.

When a commercial policy/approval provider is registered via ``entry_points``
(``mahoosuc_data.policy_gates`` / ``mahoosuc_data.approval_gates``), these
functions delegate to it. Otherwise:

- Any ``regulated_phi`` entity fails closed with :class:`PHIBlockedError`.
- Schema apply and import commit require an exact matching ``plan_hash`` plus
  explicit ``actor`` and ``approval_id`` (and ``destructive_confirmed=True``
  for destructive DDL).
"""

from __future__ import annotations

import re
from typing import Any

from mahoosuc_data.extensions import (
    COMMERCIAL_UPGRADE_HINT,
    EP_APPROVAL_GATES,
    EP_POLICY_GATES,
    get_registry,
)
from mahoosuc_data.hashing import compute_plan_hash

_SECRET_KEY_RE = re.compile(
    r"(secret|token|password|passwd|api[_-]?key|authorization|private[_-]?key)",
    re.IGNORECASE,
)
_SECRET_VALUE_PREFIXES = ("sk-", "ghp_", "glpat-", "Bearer ", "xoxb-", "xoxp-")


class PHIBlockedError(PermissionError):
    """Raised fail-closed when a regulated_phi model lacks a commercial PHI/BAA gate."""


class AutonomyBlockedError(PermissionError):
    """Raised fail-closed when a mutating action lacks a valid hash-bound approval."""


def redact_secret_fields(record: dict[str, Any]) -> dict[str, Any]:
    """Return a copy of *record* with secret-looking keys or token values redacted."""
    out: dict[str, Any] = {}
    for k, v in (record or {}).items():
        key_str = str(k)
        if _SECRET_KEY_RE.search(key_str):
            out[key_str] = "[REDACTED]"
        elif isinstance(v, str) and v.strip().startswith(_SECRET_VALUE_PREFIXES):
            out[key_str] = "[REDACTED]"
        elif isinstance(v, dict):
            out[key_str] = redact_secret_fields(v)
        else:
            out[key_str] = v
    return out


def enforce_data_classification_gate(
    model_doc: dict[str, Any],
    *,
    isolation_tier: str | None = None,
    baa_attested: bool | None = None,
) -> None:
    """Block ``regulated_phi`` entities unless a registered commercial PHI/BAA gate allows them."""
    phi_entities = [
        str(e.get("entity_id") or "")
        for e in (model_doc.get("entities") or [])
        if str(e.get("data_classification") or "").strip() == "regulated_phi"
    ]
    if not phi_entities:
        return

    commercial_gate = get_registry().get(EP_POLICY_GATES, "phi_baa")
    if commercial_gate is not None:
        commercial_gate.enforce(
            model_doc,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        return

    raise PHIBlockedError(
        f"regulated_phi entities {phi_entities} blocked in open-source core: "
        f"PHI/BAA enforcement requires a commercial policy gate. {COMMERCIAL_UPGRADE_HINT}"
    )


def enforce_schema_apply_gate(
    plan_hash: str,
    *,
    approval_record: dict[str, Any] | None = None,
    destructive: bool = False,
    business: str | None = None,
) -> dict[str, Any]:
    """Require exact hash-bound human approval before applying schema migrations."""
    rec = approval_record or {}
    commercial_gate = get_registry().get(EP_APPROVAL_GATES, "autonomy")
    if commercial_gate is not None:
        return commercial_gate.verify(
            action="data.schema.apply",
            plan_hash=plan_hash,
            approval_record=rec,
            destructive=destructive,
            business=business,
            actor=str(rec.get("actor") or ""),
            approval_id=str(rec.get("approval_id") or ""),
        )

    approved_hash = str(rec.get("plan_hash") or "").strip()
    actor = str(rec.get("actor") or "").strip()
    approval_id = str(rec.get("approval_id") or "").strip()
    destructive_confirmed = bool(rec.get("destructive_confirmed", False))

    if not approved_hash or approved_hash != plan_hash:
        raise AutonomyBlockedError(
            "Schema apply blocked: approval_record.plan_hash must match expected plan_hash "
            f"({plan_hash[:12]}...)."
        )
    if not actor or not approval_id:
        raise AutonomyBlockedError(
            "Schema apply blocked: explicit actor and approval_id are required."
        )
    if destructive and not destructive_confirmed:
        raise AutonomyBlockedError(
            "Destructive schema migration blocked: destructive_confirmed=True is required."
        )
    return {
        "decision": "allow",
        "gate": "local_hash",
        "action": "data.schema.apply",
        "plan_hash": plan_hash,
        "actor": actor,
        "approval_id": approval_id,
    }


def enforce_import_commit_gate(
    import_plan_hash: str,
    *,
    approval_record: dict[str, Any] | None = None,
    business: str | None = None,
    entity_id: str | None = None,
    row_count: int = 0,
) -> dict[str, Any]:
    """Require exact hash-bound human approval before committing an import batch."""
    rec = approval_record or {}
    commercial_gate = get_registry().get(EP_APPROVAL_GATES, "autonomy")
    if commercial_gate is not None:
        return commercial_gate.verify(
            action="data.import.commit",
            plan_hash=import_plan_hash,
            approval_record=rec,
            business=business,
            entity_id=entity_id,
            row_count=row_count,
            actor=str(rec.get("actor") or ""),
            approval_id=str(rec.get("approval_id") or ""),
        )

    approved_hash = str(rec.get("import_plan_hash") or rec.get("plan_hash") or "").strip()
    actor = str(rec.get("actor") or "").strip()
    approval_id = str(rec.get("approval_id") or "").strip()

    if not approved_hash or approved_hash != import_plan_hash:
        raise AutonomyBlockedError(
            "Import commit blocked: approval_record.import_plan_hash must match expected "
            f"import_plan_hash ({import_plan_hash[:12]}...)."
        )
    if not actor or not approval_id:
        raise AutonomyBlockedError(
            "Import commit blocked: explicit actor and approval_id are required."
        )
    return {
        "decision": "allow",
        "gate": "local_hash",
        "action": "data.import.commit",
        "import_plan_hash": import_plan_hash,
        "actor": actor,
        "approval_id": approval_id,
    }


__all__ = [
    "AutonomyBlockedError",
    "PHIBlockedError",
    "compute_plan_hash",
    "enforce_data_classification_gate",
    "enforce_import_commit_gate",
    "enforce_schema_apply_gate",
    "redact_secret_fields",
]
