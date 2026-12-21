"""Fail-closed upstream schema-drift detection & mapping update draft generator."""

from __future__ import annotations

from typing import Any

from mahoosuc_data import profiler


class SchemaDriftError(RuntimeError):
    """Raised when an upstream source breaks mapped columns or column types."""

    def __init__(
        self,
        message: str,
        *,
        job_id: str,
        missing_columns: list[str],
        type_changes: list[dict[str, str]],
        new_columns: list[str],
        proposed_mapping_draft: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.job_id = job_id
        self.missing_columns = missing_columns
        self.type_changes = type_changes
        self.new_columns = new_columns
        self.proposed_mapping_draft = proposed_mapping_draft


def _types_compatible(prior_type: str, current_type: str) -> bool:
    if not prior_type or not current_type or prior_type == "unknown" or current_type == "unknown":
        return True
    if prior_type == current_type:
        return True
    numeric_family = {"integer", "decimal"}
    if prior_type in numeric_family and current_type == "decimal":
        return True
    return False


def detect_schema_drift(
    discovered_columns: dict[str, str],
    *,
    mapping_doc: dict[str, Any],
    prior_schema: dict[str, str] | None = None,
    entity_spec: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Compare upstream *discovered_columns* against *mapping_doc* and *prior_schema*."""
    mapped_sources = [
        str(col["source"])
        for col in (mapping_doc.get("columns") or [])
        if col.get("transform") != "drop"
    ]

    missing_columns = [src for src in mapped_sources if src not in discovered_columns]
    type_changes: list[dict[str, str]] = []
    if prior_schema:
        for src in mapped_sources:
            if src in discovered_columns and src in prior_schema:
                old_t = str(prior_schema[src])
                new_t = str(discovered_columns[src])
                if not _types_compatible(old_t, new_t):
                    type_changes.append({"column": src, "from": old_t, "to": new_t})

    mapped_set = set(mapped_sources)
    new_columns = sorted(col for col in discovered_columns if col not in mapped_set)
    drifted = bool(missing_columns or type_changes)

    proposed_draft: dict[str, Any] | None = None
    if drifted and entity_spec is not None and discovered_columns:
        fake_profile = {
            "columns": [
                {
                    "source_column": col_name,
                    "null_count": 0,
                    "inferred_type": col_type if col_type != "unknown" else "string",
                }
                for col_name, col_type in discovered_columns.items()
            ]
        }
        try:
            proposed_draft = profiler.propose_mapping_draft(
                fake_profile,
                entity_spec=entity_spec,
                mapping_id=f"{mapping_doc['mapping_id']}_v{int(mapping_doc['version']) + 1}",
                source_format=mapping_doc.get("source_format", "csv"),
            )
        except Exception:
            proposed_draft = None

    return {
        "drifted": drifted,
        "missing_columns": missing_columns,
        "type_changes": type_changes,
        "new_columns": new_columns,
        "proposed_mapping_draft": proposed_draft,
    }
