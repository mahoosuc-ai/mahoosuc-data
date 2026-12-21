"""Deterministic source profiler & Agent Mahoo draft model/mapping copilot (0 LLM tokens)."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from mahoosuc_data import coercions, schema_registry, staging

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_PHONE_RE = re.compile(r"^[+]?[0-9().\-\s]{7,24}$")
_DATE_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}|\d{1,2}/\d{1,2}/\d{4})$")
_INT_RE = re.compile(r"^[+-]?[0-9,]+$")
_DEC_RE = re.compile(r"^[+-]?\$?[0-9,]+(\.[0-9]+)?$")
_BOOL_TOKENS = frozenset({"true", "false", "yes", "no", "y", "n", "1", "0"})

_RESERVED_COLS = schema_registry._SQL_RESERVED_IDENTIFIERS


def _sanitize_identifier(name: str, fallback_idx: int) -> str:
    cleaned = re.sub(r"[^a-z0-9_]+", "_", str(name or "").strip().lower()).strip("_")
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"col_{cleaned or fallback_idx}"
    if cleaned.startswith("_"):
        cleaned = f"f{cleaned}"
    if cleaned in _RESERVED_COLS:
        cleaned = f"{cleaned}_val"
    return cleaned[:60]


def _infer_column_type(non_null_vals: list[str]) -> str:
    if not non_null_vals:
        return "string"
    lowered = [v.lower() for v in non_null_vals]
    if all(v in _BOOL_TOKENS for v in lowered):
        return "boolean"
    if all(_DATE_RE.match(v) for v in non_null_vals):
        return "date"
    if all(_INT_RE.match(v) for v in non_null_vals):
        return "integer"
    if all(_DEC_RE.match(v) for v in non_null_vals):
        return "decimal"
    return "string"


def _infer_pii_tag(header: str, non_null_vals: list[str]) -> str:
    h = header.lower()
    if "email" in h or (non_null_vals and sum(1 for v in non_null_vals if _EMAIL_RE.match(v)) >= max(1, len(non_null_vals) // 2)):
        return "email"
    if "phone" in h or "mobile" in h or (non_null_vals and sum(1 for v in non_null_vals if _PHONE_RE.match(v)) >= max(1, len(non_null_vals) // 2)):
        return "phone"
    if any(tok in h for tok in ("price", "amount", "value", "revenue", "cost", "usd")):
        return "financial"
    if any(tok in h for tok in ("id", "key", "code", "sku", "ref")):
        return "identifier"
    if any(tok in h for tok in ("name", "contact", "owner", "customer")):
        return "name"
    return "none"


def profile_staged_source(
    staged_path: str | Path,
    *,
    home: Path | None = None,
    source_format: str | None = None,
    sample_limit: int = 500,
) -> dict[str, Any]:
    """Deterministically profile a staged file without calling an LLM."""
    headers, rows, file_sha256 = staging.read_staged_rows(
        staged_path,
        home=home,
        source_format=source_format,
    )
    sample_rows = rows[:sample_limit]
    total = len(rows)
    columns: list[dict[str, Any]] = []
    candidate_keys: list[str] = []
    unknowns: list[str] = []

    for h in headers:
        raw_vals = [r.get(h) for r in sample_rows]
        non_null = [
            str(v).strip()
            for v in raw_vals
            if not coercions._is_null_token(v, coercions.DEFAULT_NULL_TOKENS)
        ]
        null_count = len(raw_vals) - len(non_null)
        null_rate = round((null_count / len(raw_vals)), 4) if raw_vals else 0.0
        distinct = len(set(non_null))
        inferred = _infer_column_type(non_null)
        pii_tag = _infer_pii_tag(h, non_null)

        if raw_vals and null_count == 0 and distinct == len(raw_vals):
            candidate_keys.append(h)
        if raw_vals and null_rate > 0.5:
            unknowns.append(f"Column {h!r} is >50% null ({null_rate:.0%}); verify whether required or optional.")
        if inferred == "string" and non_null and any(_DEC_RE.match(v) for v in non_null) and not all(_DEC_RE.match(v) for v in non_null):
            unknowns.append(f"Column {h!r} mixes numeric and text tokens; confirm decimal parsing vs string.")

        columns.append(
            {
                "source_column": h,
                "null_count": null_count,
                "null_rate": null_rate,
                "distinct_count": distinct,
                "inferred_type": inferred,
                "pii_tag": pii_tag,
                "sample_values": list(dict.fromkeys(non_null))[:5],
            }
        )

    if total > 0 and not candidate_keys:
        unknowns.append("No single non-null unique column found; select a composite natural_key.")

    return {
        "staged_path": str(staged_path),
        "source_file_sha256": file_sha256,
        "row_count": total,
        "profiled_sample_count": len(sample_rows),
        "headers": headers,
        "columns": columns,
        "candidate_natural_keys": candidate_keys,
        "unknowns": unknowns,
    }


def propose_model_draft(
    profile: dict[str, Any],
    *,
    model_id: str,
    entity_id: str,
    label: str | None = None,
    tenant_vertical: str = "smb_operations",
) -> dict[str, Any]:
    """Build a schema-validated ``data_model.v1.yaml`` draft from a deterministic profile."""
    cols = profile.get("columns") or []
    if not cols:
        raise ValueError("Cannot propose model from a profile with zero columns")

    candidates = set(profile.get("candidate_natural_keys") or [])
    fields: list[dict[str, Any]] = []
    used_names: set[str] = set()
    chosen_nk: str | None = None
    proposal_unknowns = list(profile.get("unknowns") or [])

    for idx, col in enumerate(cols, start=1):
        fname = _sanitize_identifier(col["source_column"], idx)
        while fname in used_names:
            fname = f"{fname}_{idx}"
        used_names.add(fname)

        is_nk = col["source_column"] in candidates and chosen_nk is None
        if is_nk:
            chosen_nk = fname
        nullable = False if is_nk else (col["null_count"] > 0)
        fields.append(
            {
                "name": fname,
                "type": col["inferred_type"],
                "nullable": nullable,
                "pii_tag": col.get("pii_tag") or "none",
            }
        )

    if chosen_nk is None:
        # Force first field non-nullable as a proposed draft key and record explicit unknown.
        fields[0]["nullable"] = False
        chosen_nk = fields[0]["name"]
        proposal_unknowns.append(
            f"Proposed {chosen_nk!r} as tentative natural_key; confirm uniqueness before applying."
        )

    has_pii = any(f.get("pii_tag") not in (None, "none") for f in fields)
    draft = {
        "schema_version": "customer_data.model.v1",
        "model_id": model_id,
        "version": 1,
        "tenant_vertical": tenant_vertical,
        "entities": [
            {
                "entity_id": entity_id,
                "label": label or entity_id.replace("_", " ").title(),
                "ownership_mode": "authoritative",
                "data_classification": "confidential_pii" if has_pii else "internal",
                "natural_key": [chosen_nk],
                "fields": fields,
            }
        ],
    }
    schema_registry.assert_valid_contract("data_model", draft)
    return {
        "ok": True,
        "draft_status": "proposed",
        "model": draft,
        "unknowns": proposal_unknowns,
    }


_HEADER_SYNONYMS: dict[str, tuple[str, ...]] = {
    "lead_id": ("lead_key", "lead_id"),
    "name": ("contact_name", "display_name", "name"),
    "email": ("contact_email", "email"),
    "phone": ("contact_phone", "phone"),
    "value": ("estimated_value_usd", "unit_price_usd", "value"),
    "amount": ("estimated_value_usd", "unit_price_usd", "amount"),
    "next_follow_up": ("follow_up_date",),
    "follow_up": ("follow_up_date",),
    "opt_in": ("consent_opt_in",),
    "status": ("stage", "status", "booking_status"),
    "channel": ("source_channel",),
}


def propose_mapping_draft(
    profile: dict[str, Any],
    *,
    entity_spec: dict[str, Any],
    mapping_id: str,
    source_format: str = "csv",
) -> dict[str, Any]:
    """Draft a schema-validated ``mapping.v1.yaml`` against *entity_spec*."""
    fields_list = list(entity_spec.get("fields") or [])
    fields_by_norm: dict[str, dict[str, Any]] = {}
    for f in fields_list:
        fields_by_norm[f["name"].lower()] = f
        fields_by_norm[f["name"].replace("_", "").lower()] = f

    type_to_transform = {
        "decimal": "parse_decimal",
        "integer": "parse_int",
        "boolean": "parse_bool",
        "date": "parse_date",
        "datetime": "parse_datetime",
        "enum": "enum_map",
    }

    columns_map: list[dict[str, Any]] = []
    unmatched_sources: list[str] = []
    matched_targets: set[str] = set()

    for col in profile.get("columns") or []:
        src = col["source_column"]
        norm = re.sub(r"[^a-z0-9]+", "_", src.strip().lower()).strip("_")
        target_field = fields_by_norm.get(norm) or fields_by_norm.get(norm.replace("_", ""))
        if target_field is None:
            for candidate_name in _HEADER_SYNONYMS.get(norm, ()):
                if candidate_name in fields_by_norm and candidate_name not in matched_targets:
                    target_field = fields_by_norm[candidate_name]
                    break
        if target_field is None and norm:
            fuzzy = [
                f
                for f in fields_list
                if f["name"] not in matched_targets
                and (f["name"].endswith(f"_{norm}") or f["name"].startswith(f"{norm}_"))
            ]
            if len(fuzzy) == 1:
                target_field = fuzzy[0]
        if target_field is None:
            unmatched_sources.append(src)
            continue
        tname = target_field["name"]
        matched_targets.add(tname)
        transform = type_to_transform.get(target_field["type"], "trim")
        rule: dict[str, Any] = {
            "source": src,
            "target": tname,
            "transform": transform,
            "on_error": "quarantine" if target_field.get("nullable") is False else "null",
        }
        if transform == "enum_map":
            rule["enum_map"] = {v: v for v in (target_field.get("enum_values") or [])}
        columns_map.append(rule)

    if not columns_map:
        raise ValueError("No source columns matched any field on target entity")

    mapping_doc = {
        "schema_version": "customer_data.mapping.v1",
        "mapping_id": mapping_id,
        "version": 1,
        "entity_id": entity_spec["entity_id"],
        "source_format": source_format,
        "columns": columns_map,
    }
    schema_registry.assert_valid_contract("mapping", mapping_doc)

    unmatched_required = [
        f["name"]
        for f in (entity_spec.get("fields") or [])
        if f.get("nullable") is False
        and "default" not in f
        and f["name"] not in matched_targets
    ]
    return {
        "ok": True,
        "draft_status": "proposed",
        "mapping": mapping_doc,
        "unmatched_source_columns": unmatched_sources,
        "unmatched_required_targets": unmatched_required,
    }
