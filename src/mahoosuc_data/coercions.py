"""Deterministic typed coercions & row mapping with O2 NULL honesty."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from mahoosuc_data.hashing import compute_plan_hash

DEFAULT_NULL_TOKENS: frozenset[str] = frozenset({"", "null", "none", "n/a", "na", "tbd", "-"})
_DEFAULT_DATE_FORMATS: tuple[str, ...] = ("%Y-%m-%d", "%m/%d/%Y", "%Y/%m/%d", "%m-%d-%Y")
_DEFAULT_DATETIME_FORMATS: tuple[str, ...] = (
    "%Y-%m-%dT%H:%M:%SZ",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%m/%d/%Y %H:%M:%S",
    "%m/%d/%Y %H:%M",
)


class CoercionError(ValueError):
    """Raised when a source cell fails deterministic coercion."""

    def __init__(self, code: str, field: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.field = field
        self.message = message


def _is_null_token(value: Any, null_tokens: frozenset[str]) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return value.strip().lower() in null_tokens
    return False


def coerce_value(value: Any, col_rule: dict[str, Any]) -> Any:
    """Apply a single declarative mapping rule to *value*."""
    target = str(col_rule["target"])
    transform = str(col_rule["transform"])
    raw_nulls = col_rule.get("null_tokens")
    null_tokens = (
        frozenset(str(t).strip().lower() for t in raw_nulls)
        if raw_nulls is not None
        else DEFAULT_NULL_TOKENS
    )

    if transform == "drop":
        return None

    if transform == "default_if_empty":
        if _is_null_token(value, null_tokens):
            return col_rule.get("default_value")
        return str(value).strip() if isinstance(value, str) else value

    if _is_null_token(value, null_tokens):
        return None

    if transform == "identity":
        return value
    if transform == "trim":
        return str(value).strip()
    if transform == "lowercase":
        return str(value).strip().lower()
    if transform == "uppercase":
        return str(value).strip().upper()

    if transform == "parse_decimal":
        if isinstance(value, bool):
            raise CoercionError("invalid_decimal", target, f"Boolean {value!r} is not a decimal")
        if isinstance(value, (int, float, Decimal)):
            return float(Decimal(str(value)))
        cleaned = re.sub(r"[\s$,]", "", str(value).strip())
        try:
            return float(Decimal(cleaned))
        except (InvalidOperation, ValueError) as exc:
            raise CoercionError("invalid_decimal", target, f"Invalid decimal {value!r}") from exc

    if transform == "parse_int":
        if isinstance(value, bool):
            raise CoercionError("invalid_int", target, f"Boolean {value!r} is not an integer")
        if isinstance(value, int):
            return value
        cleaned = re.sub(r"[\s,]", "", str(value).strip())
        try:
            dec = Decimal(cleaned)
            if dec != int(dec):
                raise ValueError("non-integer fractional value")
            return int(dec)
        except (InvalidOperation, ValueError) as exc:
            raise CoercionError("invalid_int", target, f"Invalid integer {value!r}") from exc

    if transform == "parse_bool":
        if isinstance(value, bool):
            return 1 if value else 0
        text = str(value).strip().lower()
        if text in {"true", "1", "yes", "y", "on"}:
            return 1
        if text in {"false", "0", "no", "n", "off"}:
            return 0
        raise CoercionError("invalid_bool", target, f"Invalid boolean {value!r}")

    if transform == "parse_date":
        text = str(value).strip()
        fmts = tuple(col_rule.get("date_formats") or _DEFAULT_DATE_FORMATS)
        for fmt in fmts:
            try:
                return datetime.strptime(text, fmt).date().isoformat()
            except ValueError:
                continue
        try:
            return datetime.fromisoformat(text.replace("Z", "+00:00")).date().isoformat()
        except ValueError as exc:
            raise CoercionError("invalid_date", target, f"Invalid date {value!r}") from exc

    if transform == "parse_datetime":
        text = str(value).strip()
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.astimezone(timezone.utc).isoformat()
        except ValueError:
            pass
        fmts = tuple(col_rule.get("date_formats") or _DEFAULT_DATETIME_FORMATS)
        for fmt in fmts:
            try:
                dt = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
                return dt.isoformat()
            except ValueError:
                continue
        raise CoercionError("invalid_datetime", target, f"Invalid datetime {value!r}")

    if transform == "enum_map":
        emap = {str(k).strip().lower(): v for k, v in (col_rule.get("enum_map") or {}).items()}
        key = str(value).strip().lower()
        if key not in emap:
            raise CoercionError("invalid_enum_map", target, f"Unmapped enum value {value!r}")
        return emap[key]

    raise CoercionError("unsupported_transform", target, f"Unsupported transform {transform!r}")


def _normalize_storage_value(value: Any, field_spec: dict[str, Any]) -> Any:
    if value is None:
        return None
    ftype = field_spec["type"]
    if ftype == "boolean":
        return 1 if bool(value) else 0
    if ftype == "json" and not isinstance(value, str):
        return json.dumps(value, sort_keys=True)
    return value


def apply_mapping_row(
    raw_row: dict[str, Any],
    *,
    mapping_doc: dict[str, Any],
    entity_spec: dict[str, Any],
) -> tuple[dict[str, Any] | None, list[dict[str, str]]]:
    """Transform and validate *raw_row* against *mapping_doc* and *entity_spec*."""
    fields_by_name = {f["name"]: f for f in (entity_spec.get("fields") or [])}
    mapped: dict[str, Any] = {}
    errors: list[dict[str, str]] = []

    for rule in mapping_doc.get("columns") or []:
        if rule.get("transform") == "drop":
            continue
        src = str(rule["source"])
        target = str(rule["target"])
        if target not in fields_by_name:
            continue
        on_error = str(rule.get("on_error") or "quarantine")
        raw_val = raw_row.get(src)
        try:
            coerced = coerce_value(raw_val, rule)
            mapped[target] = _normalize_storage_value(coerced, fields_by_name[target])
        except CoercionError as exc:
            if on_error == "fail_batch":
                raise
            if on_error == "null":
                mapped[target] = None
            else:
                errors.append(
                    {
                        "code": exc.code,
                        "field": target,
                        "message": exc.message,
                    }
                )

    # Apply entity defaults and enforce nullable=false + enum constraints.
    for fname, fspec in fields_by_name.items():
        val = mapped.get(fname)
        if val is None and "default" in fspec and fspec["default"] is not None:
            val = _normalize_storage_value(fspec["default"], fspec)
            mapped[fname] = val

        is_empty_required = val is None or (isinstance(val, str) and not val.strip())
        if fspec.get("nullable") is False and is_empty_required:
            if not any(e["field"] == fname for e in errors):
                errors.append(
                    {
                        "code": "missing_required_field",
                        "field": fname,
                        "message": f"Required field {fname!r} is missing or null",
                    }
                )
        elif val is not None and fspec.get("type") == "enum":
            allowed = set(fspec.get("enum_values") or [])
            if str(val) not in allowed:
                errors.append(
                    {
                        "code": "invalid_enum_value",
                        "field": fname,
                        "message": f"Value {val!r} not in allowed enum {sorted(allowed)}",
                    }
                )

    if errors:
        return None, errors

    nk_parts = [str(mapped[k]) for k in (entity_spec.get("natural_key") or [])]
    natural_key = f"{entity_spec['entity_id']}:" + "|".join(nk_parts)
    row_hash = compute_plan_hash(mapped)
    return {
        "_natural_key": natural_key,
        "_row_hash": row_hash,
        "fields": mapped,
    }, []
