"""Dual-dialect DDL compiler, model differ, and zero-reentry artifact generators."""

from __future__ import annotations

import json
from typing import Any

from mahoosuc_data.hashing import compute_plan_hash

PROVENANCE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_natural_key", "TEXT NOT NULL UNIQUE"),
    ("_source_id", "TEXT NOT NULL"),
    ("_external_id", "TEXT"),
    ("_row_hash", "TEXT NOT NULL"),
    ("_ingested_at", "TEXT NOT NULL"),
    ("_updated_at", "TEXT NOT NULL"),
    ("_sync_run_id", "TEXT"),
    ("_tombstoned_at", "TEXT"),
)


def _sql_literal(value: Any, field_type: str, dialect: str) -> str:
    if value is None:
        return "NULL"
    if field_type == "boolean":
        truthy = bool(value)
        if dialect == "postgres":
            return "TRUE" if truthy else "FALSE"
        return "1" if truthy else "0"
    if field_type in ("integer", "decimal") and isinstance(value, (int, float)) and not isinstance(value, bool):
        return str(value)
    if field_type == "json" and not isinstance(value, str):
        text = json.dumps(value, sort_keys=True)
    else:
        text = str(value)
    escaped = text.replace("'", "''")
    return f"'{escaped}'"


def _column_sql_type(field: dict[str, Any], dialect: str) -> str:
    ftype = str(field["type"])
    if dialect == "postgres":
        mapping = {
            "string": "TEXT",
            "enum": "TEXT",
            "date": "TEXT",
            "datetime": "TEXT",
            "ref": "TEXT",
            "integer": "BIGINT",
            "decimal": "NUMERIC",
            "boolean": "BOOLEAN",
            "json": "JSONB",
        }
    else:
        mapping = {
            "string": "TEXT",
            "enum": "TEXT",
            "date": "TEXT",
            "datetime": "TEXT",
            "ref": "TEXT",
            "integer": "INTEGER",
            "decimal": "REAL",
            "boolean": "INTEGER",
            "json": "TEXT",
        }
    return mapping[ftype]


def _column_definition(field: dict[str, Any], dialect: str) -> str:
    fname = field["name"]
    ftype = field["type"]
    sql_type = _column_sql_type(field, dialect)
    parts = [fname, sql_type]
    if field.get("nullable") is False:
        parts.append("NOT NULL")
    if "default" in field and field["default"] is not None:
        parts.append(f"DEFAULT {_sql_literal(field['default'], ftype, dialect)}")
    if ftype == "boolean" and dialect == "sqlite":
        parts.append(f"CHECK ({fname} IN (0, 1))")
    elif ftype == "enum":
        allowed = ", ".join(_sql_literal(v, "string", dialect) for v in (field.get("enum_values") or []))
        parts.append(f"CHECK ({fname} IN ({allowed}))")
    return " ".join(parts)


def compile_entity_create_ddl(
    entity: dict[str, Any],
    dialect: str = "sqlite",
    *,
    table_name_override: str | None = None,
) -> list[str]:
    """Compile CREATE TABLE + provenance indexes for one entity."""
    if dialect not in ("sqlite", "postgres"):
        raise ValueError(f"Unsupported SQL dialect: {dialect!r}")
    table_name = table_name_override or entity["entity_id"]
    pk_def = "_id INTEGER PRIMARY KEY" if dialect == "sqlite" else "_id BIGSERIAL PRIMARY KEY"
    cols: list[str] = [pk_def]
    cols.extend(f"{name} {defn}" for name, defn in PROVENANCE_COLUMNS)
    for field in entity.get("fields") or []:
        cols.append(_column_definition(field, dialect))

    create_stmt = f"CREATE TABLE IF NOT EXISTS {table_name} (\n  " + ",\n  ".join(cols) + "\n)"
    stmts = [create_stmt]
    if table_name_override is None:
        stmts.append(
            f"CREATE INDEX IF NOT EXISTS idx_{table_name}_tombstoned ON {table_name}(_tombstoned_at)"
        )
        stmts.append(
            f"CREATE INDEX IF NOT EXISTS idx_{table_name}_source ON {table_name}(_source_id)"
        )
    return stmts


def compile_model_ddl(model_doc: dict[str, Any], dialect: str = "sqlite") -> list[str]:
    """Compile full DDL statements for all entities in *model_doc*."""
    stmts: list[str] = []
    for entity in model_doc.get("entities") or []:
        stmts.extend(compile_entity_create_ddl(entity, dialect))
    return stmts


def _sqlite_rebuild_entity_sql(
    old_entity: dict[str, Any],
    new_entity: dict[str, Any],
) -> list[str]:
    eid = new_entity["entity_id"]
    temp_name = f"__cd_rebuild_{eid}"
    old_names = {f["name"] for f in (old_entity.get("fields") or [])}
    new_fields = new_entity.get("fields") or []

    stmts = [f"DROP TABLE IF EXISTS {temp_name}"]
    stmts.extend(compile_entity_create_ddl(new_entity, "sqlite", table_name_override=temp_name))

    prov_cols = [name for name, _ in PROVENANCE_COLUMNS]
    common_biz_cols = [f["name"] for f in new_fields if f["name"] in old_names]
    copy_cols = prov_cols + common_biz_cols
    cols_csv = ", ".join(copy_cols)
    stmts.append(f"INSERT INTO {temp_name} ({cols_csv}) SELECT {cols_csv} FROM {eid}")
    stmts.append(f"DROP TABLE {eid}")
    stmts.append(f"ALTER TABLE {temp_name} RENAME TO {eid}")
    stmts.append(f"CREATE INDEX IF NOT EXISTS idx_{eid}_tombstoned ON {eid}(_tombstoned_at)")
    stmts.append(f"CREATE INDEX IF NOT EXISTS idx_{eid}_source ON {eid}(_source_id)")
    return stmts


def diff_models(old_model: dict[str, Any] | None, new_model: dict[str, Any]) -> dict[str, Any]:
    """Compute structured diff, destructive flags, dual-dialect SQL, and canonical plan_hash."""
    old_entities = {e["entity_id"]: e for e in (old_model.get("entities") or [])} if old_model else {}
    new_entities = {e["entity_id"]: e for e in (new_model.get("entities") or [])}

    added_entities: list[str] = []
    removed_entities: list[str] = []
    modified_entities: list[dict[str, Any]] = []
    destructive_reasons: list[str] = []
    sqlite_sql: list[str] = []
    postgres_sql: list[str] = []

    for eid, entity in new_entities.items():
        if eid not in old_entities:
            added_entities.append(eid)
            sqlite_sql.extend(compile_entity_create_ddl(entity, "sqlite"))
            postgres_sql.extend(compile_entity_create_ddl(entity, "postgres"))

    for eid in old_entities:
        if eid not in new_entities:
            removed_entities.append(eid)
            destructive_reasons.append(f"drop entity {eid!r}")
            sqlite_sql.append(f"DROP TABLE IF EXISTS {eid}")
            postgres_sql.append(f"DROP TABLE IF EXISTS {eid} CASCADE")

    for eid, new_e in new_entities.items():
        if eid not in old_entities:
            continue
        old_e = old_entities[eid]
        old_fields = {f["name"]: f for f in (old_e.get("fields") or [])}
        new_fields = {f["name"]: f for f in (new_e.get("fields") or [])}

        added_cols: list[str] = []
        removed_cols: list[str] = []
        changed_cols: list[dict[str, Any]] = []
        entity_destructive = False

        if list(old_e.get("natural_key") or []) != list(new_e.get("natural_key") or []):
            entity_destructive = True
            destructive_reasons.append(f"{eid}: natural_key changed")

        for fname, nf in new_fields.items():
            if fname not in old_fields:
                added_cols.append(fname)
                if nf.get("nullable") is False and "default" not in nf:
                    entity_destructive = True
                    destructive_reasons.append(
                        f"{eid}: add non-nullable field {fname!r} without default"
                    )
            else:
                of = old_fields[fname]
                reasons: list[str] = []
                if of.get("type") != nf.get("type"):
                    entity_destructive = True
                    reasons.append(f"type {of.get('type')} -> {nf.get('type')}")
                    destructive_reasons.append(f"{eid}.{fname}: type changed {of.get('type')} -> {nf.get('type')}")
                if of.get("nullable") is True and nf.get("nullable") is False:
                    entity_destructive = True
                    reasons.append("nullable true -> false")
                    destructive_reasons.append(f"{eid}.{fname}: tightened nullable=true -> false")
                if of.get("type") == "enum" and nf.get("type") == "enum":
                    old_vals = set(of.get("enum_values") or [])
                    new_vals = set(nf.get("enum_values") or [])
                    removed_vals = sorted(old_vals - new_vals)
                    if removed_vals:
                        entity_destructive = True
                        reasons.append(f"enum removed {removed_vals}")
                        destructive_reasons.append(f"{eid}.{fname}: enum values removed {removed_vals}")
                    elif new_vals != old_vals:
                        reasons.append("enum expanded")
                if reasons:
                    changed_cols.append({"field": fname, "changes": reasons})

        for fname in old_fields:
            if fname not in new_fields:
                removed_cols.append(fname)
                entity_destructive = True
                destructive_reasons.append(f"{eid}: drop field {fname!r}")

        if added_cols or removed_cols or changed_cols or entity_destructive:
            modified_entities.append(
                {
                    "entity_id": eid,
                    "added_fields": added_cols,
                    "removed_fields": removed_cols,
                    "changed_fields": changed_cols,
                }
            )
            if not removed_cols and not changed_cols and not entity_destructive:
                for fname in added_cols:
                    nf = new_fields[fname]
                    sqlite_sql.append(
                        f"ALTER TABLE {eid} ADD COLUMN {_column_definition(nf, 'sqlite')}"
                    )
                    postgres_sql.append(
                        f"ALTER TABLE {eid} ADD COLUMN IF NOT EXISTS {_column_definition(nf, 'postgres')}"
                    )
            else:
                sqlite_sql.extend(_sqlite_rebuild_entity_sql(old_e, new_e))
                for fname in removed_cols:
                    postgres_sql.append(f"ALTER TABLE {eid} DROP COLUMN IF EXISTS {fname}")
                for fname in added_cols:
                    nf = new_fields[fname]
                    postgres_sql.append(
                        f"ALTER TABLE {eid} ADD COLUMN IF NOT EXISTS {_column_definition(nf, 'postgres')}"
                    )
                for ch in changed_cols:
                    fname = ch["field"]
                    nf = new_fields[fname]
                    postgres_sql.append(
                        f"ALTER TABLE {eid} ALTER COLUMN {fname} TYPE {_column_sql_type(nf, 'postgres')}"
                    )

    destructive = bool(destructive_reasons)
    plan_payload = {
        "model_id": new_model["model_id"],
        "from_version": old_model["version"] if old_model else 0,
        "to_version": new_model["version"],
        "added_entities": added_entities,
        "removed_entities": removed_entities,
        "modified_entities": modified_entities,
        "destructive": destructive,
        "sqlite_sql": sqlite_sql,
        "postgres_sql": postgres_sql,
    }
    plan_hash = compute_plan_hash(plan_payload)
    return {
        **plan_payload,
        "destructive_reasons": destructive_reasons,
        "has_changes": bool(sqlite_sql),
        "plan_hash": plan_hash,
    }


def compile_mermaid_erd(model_doc: dict[str, Any]) -> str:
    """Render a deterministic Mermaid ER diagram for *model_doc*."""
    lines = ["erDiagram"]
    for entity in model_doc.get("entities") or []:
        eid = entity["entity_id"]
        lines.append(f"  {eid} {{")
        lines.append("    string _natural_key PK")
        nk = set(entity.get("natural_key") or [])
        for field in entity.get("fields") or []:
            suffix = " UK" if field["name"] in nk else (" FK" if field["type"] == "ref" else "")
            lines.append(f"    {field['type']} {field['name']}{suffix}")
        lines.append("  }")
    for entity in model_doc.get("entities") or []:
        eid = entity["entity_id"]
        for rel in entity.get("relationships") or []:
            card = rel["cardinality"]
            arrow = "}o--||" if card == "N:1" else ("||--o{" if card == "1:N" else "}o--o{")
            lines.append(f"  {eid} {arrow} {rel['target_entity']} : {rel['name']}")
    return "\n".join(lines) + "\n"


def compile_data_dictionary_md(model_doc: dict[str, Any]) -> str:
    """Render a Markdown data dictionary document from *model_doc*."""
    lines = [
        f"# Data Dictionary — `{model_doc['model_id']}` (v{model_doc['version']})",
        "",
        f"- **Vertical:** `{model_doc['tenant_vertical']}`",
        "",
    ]
    for entity in model_doc.get("entities") or []:
        lines.append(f"## `{entity['entity_id']}` — {entity['label']}")
        lines.append("")
        lines.append(
            f"- **Ownership:** `{entity['ownership_mode']}` | "
            f"**Classification:** `{entity['data_classification']}` | "
            f"**Natural Key:** `{', '.join(entity['natural_key'])}`"
        )
        lines.append("")
        lines.append("| Field | Type | Nullable | PII Tag | Description |")
        lines.append("|---|---|---|---|---|")
        for f in entity.get("fields") or []:
            lines.append(
                f"| `{f['name']}` | `{f['type']}` | `{f['nullable']}` | "
                f"`{f.get('pii_tag') or 'none'}` | {f.get('description') or ''} |"
            )
        lines.append("")
    return "\n".join(lines)


def compile_entity_json_schemas(model_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Compile per-entity Draft 2020-12 record JSON schemas."""
    type_map = {
        "string": "string",
        "enum": "string",
        "date": "string",
        "datetime": "string",
        "ref": "string",
        "integer": "integer",
        "decimal": "number",
        "boolean": "boolean",
        "json": ["object", "array", "string", "number", "boolean", "null"],
    }
    schemas: dict[str, dict[str, Any]] = {}
    for entity in model_doc.get("entities") or []:
        props: dict[str, Any] = {}
        required: list[str] = []
        for f in entity.get("fields") or []:
            base_t = type_map[f["type"]]
            if f["nullable"] and isinstance(base_t, str):
                prop: dict[str, Any] = {"type": [base_t, "null"]}
            else:
                prop = {"type": base_t}
            if f["type"] == "enum":
                prop["enum"] = list(f.get("enum_values") or [])
            if f["type"] == "date":
                prop["format"] = "date"
            if f["type"] == "datetime":
                prop["format"] = "date-time"
            props[f["name"]] = prop
            if not f["nullable"] and "default" not in f:
                required.append(f["name"])
        schemas[entity["entity_id"]] = {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            "$id": f"customer_data.{model_doc['model_id']}.{entity['entity_id']}.v{model_doc['version']}",
            "title": entity["label"],
            "type": "object",
            "additionalProperties": False,
            "required": required,
            "properties": props,
        }
    return schemas


def compile_ui_form_schemas(model_doc: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Compile Customer Portal form & table schemas from *model_doc*."""
    out: dict[str, dict[str, Any]] = {}
    for entity in model_doc.get("entities") or []:
        share = entity.get("share_policy") or {}
        out[entity["entity_id"]] = {
            "entity_id": entity["entity_id"],
            "label": entity["label"],
            "ownership_mode": entity["ownership_mode"],
            "data_classification": entity["data_classification"],
            "natural_key": list(entity["natural_key"]),
            "visible_fields": list(share.get("customer_visible_fields") or [f["name"] for f in entity["fields"]]),
            "redacted_fields": list(share.get("external_redact_fields") or []),
            "fields": [
                {
                    "name": f["name"],
                    "type": f["type"],
                    "required": not f["nullable"],
                    "enum_values": list(f.get("enum_values") or []),
                    "ref_entity": f.get("ref_entity"),
                }
                for f in entity.get("fields") or []
            ],
        }
    return out
