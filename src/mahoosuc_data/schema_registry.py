"""Draft 2020-12 JSON Schema & semantic validators for customer_data contracts."""

from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

SCHEMAS_DIR = Path(__file__).resolve().parent / "schemas"

SCHEMA_FILES: dict[str, str] = {
    "data_model": "data_model.v1.schema.json",
    "mapping": "mapping.v1.schema.json",
    "sync_job": "sync_job.v1.schema.json",
}

_SQL_RESERVED_IDENTIFIERS: frozenset[str] = frozenset(
    {
        "select",
        "table",
        "index",
        "user",
        "order",
        "group",
        "where",
        "from",
        "join",
        "drop",
        "alter",
        "create",
        "insert",
        "update",
        "delete",
        "primary",
        "key",
        "values",
        "constraint",
        "references",
    }
)


@lru_cache(maxsize=16)
def load_schema(kind: str) -> dict[str, Any]:
    """Load one frozen JSON schema by contract kind."""
    filename = SCHEMA_FILES.get(kind)
    if filename is None:
        raise KeyError(f"Unknown schema kind: {kind!r}")
    path = SCHEMAS_DIR / filename
    return json.loads(path.read_text(encoding="utf-8"))


def validate_contract(kind: str, payload: Any) -> list[str]:
    """Validate *payload* against Draft 2020-12 schema and semantic invariants."""
    schema = load_schema(kind)
    validator = Draft202012Validator(schema)
    problems: list[str] = []
    for err in sorted(validator.iter_errors(payload), key=lambda e: list(e.path)):
        path = ".".join(str(p) for p in err.path) or "<root>"
        problems.append(f"{path}: {err.message}")

    if not problems and kind == "data_model" and isinstance(payload, dict):
        problems.extend(_validate_data_model_semantics(payload))
    return problems


def _validate_data_model_semantics(model: dict[str, Any]) -> list[str]:
    problems: list[str] = []
    entities = model.get("entities") or []
    entity_ids: list[str] = []
    seen_entities: set[str] = set()

    for idx, entity in enumerate(entities):
        eid = str(entity.get("entity_id") or "")
        if eid in seen_entities:
            problems.append(f"entities[{idx}].entity_id: duplicate entity_id {eid!r}")
        seen_entities.add(eid)
        if eid.lower() in _SQL_RESERVED_IDENTIFIERS:
            problems.append(f"entities[{idx}].entity_id: {eid!r} is a reserved SQL identifier")
        if eid.startswith("_"):
            problems.append(f"entities[{idx}].entity_id: {eid!r} cannot start with '_'")
        entity_ids.append(eid)

    entity_id_set = set(entity_ids)

    for idx, entity in enumerate(entities):
        eid = entity.get("entity_id")
        fields = entity.get("fields") or []
        field_map: dict[str, dict[str, Any]] = {}
        for f_idx, fld in enumerate(fields):
            fname = str(fld.get("name") or "")
            if fname.startswith("_"):
                problems.append(
                    f"entities[{idx}].fields[{f_idx}].name: {fname!r} uses reserved '_' provenance prefix"
                )
            if fname.lower() in _SQL_RESERVED_IDENTIFIERS:
                problems.append(
                    f"entities[{idx}].fields[{f_idx}].name: {fname!r} is a reserved SQL identifier"
                )
            if fname in field_map:
                problems.append(
                    f"entities[{idx}].fields[{f_idx}].name: duplicate field {fname!r} on {eid!r}"
                )
            field_map[fname] = fld

            ftype = fld.get("type")
            if ftype == "enum" and not (fld.get("enum_values") or []):
                problems.append(
                    f"entities[{idx}].fields[{f_idx}]: enum field {fname!r} requires non-empty enum_values"
                )
            if ftype == "ref":
                ref_entity = fld.get("ref_entity")
                if not ref_entity or ref_entity not in entity_id_set:
                    problems.append(
                        f"entities[{idx}].fields[{f_idx}]: ref field {fname!r} references unknown entity {ref_entity!r}"
                    )

        natural_key = entity.get("natural_key") or []
        for key_col in natural_key:
            fld = field_map.get(key_col)
            if fld is None:
                problems.append(
                    f"entities[{idx}].natural_key: key field {key_col!r} does not exist in {eid!r}.fields"
                )
            elif fld.get("nullable") is not False:
                problems.append(
                    f"entities[{idx}].natural_key: key field {key_col!r} in {eid!r} must have nullable=false"
                )

        for r_idx, rel in enumerate(entity.get("relationships") or []):
            target = rel.get("target_entity")
            src_field = rel.get("source_field")
            if target not in entity_id_set:
                problems.append(
                    f"entities[{idx}].relationships[{r_idx}]: target_entity {target!r} does not exist"
                )
            if src_field not in field_map:
                problems.append(
                    f"entities[{idx}].relationships[{r_idx}]: source_field {src_field!r} not in {eid!r}.fields"
                )

    return problems


def assert_valid_contract(kind: str, payload: Any) -> None:
    """Raise ValueError when *payload* violates its frozen JSON schema or semantics."""
    problems = validate_contract(kind, payload)
    if problems:
        raise ValueError(f"Invalid {kind} payload: " + "; ".join(problems))


def _load_yaml_contract(kind: str, path: Path) -> dict[str, Any]:
    import yaml

    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    assert_valid_contract(kind, data)
    return data


def load_model_file(path: Path) -> dict[str, Any]:
    """Load and validate a ``data_model.v1`` YAML/JSON file."""
    return _load_yaml_contract("data_model", path)


def load_mapping_file(path: Path) -> dict[str, Any]:
    """Load and validate a ``mapping.v1`` YAML/JSON file."""
    return _load_yaml_contract("mapping", path)


def load_sync_job_file(path: Path) -> dict[str, Any]:
    """Load and validate a ``sync_job.v1`` YAML/JSON file."""
    return _load_yaml_contract("sync_job", path)


def load_default_smb_leads_mapping() -> dict[str, Any]:
    """Load the bundled starter CSV leads mapping."""
    return load_mapping_file(Path(__file__).resolve().parent / "defaults" / "smb_leads.mapping.v1.yaml")


def load_default_smb_file_drop_job() -> dict[str, Any]:
    """Load the bundled starter file-drop sync job."""
    return load_sync_job_file(Path(__file__).resolve().parent / "defaults" / "smb_file_drop.sync_job.v1.yaml")
