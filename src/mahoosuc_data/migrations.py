"""Model registry, governed migration runner, and zero-reentry artifact exporter."""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml

from mahoosuc_data import compiler, db, paths, policy_gates, schema_registry


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


class CustomerDataModelRegistry:
    """Profile-isolated & fail-closed registry for customer data models."""

    def __init__(self, home: Path | None = None) -> None:
        self.home = paths.resolve_home(home)
        self.root = paths.customer_data_root(self.home)
        self.db_path = paths.tenant_db_path(self.home)

    def init_default_model(
        self,
        *,
        template: str = "smb_ops",
        overwrite: bool = False,
    ) -> Path:
        """Copy bundled default model YAML into ``$HERMES_HOME/customer_data/models/``."""
        safe_tpl = paths.validate_safe_id(template, "template")
        src = paths.defaults_dir() / f"{safe_tpl}.data_model.v1.yaml"
        if not src.is_file():
            raise FileNotFoundError(f"Unknown model template: {template!r}")
        dest = paths.default_model_path(self.home)
        dest.parent.mkdir(parents=True, exist_ok=True)
        if dest.exists() and not overwrite:
            return dest
        shutil.copyfile(src, dest)
        return dest

    def load_model(self, model_path: str | Path | None = None) -> dict[str, Any]:
        """Load and validate a YAML/JSON data model file strictly inside active home/stamp."""
        if model_path is None:
            target = paths.default_model_path(self.home)
        else:
            target = paths.resolve_confined_path(
                model_path,
                allowed_root=self.home,
                label="model_path",
            )
        if not target.is_file():
            raise FileNotFoundError(f"Data model file not found: {target}")
        data = yaml.safe_load(target.read_text(encoding="utf-8"))
        schema_registry.assert_valid_contract("data_model", data)
        return data

    def validate_model(
        self,
        model_doc: dict[str, Any],
        *,
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
    ) -> dict[str, Any]:
        """Validate contract schema, semantics, and PHI classification gate."""
        schema_registry.assert_valid_contract("data_model", model_doc)
        policy_gates.enforce_data_classification_gate(
            model_doc,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        return {
            "ok": True,
            "model_id": model_doc["model_id"],
            "version": model_doc["version"],
            "entity_count": len(model_doc.get("entities") or []),
        }

    def current_applied_model(self) -> dict[str, Any] | None:
        """Return the latest applied model snapshot from SQLite, or None."""
        if not self.db_path.is_file():
            return None
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            row = conn.execute(
                "SELECT model_json FROM _cd_model_snapshots ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if row is None:
                return None
            return json.loads(row["model_json"])
        except Exception:
            return None
        finally:
            conn.close()

    def list_migrations(self) -> list[dict[str, Any]]:
        """List applied migrations from ``_cd_schema_migrations``."""
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            rows = conn.execute(
                """
                SELECT id, model_id, version, plan_hash, destructive, actor, approval_id, applied_at
                FROM _cd_schema_migrations
                ORDER BY id ASC
                """
            ).fetchall()
            return [dict(r) for r in rows]
        except Exception:
            return []
        finally:
            conn.close()

    def plan_migration(
        self,
        new_model: dict[str, Any],
        *,
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
    ) -> dict[str, Any]:
        """Validate *new_model*, enforce PHI gate, and compute migration plan vs current DB."""
        self.validate_model(
            new_model,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        current = self.current_applied_model()
        return compiler.diff_models(current, new_model)

    def _snapshot_db_before_migration(self, plan_hash: str) -> Path | None:
        if not self.db_path.is_file():
            return None
        snap_dir = paths.snapshots_dir(self.home)
        snap_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        snap_path = snap_dir / f"tenant_{stamp}_{plan_hash[:12]}.db"
        shutil.copyfile(self.db_path, snap_path)
        return snap_path

    def _emit_capability_evidence(self, record: dict[str, Any]) -> None:
        ev_path = paths.capabilities_evidence_path(self.home)
        ev_path.parent.mkdir(parents=True, exist_ok=True)
        with ev_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, sort_keys=True) + "\n")

    def apply_migration(
        self,
        new_model: dict[str, Any],
        *,
        approval_record: dict[str, Any] | None = None,
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
        business: str | None = None,
    ) -> dict[str, Any]:
        """Validate, autonomy-gate, snapshot, and atomically apply schema migration."""
        plan = self.plan_migration(
            new_model,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        if not plan["has_changes"]:
            return {
                "ok": True,
                "applied": False,
                "noop": True,
                "plan_hash": plan["plan_hash"],
                "model_id": new_model["model_id"],
                "version": new_model["version"],
            }

        verdict = policy_gates.enforce_schema_apply_gate(
            plan["plan_hash"],
            approval_record=approval_record,
            destructive=bool(plan["destructive"]),
            business=business,
        )

        snapshot_path = self._snapshot_db_before_migration(plan["plan_hash"])
        now = _utc_now_iso()
        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)
            with conn:
                for stmt in plan["sqlite_sql"]:
                    conn.execute(stmt)
                conn.execute(
                    """
                    INSERT INTO _cd_schema_migrations (
                        model_id, version, plan_hash, destructive, actor, approval_id,
                        applied_at, sqlite_sql_json, postgres_sql_json
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        new_model["model_id"],
                        int(new_model["version"]),
                        plan["plan_hash"],
                        1 if plan["destructive"] else 0,
                        verdict["actor"],
                        verdict["approval_id"],
                        now,
                        json.dumps(plan["sqlite_sql"]),
                        json.dumps(plan["postgres_sql"]),
                    ),
                )
                conn.execute(
                    """
                    INSERT INTO _cd_model_snapshots (
                        model_id, version, plan_hash, model_json, created_at
                    ) VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        new_model["model_id"],
                        int(new_model["version"]),
                        plan["plan_hash"],
                        json.dumps(new_model, sort_keys=True),
                        now,
                    ),
                )
        finally:
            conn.close()

        self._emit_capability_evidence(
            {
                "event": "customer_data.schema.apply",
                "timestamp": now,
                "model_id": new_model["model_id"],
                "version": new_model["version"],
                "plan_hash": plan["plan_hash"],
                "destructive": plan["destructive"],
                "actor": verdict["actor"],
                "approval_id": verdict["approval_id"],
            }
        )
        return {
            "ok": True,
            "applied": True,
            "noop": False,
            "model_id": new_model["model_id"],
            "version": new_model["version"],
            "plan_hash": plan["plan_hash"],
            "destructive": plan["destructive"],
            "snapshot_path": str(snapshot_path) if snapshot_path else None,
            "verdict": verdict,
            "statements_executed": len(plan["sqlite_sql"]),
        }

    def export_artifacts(
        self,
        model_doc: dict[str, Any],
        *,
        out_dir: str | Path | None = None,
    ) -> dict[str, Any]:
        """Export ERD, data dictionary, entity JSON schemas, and UI form schemas."""
        schema_registry.assert_valid_contract("data_model", model_doc)
        compiled_root = paths.compiled_dir(self.home)
        if out_dir is None:
            target_dir = compiled_root
        else:
            target_dir = paths.resolve_confined_path(
                out_dir,
                allowed_root=compiled_root,
                label="out_dir",
                allow_root=True,
            )
        target_dir.mkdir(parents=True, exist_ok=True)
        schemas_out = target_dir / "entity-schemas"
        schemas_out.mkdir(parents=True, exist_ok=True)

        erd_path = target_dir / "erd.mmd"
        erd_path.write_text(compiler.compile_mermaid_erd(model_doc), encoding="utf-8")

        dict_path = target_dir / "data-dictionary.md"
        dict_path.write_text(compiler.compile_data_dictionary_md(model_doc), encoding="utf-8")

        entity_schemas = compiler.compile_entity_json_schemas(model_doc)
        written_schemas: list[str] = []
        for eid, schema_obj in entity_schemas.items():
            s_path = schemas_out / f"{eid}.schema.json"
            s_path.write_text(json.dumps(schema_obj, indent=2) + "\n", encoding="utf-8")
            written_schemas.append(str(s_path))

        ui_path = target_dir / "ui-schemas.json"
        ui_path.write_text(
            json.dumps(compiler.compile_ui_form_schemas(model_doc), indent=2) + "\n",
            encoding="utf-8",
        )

        return {
            "ok": True,
            "erd_path": str(erd_path),
            "data_dictionary_path": str(dict_path),
            "entity_schema_paths": written_schemas,
            "ui_schemas_path": str(ui_path),
        }
