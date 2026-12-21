"""6-stage deterministic batch importer with dry-run, quarantine replay, and reconciliation."""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from mahoosuc_data import coercions, db, paths, policy_gates, schema_registry, staging
from mahoosuc_data.migrations import CustomerDataModelRegistry


class ReconciliationError(RuntimeError):
    """Raised when source row count disagrees with inserted + updated + skipped + quarantined."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _verify_reconciliation_invariant(
    total_source_rows: int,
    inserted: int,
    updated: int,
    skipped: int,
    quarantined: int,
) -> None:
    accounted = inserted + updated + skipped + quarantined
    if accounted != total_source_rows:
        raise ReconciliationError(
            f"Import reconciliation mismatch: source={total_source_rows}, "
            f"accounted={accounted} (ins={inserted}, upd={updated}, skip={skipped}, quar={quarantined})"
        )


def _upsert_mapped_row(
    conn,
    *,
    entity_id: str,
    mapped_row: dict[str, Any],
    source_id: str,
    run_id: str,
    now: str,
    existing_hash: str | None,
    mode: str,
) -> str:
    nk = mapped_row["_natural_key"]
    rhash = mapped_row["_row_hash"]
    biz_fields = mapped_row["fields"]

    if existing_hash is not None:
        if mode == "insert_only" or existing_hash == rhash:
            return "skipped"
        set_clauses = [
            "_source_id = ?",
            "_row_hash = ?",
            "_updated_at = ?",
            "_sync_run_id = ?",
            "_tombstoned_at = NULL",
        ]
        params: list[Any] = [source_id, rhash, now, run_id]
        for col_name, col_val in biz_fields.items():
            set_clauses.append(f"{col_name} = ?")
            params.append(col_val)
        params.append(nk)
        conn.execute(
            f"UPDATE {entity_id} SET {', '.join(set_clauses)} WHERE _natural_key = ?",
            params,
        )
        return "updated"

    cols = [
        "_natural_key",
        "_source_id",
        "_row_hash",
        "_ingested_at",
        "_updated_at",
        "_sync_run_id",
        "_tombstoned_at",
        *biz_fields.keys(),
    ]
    placeholders = ", ".join("?" for _ in cols)
    values = [nk, source_id, rhash, now, now, run_id, None, *biz_fields.values()]
    conn.execute(
        f"INSERT INTO {entity_id} ({', '.join(cols)}) VALUES ({placeholders})",
        values,
    )
    return "inserted"


class CustomerDataImporter:
    """Profile-isolated 6-stage deterministic data importer."""

    def __init__(self, home: Path | None = None) -> None:
        self.home = paths.resolve_home(home)
        self.registry = CustomerDataModelRegistry(home=self.home)
        self.db_path = paths.tenant_db_path(self.home)

    def _resolve_active_entity(
        self,
        *,
        mapping_doc: dict[str, Any],
        entity_id: str | None,
        isolation_tier: str | None,
        baa_attested: bool | None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        schema_registry.assert_valid_contract("mapping", mapping_doc)
        model_doc = self.registry.current_applied_model()
        if model_doc is None:
            raise ValueError("No customer data model applied yet; run `hermes data model apply` first.")
        policy_gates.enforce_data_classification_gate(
            model_doc,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        target_eid = entity_id or mapping_doc["entity_id"]
        if target_eid != mapping_doc["entity_id"]:
            raise ValueError(
                f"Mapping entity_id {mapping_doc['entity_id']!r} does not match requested entity {target_eid!r}"
            )
        entity_spec = next(
            (e for e in (model_doc.get("entities") or []) if e["entity_id"] == target_eid),
            None,
        )
        if entity_spec is None:
            raise ValueError(f"Entity {target_eid!r} not found in active model {model_doc['model_id']!r}")
        return model_doc, entity_spec

    def _existing_hashes(self, entity_id: str) -> dict[str, str]:
        if not self.db_path.is_file():
            return {}
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            rows = conn.execute(
                f"SELECT _natural_key, _row_hash FROM {entity_id}"
            ).fetchall()
            return {row["_natural_key"]: row["_row_hash"] for row in rows}
        finally:
            conn.close()

    def _prepare_batch(
        self,
        staged_path: str | Path,
        *,
        mapping_doc: dict[str, Any],
        entity_id: str | None = None,
        source_id: str = "file_import",
        mode: str = "upsert",
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
    ) -> dict[str, Any]:
        if mode not in ("upsert", "insert_only"):
            raise ValueError(f"Unsupported import mode: {mode!r}")

        # Enforce staging path confinement before inspecting model or DB state.
        confined_staged = paths.resolve_confined_path(
            staged_path,
            allowed_root=paths.staging_dir(self.home),
            label="staged_path",
        )
        model_doc, entity_spec = self._resolve_active_entity(
            mapping_doc=mapping_doc,
            entity_id=entity_id,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        target_eid = entity_spec["entity_id"]
        headers, raw_rows, file_sha256 = staging.read_staged_rows(
            confined_staged,
            home=self.home,
            source_format=mapping_doc.get("source_format"),
        )
        mapped_sources = {str(c["source"]) for c in (mapping_doc.get("columns") or [])}
        unmapped_cols = [h for h in headers if h not in mapped_sources]

        existing = self._existing_hashes(target_eid)
        seen_in_batch: dict[str, str] = dict(existing)

        valid_entries: list[tuple[int, dict[str, Any], str | None]] = []
        quarantined_entries: list[dict[str, Any]] = []
        would_insert = 0
        would_update = 0
        would_skip = 0

        for idx, raw_row in enumerate(raw_rows, start=1):
            mapped, errs = coercions.apply_mapping_row(
                raw_row,
                mapping_doc=mapping_doc,
                entity_spec=entity_spec,
            )
            if errs or mapped is None:
                quarantined_entries.append(
                    {
                        "row_index": idx,
                        "raw_row": policy_gates.redact_secret_fields(raw_row),
                        "errors": errs,
                    }
                )
                continue

            nk = mapped["_natural_key"]
            prior_hash = seen_in_batch.get(nk)
            if prior_hash is None:
                would_insert += 1
            elif mode == "insert_only" or prior_hash == mapped["_row_hash"]:
                would_skip += 1
            else:
                would_update += 1
            seen_in_batch[nk] = mapped["_row_hash"]
            valid_entries.append((idx, mapped, prior_hash))

        total_rows = len(raw_rows)
        _verify_reconciliation_invariant(
            total_rows,
            would_insert,
            would_update,
            would_skip,
            len(quarantined_entries),
        )

        mapping_sha256 = policy_gates.compute_plan_hash(mapping_doc)
        import_plan_hash = policy_gates.compute_plan_hash(
            {
                "model_id": model_doc["model_id"],
                "model_version": model_doc["version"],
                "entity_id": target_eid,
                "mapping_id": mapping_doc["mapping_id"],
                "mapping_sha256": mapping_sha256,
                "source_id": source_id,
                "source_file_sha256": file_sha256,
                "mode": mode,
                "total_source_rows": total_rows,
            }
        )

        return {
            "model_doc": model_doc,
            "entity_spec": entity_spec,
            "file_sha256": file_sha256,
            "import_plan_hash": import_plan_hash,
            "total_source_rows": total_rows,
            "would_insert": would_insert,
            "would_update": would_update,
            "would_skip_unchanged": would_skip,
            "quarantined_count": len(quarantined_entries),
            "unmapped_source_columns": unmapped_cols,
            "valid_entries": valid_entries,
            "quarantined_entries": quarantined_entries,
        }

    def dry_run(
        self,
        staged_path: str | Path,
        *,
        mapping_doc: dict[str, Any],
        entity_id: str | None = None,
        source_id: str = "file_import",
        mode: str = "upsert",
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
    ) -> dict[str, Any]:
        """Execute a zero-write dry-run validation and produce an ``import_plan_hash``."""
        prep = self._prepare_batch(
            staged_path,
            mapping_doc=mapping_doc,
            entity_id=entity_id,
            source_id=source_id,
            mode=mode,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        return {
            "ok": True,
            "dry_run": True,
            "model_id": prep["model_doc"]["model_id"],
            "model_version": prep["model_doc"]["version"],
            "entity_id": prep["entity_spec"]["entity_id"],
            "mapping_id": mapping_doc["mapping_id"],
            "source_file_sha256": prep["file_sha256"],
            "import_plan_hash": prep["import_plan_hash"],
            "mode": mode,
            "total_source_rows": prep["total_source_rows"],
            "would_insert": prep["would_insert"],
            "would_update": prep["would_update"],
            "would_skip_unchanged": prep["would_skip_unchanged"],
            "quarantined_count": prep["quarantined_count"],
            "unmapped_source_columns": prep["unmapped_source_columns"],
            "sample_quarantine": prep["quarantined_entries"][:10],
        }

    def _snapshot_db(self, tag: str) -> str | None:
        if not self.db_path.is_file():
            return None
        snap_dir = paths.snapshots_dir(self.home)
        snap_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        snap = snap_dir / f"pre_import_{stamp}_{tag[:12]}.db"
        shutil.copyfile(self.db_path, snap)
        return str(snap)

    def _emit_evidence(self, payload: dict[str, Any]) -> None:
        ev_path = paths.capabilities_evidence_path(self.home)
        ev_path.parent.mkdir(parents=True, exist_ok=True)
        with ev_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, sort_keys=True) + "\n")

    def commit(
        self,
        staged_path: str | Path,
        *,
        mapping_doc: dict[str, Any],
        approval_record: dict[str, Any] | None = None,
        entity_id: str | None = None,
        source_id: str = "file_import",
        mode: str = "upsert",
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
        business: str | None = None,
    ) -> dict[str, Any]:
        """Commit staged rows atomically after hash-bound tools/autonomy approval."""
        prep = self._prepare_batch(
            staged_path,
            mapping_doc=mapping_doc,
            entity_id=entity_id,
            source_id=source_id,
            mode=mode,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        plan_hash = prep["import_plan_hash"]
        target_eid = prep["entity_spec"]["entity_id"]
        verdict = policy_gates.enforce_import_commit_gate(
            plan_hash,
            approval_record=approval_record,
            business=business,
            entity_id=target_eid,
            row_count=prep["total_source_rows"],
        )

        snapshot_path = self._snapshot_db(plan_hash)
        run_id = f"imp_{uuid4().hex[:12]}"
        started_at = _utc_now_iso()

        inserted = 0
        updated = 0
        skipped = 0
        quarantined = 0

        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)
            live_hashes = {
                row["_natural_key"]: row["_row_hash"]
                for row in conn.execute(f"SELECT _natural_key, _row_hash FROM {target_eid}").fetchall()
            }
            with conn:
                now = _utc_now_iso()
                for _, mapped_row, _ in prep["valid_entries"]:
                    nk = mapped_row["_natural_key"]
                    outcome = _upsert_mapped_row(
                        conn,
                        entity_id=target_eid,
                        mapped_row=mapped_row,
                        source_id=source_id,
                        run_id=run_id,
                        now=now,
                        existing_hash=live_hashes.get(nk),
                        mode=mode,
                    )
                    if outcome == "inserted":
                        inserted += 1
                        live_hashes[nk] = mapped_row["_row_hash"]
                    elif outcome == "updated":
                        updated += 1
                        live_hashes[nk] = mapped_row["_row_hash"]
                    else:
                        skipped += 1

                for q_entry in prep["quarantined_entries"]:
                    first_err = (q_entry["errors"] or [{}])[0]
                    qid = f"q_{uuid4().hex[:12]}"
                    conn.execute(
                        """
                        INSERT INTO _cd_import_quarantine (
                            quarantine_id, run_id, entity_id, mapping_id, row_index,
                            raw_row_json, error_code, error_field, error_message, status, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)
                        """,
                        (
                            qid,
                            run_id,
                            target_eid,
                            mapping_doc["mapping_id"],
                            int(q_entry["row_index"]),
                            json.dumps(q_entry["raw_row"], sort_keys=True),
                            str(first_err.get("code") or "validation_error"),
                            first_err.get("field"),
                            "; ".join(e.get("message", "") for e in q_entry["errors"]),
                            now,
                        ),
                    )
                    quarantined += 1

                _verify_reconciliation_invariant(
                    prep["total_source_rows"],
                    inserted,
                    updated,
                    skipped,
                    quarantined,
                )

                finished_at = _utc_now_iso()
                conn.execute(
                    """
                    INSERT INTO _cd_import_run (
                        run_id, model_id, model_version, entity_id, mapping_id, source_id,
                        source_file_sha256, import_plan_hash, mode, status, actor, approval_id,
                        snapshot_path, total_source_rows, rows_inserted, rows_updated,
                        rows_skipped, rows_quarantined, started_at, finished_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'committed', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        run_id,
                        prep["model_doc"]["model_id"],
                        int(prep["model_doc"]["version"]),
                        target_eid,
                        mapping_doc["mapping_id"],
                        source_id,
                        prep["file_sha256"],
                        plan_hash,
                        mode,
                        verdict["actor"],
                        verdict["approval_id"],
                        snapshot_path,
                        prep["total_source_rows"],
                        inserted,
                        updated,
                        skipped,
                        quarantined,
                        started_at,
                        finished_at,
                    ),
                )
        finally:
            conn.close()

        self._emit_evidence(
            {
                "event": "customer_data.import.commit",
                "timestamp": finished_at,
                "run_id": run_id,
                "entity_id": target_eid,
                "import_plan_hash": plan_hash,
                "total_source_rows": prep["total_source_rows"],
                "rows_inserted": inserted,
                "rows_updated": updated,
                "rows_skipped": skipped,
                "rows_quarantined": quarantined,
                "actor": verdict["actor"],
                "approval_id": verdict["approval_id"],
            }
        )

        return {
            "ok": True,
            "committed": True,
            "run_id": run_id,
            "entity_id": target_eid,
            "import_plan_hash": plan_hash,
            "snapshot_path": snapshot_path,
            "total_source_rows": prep["total_source_rows"],
            "rows_inserted": inserted,
            "rows_updated": updated,
            "rows_skipped": skipped,
            "rows_quarantined": quarantined,
            "verdict": verdict,
        }

    def list_runs(self, *, entity_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            db_tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "_cd_import_run" not in db_tables:
                return []
            if entity_id:
                rows = conn.execute(
                    "SELECT * FROM _cd_import_run WHERE entity_id = ? ORDER BY id DESC LIMIT ?",
                    (entity_id, int(limit)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM _cd_import_run ORDER BY id DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def list_quarantine(
        self,
        *,
        run_id: str | None = None,
        entity_id: str | None = None,
        status: str = "open",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            db_tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "_cd_import_quarantine" not in db_tables:
                return []
            clauses: list[str] = []
            params: list[Any] = []
            if run_id:
                clauses.append("run_id = ?")
                params.append(run_id)
            if entity_id:
                clauses.append("entity_id = ?")
                params.append(entity_id)
            if status:
                clauses.append("status = ?")
                params.append(status)
            where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
            params.append(int(limit))
            rows = conn.execute(
                f"SELECT * FROM _cd_import_quarantine {where} ORDER BY id ASC LIMIT ?",
                params,
            ).fetchall()
            out: list[dict[str, Any]] = []
            for r in rows:
                item = dict(r)
                item["raw_row"] = json.loads(item["raw_row_json"])
                out.append(item)
            return out
        finally:
            conn.close()

    def replay_quarantine_row(
        self,
        quarantine_id: str,
        *,
        fixed_raw_row: dict[str, Any],
        mapping_doc: dict[str, Any],
        actor: str = "operator",
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
    ) -> dict[str, Any]:
        """Validate a repaired quarantine row and upsert it idempotently into its target entity."""
        if not self.db_path.is_file():
            raise FileNotFoundError("Tenant DB does not exist")
        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)
            q_row = conn.execute(
                "SELECT * FROM _cd_import_quarantine WHERE quarantine_id = ?",
                (quarantine_id,),
            ).fetchone()
            if q_row is None:
                raise ValueError(f"Quarantine record not found: {quarantine_id!r}")
            if q_row["status"] != "open":
                raise ValueError(f"Quarantine record {quarantine_id!r} has status={q_row['status']!r}, expected 'open'")

            _, entity_spec = self._resolve_active_entity(
                mapping_doc=mapping_doc,
                entity_id=q_row["entity_id"],
                isolation_tier=isolation_tier,
                baa_attested=baa_attested,
            )
            mapped, errs = coercions.apply_mapping_row(
                fixed_raw_row,
                mapping_doc=mapping_doc,
                entity_spec=entity_spec,
            )
            if errs or mapped is None:
                return {"ok": False, "replayed": False, "quarantine_id": quarantine_id, "errors": errs}

            now = _utc_now_iso()
            eid = entity_spec["entity_id"]
            with conn:
                existing = conn.execute(
                    f"SELECT _row_hash FROM {eid} WHERE _natural_key = ?",
                    (mapped["_natural_key"],),
                ).fetchone()
                outcome = _upsert_mapped_row(
                    conn,
                    entity_id=eid,
                    mapped_row=mapped,
                    source_id="quarantine_replay",
                    run_id=q_row["run_id"],
                    now=now,
                    existing_hash=existing["_row_hash"] if existing else None,
                    mode="upsert",
                )
                conn.execute(
                    """
                    UPDATE _cd_import_quarantine
                    SET status = 'replayed', fixed_row_json = ?, resolved_at = ?, resolved_by = ?
                    WHERE quarantine_id = ?
                    """,
                    (
                        json.dumps(policy_gates.redact_secret_fields(fixed_raw_row), sort_keys=True),
                        now,
                        actor,
                        quarantine_id,
                    ),
                )
            return {
                "ok": True,
                "replayed": True,
                "quarantine_id": quarantine_id,
                "entity_id": eid,
                "natural_key": mapped["_natural_key"],
                "outcome": outcome,
            }
        finally:
            conn.close()
