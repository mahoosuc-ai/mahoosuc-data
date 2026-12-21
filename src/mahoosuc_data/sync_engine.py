"""Continuous inbound sync engine with drift guard, auth breaker, DLQ, and O2 tombstoning."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

from mahoosuc_data import (
    circuit_breaker,
    coercions,
    db,
    drift,
    importer,
    paths,
    policy_gates,
    schema_registry,
    storage_guard,
)
from mahoosuc_data.circuit_breaker import ConnectorAuthError, ConnectorTransientError
from mahoosuc_data.connectors.base import DataConnector
from mahoosuc_data.migrations import CustomerDataModelRegistry
from mahoosuc_data.secrets import SecretResolutionError


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


class CustomerDataSyncEngine:
    """Profile-isolated continuous sync engine for Wave 1+ DataConnectors."""

    def __init__(self, home: Path | None = None) -> None:
        self.home = paths.resolve_home(home)
        self.root = paths.customer_data_root(self.home)
        self.registry = CustomerDataModelRegistry(home=self.home)
        self.db_path = paths.tenant_db_path(self.home)

    def _emit_evidence(self, payload: dict[str, Any]) -> None:
        ev_path = paths.capabilities_evidence_path(self.home)
        ev_path.parent.mkdir(parents=True, exist_ok=True)
        with ev_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(payload, sort_keys=True) + "\n")

    def _record_failure_state(
        self,
        conn,
        *,
        run_id: str,
        job_doc: dict[str, Any],
        status: str,
        health_state: str,
        error_code: str,
        error_message: str,
        remediation_hint: str | None = None,
        drift_draft: dict[str, Any] | None = None,
        cursor_before: str | None = None,
        dlq_payload: dict[str, Any] | None = None,
        started_at: str,
    ) -> None:
        now = _utc_now_iso()
        job_id = job_doc["job_id"]
        prior_health = conn.execute(
            "SELECT last_good_sync_at, consecutive_failures FROM _cd_connector_health WHERE job_id = ?",
            (job_id,),
        ).fetchone()
        last_good = prior_health["last_good_sync_at"] if prior_health else None
        failures = (int(prior_health["consecutive_failures"]) if prior_health else 0) + 1

        with conn:
            conn.execute(
                """
                INSERT INTO _cd_sync_run (
                    run_id, job_id, connector_type, entity_id, direction, status,
                    rows_seen, rows_inserted, rows_updated, rows_skipped, rows_quarantined, rows_reaped,
                    cursor_before, cursor_after, error_code, error_message, started_at, finished_at
                ) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 0, 0, 0, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run_id,
                    job_id,
                    job_doc["connector_type"],
                    job_doc["entity_id"],
                    job_doc["direction"],
                    status,
                    cursor_before,
                    cursor_before,
                    error_code,
                    error_message,
                    started_at,
                    now,
                ),
            )
            conn.execute(
                """
                INSERT INTO _cd_connector_health (
                    job_id, connector_type, entity_id, state, last_good_sync_at,
                    last_attempt_at, consecutive_failures, blind_spot_reason,
                    remediation_hint, drift_draft_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(job_id) DO UPDATE SET
                    state = excluded.state,
                    last_attempt_at = excluded.last_attempt_at,
                    consecutive_failures = excluded.consecutive_failures,
                    blind_spot_reason = excluded.blind_spot_reason,
                    remediation_hint = excluded.remediation_hint,
                    drift_draft_json = excluded.drift_draft_json,
                    updated_at = excluded.updated_at
                """,
                (
                    job_id,
                    job_doc["connector_type"],
                    job_doc["entity_id"],
                    health_state,
                    last_good,
                    now,
                    failures,
                    error_message,
                    remediation_hint,
                    json.dumps(drift_draft, sort_keys=True) if drift_draft else None,
                    now,
                ),
            )
            if dlq_payload is not None:
                dlq_id = f"dlq_{uuid4().hex[:12]}"
                conn.execute(
                    """
                    INSERT INTO _cd_sync_dead_letter (
                        dlq_id, run_id, job_id, entity_id, payload_json,
                        error_code, error_message, attempts, status, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 1, 'open', ?, ?)
                    """,
                    (
                        dlq_id,
                        run_id,
                        job_id,
                        job_doc["entity_id"],
                        json.dumps(policy_gates.redact_secret_fields(dlq_payload), sort_keys=True),
                        error_code,
                        error_message,
                        now,
                        now,
                    ),
                )

    def run_sync(
        self,
        job_doc: dict[str, Any],
        *,
        mapping_doc: dict[str, Any],
        connector: DataConnector,
        full_sweep: bool = False,
        force_resume: bool = False,
        isolation_tier: str | None = None,
        baa_attested: bool | None = None,
        min_free_gb: float = 0.25,
    ) -> dict[str, Any]:
        """Execute one governed inbound sync cycle for *job_doc*."""
        schema_registry.assert_valid_contract("sync_job", job_doc)
        schema_registry.assert_valid_contract("mapping", mapping_doc)
        if job_doc["entity_id"] != mapping_doc["entity_id"]:
            raise ValueError(
                f"sync_job entity_id {job_doc['entity_id']!r} != mapping entity_id {mapping_doc['entity_id']!r}"
            )

        model_doc = self.registry.current_applied_model()
        if model_doc is None:
            raise ValueError("No customer data model applied yet; run `hermes data model apply` first.")
        policy_gates.enforce_data_classification_gate(
            model_doc,
            isolation_tier=isolation_tier,
            baa_attested=baa_attested,
        )
        entity_spec = next(
            (e for e in (model_doc.get("entities") or []) if e["entity_id"] == job_doc["entity_id"]),
            None,
        )
        if entity_spec is None:
            raise ValueError(f"Entity {job_doc['entity_id']!r} not in active model")

        storage_guard.check_storage_ready(self.root, min_free_gb=min_free_gb)

        job_id = job_doc["job_id"]
        target_eid = entity_spec["entity_id"]
        max_rows = int(job_doc.get("max_rows_per_run") or 1000)
        run_id = f"sync_{uuid4().hex[:12]}"
        started_at = _utc_now_iso()

        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)

            health_row = conn.execute(
                "SELECT * FROM _cd_connector_health WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            if not force_resume:
                halted, halt_reason = circuit_breaker.should_halt_polling(
                    dict(health_row) if health_row else None
                )
                if halted:
                    return {
                        "ok": False,
                        "halted": True,
                        "job_id": job_id,
                        "state": health_row["state"],
                        "reason": halt_reason,
                    }

            cursor_row = conn.execute(
                "SELECT cursor_value, last_schema_json FROM _cd_sync_cursor WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            cursor_before = cursor_row["cursor_value"] if cursor_row else None
            prior_schema = (
                json.loads(cursor_row["last_schema_json"])
                if cursor_row and cursor_row["last_schema_json"]
                else None
            )

            # 1. Auth + schema discovery
            try:
                auth_info = connector.auth_status()
                if auth_info.get("ok") is False:
                    raise ConnectorAuthError(
                        str(auth_info.get("reason") or "Connector auth_status failed"),
                        status_code=401,
                    )
                discovered_schema = connector.discover_schema()
            except (ConnectorAuthError, SecretResolutionError) as exc:
                hint = getattr(exc, "remediation", "Verify connector credentials and resume.")
                self._record_failure_state(
                    conn,
                    run_id=run_id,
                    job_doc=job_doc,
                    status="auth_failed",
                    health_state="auth_failed",
                    error_code="auth_failed",
                    error_message=str(exc),
                    remediation_hint=hint,
                    cursor_before=cursor_before,
                    started_at=started_at,
                )
                return {
                    "ok": False,
                    "run_id": run_id,
                    "job_id": job_id,
                    "state": "auth_failed",
                    "error": str(exc),
                    "remediation_hint": hint,
                }
            except (ConnectorTransientError, Exception) as exc:
                self._record_failure_state(
                    conn,
                    run_id=run_id,
                    job_doc=job_doc,
                    status="error",
                    health_state="degraded",
                    error_code="transient_error",
                    error_message=str(exc),
                    cursor_before=cursor_before,
                    dlq_payload={"stage": "discover_schema", "cursor": cursor_before},
                    started_at=started_at,
                )
                return {
                    "ok": False,
                    "run_id": run_id,
                    "job_id": job_id,
                    "state": "degraded",
                    "error": str(exc),
                }

            # 2. Pre-pull drift gate
            if discovered_schema:
                drift_res = drift.detect_schema_drift(
                    discovered_schema,
                    mapping_doc=mapping_doc,
                    prior_schema=prior_schema,
                    entity_spec=entity_spec,
                )
                if drift_res["drifted"]:
                    msg = (
                        f"Upstream schema drift detected on {job_id}: "
                        f"missing={drift_res['missing_columns']}, type_changes={drift_res['type_changes']}"
                    )
                    self._record_failure_state(
                        conn,
                        run_id=run_id,
                        job_doc=job_doc,
                        status="schema_drift_paused",
                        health_state="schema_drift_paused",
                        error_code="schema_drift",
                        error_message=msg,
                        remediation_hint="Review drift_draft_json mapping update and call resume_job().",
                        drift_draft=drift_res.get("proposed_mapping_draft"),
                        cursor_before=cursor_before,
                        started_at=started_at,
                    )
                    return {
                        "ok": False,
                        "run_id": run_id,
                        "job_id": job_id,
                        "state": "schema_drift_paused",
                        "drift": drift_res,
                    }

            # 3. Incremental pull
            try:
                batch = connector.pull_incremental(cursor_before, limit=max_rows)
            except (ConnectorAuthError, SecretResolutionError) as exc:
                hint = getattr(exc, "remediation", "Verify connector credentials and resume.")
                self._record_failure_state(
                    conn,
                    run_id=run_id,
                    job_doc=job_doc,
                    status="auth_failed",
                    health_state="auth_failed",
                    error_code="auth_failed",
                    error_message=str(exc),
                    remediation_hint=hint,
                    cursor_before=cursor_before,
                    started_at=started_at,
                )
                return {
                    "ok": False,
                    "run_id": run_id,
                    "job_id": job_id,
                    "state": "auth_failed",
                    "error": str(exc),
                    "remediation_hint": hint,
                }
            except (ConnectorTransientError, Exception) as exc:
                self._record_failure_state(
                    conn,
                    run_id=run_id,
                    job_doc=job_doc,
                    status="error",
                    health_state="degraded",
                    error_code="transient_error",
                    error_message=str(exc),
                    cursor_before=cursor_before,
                    dlq_payload={"stage": "pull_incremental", "cursor": cursor_before},
                    started_at=started_at,
                )
                return {
                    "ok": False,
                    "run_id": run_id,
                    "job_id": job_id,
                    "state": "degraded",
                    "error": str(exc),
                }

            effective_schema = batch.discovered_schema or discovered_schema
            if effective_schema:
                drift_res = drift.detect_schema_drift(
                    effective_schema,
                    mapping_doc=mapping_doc,
                    prior_schema=prior_schema,
                    entity_spec=entity_spec,
                )
                if drift_res["drifted"]:
                    msg = (
                        f"Upstream schema drift detected during pull on {job_id}: "
                        f"missing={drift_res['missing_columns']}, type_changes={drift_res['type_changes']}"
                    )
                    self._record_failure_state(
                        conn,
                        run_id=run_id,
                        job_doc=job_doc,
                        status="schema_drift_paused",
                        health_state="schema_drift_paused",
                        error_code="schema_drift",
                        error_message=msg,
                        remediation_hint="Review drift_draft_json mapping update and call resume_job().",
                        drift_draft=drift_res.get("proposed_mapping_draft"),
                        cursor_before=cursor_before,
                        started_at=started_at,
                    )
                    return {
                        "ok": False,
                        "run_id": run_id,
                        "job_id": job_id,
                        "state": "schema_drift_paused",
                        "drift": drift_res,
                    }

            # 4. Atomic upsert + quarantine + honest full-sweep tombstoning
            live_hashes = {
                r["_natural_key"]: r["_row_hash"]
                for r in conn.execute(f"SELECT _natural_key, _row_hash FROM {target_eid}").fetchall()
            }
            seen_nks: set[str] = set()
            inserted = 0
            updated = 0
            skipped = 0
            quarantined = 0
            reaped = 0
            now = _utc_now_iso()

            with conn:
                for idx, raw_row in enumerate(batch.rows, start=1):
                    mapped, errs = coercions.apply_mapping_row(
                        raw_row,
                        mapping_doc=mapping_doc,
                        entity_spec=entity_spec,
                    )
                    if errs or mapped is None:
                        first_err = (errs or [{}])[0]
                        conn.execute(
                            """
                            INSERT INTO _cd_import_quarantine (
                                quarantine_id, run_id, entity_id, mapping_id, row_index,
                                raw_row_json, error_code, error_field, error_message, status, created_at
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?)
                            """,
                            (
                                f"q_{uuid4().hex[:12]}",
                                run_id,
                                target_eid,
                                mapping_doc["mapping_id"],
                                idx,
                                json.dumps(policy_gates.redact_secret_fields(raw_row), sort_keys=True),
                                str(first_err.get("code") or "validation_error"),
                                first_err.get("field"),
                                "; ".join(e.get("message", "") for e in errs),
                                now,
                            ),
                        )
                        quarantined += 1
                        continue

                    nk = mapped["_natural_key"]
                    seen_nks.add(nk)
                    outcome = importer._upsert_mapped_row(
                        conn,
                        entity_id=target_eid,
                        mapped_row=mapped,
                        source_id=job_id,
                        run_id=run_id,
                        now=now,
                        existing_hash=live_hashes.get(nk),
                        mode="upsert",
                    )
                    if outcome == "inserted":
                        inserted += 1
                        live_hashes[nk] = mapped["_row_hash"]
                    elif outcome == "updated":
                        updated += 1
                        live_hashes[nk] = mapped["_row_hash"]
                    else:
                        skipped += 1

                if batch.is_full_sweep or full_sweep:
                    existing_active = conn.execute(
                        f"SELECT _natural_key FROM {target_eid} WHERE _source_id = ? AND _tombstoned_at IS NULL",
                        (job_id,),
                    ).fetchall()
                    for row in existing_active:
                        if row["_natural_key"] not in seen_nks:
                            reaped += conn.execute(
                                f"UPDATE {target_eid} SET _tombstoned_at = ?, _updated_at = ? "
                                f"WHERE _natural_key = ? AND _source_id = ?",
                                (now, now, row["_natural_key"], job_id),
                            ).rowcount

                schema_json = json.dumps(effective_schema or prior_schema or {}, sort_keys=True)
                conn.execute(
                    """
                    INSERT INTO _cd_sync_cursor (
                        job_id, connector_type, cursor_value, last_schema_json, last_good_sync_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        cursor_value = excluded.cursor_value,
                        last_schema_json = excluded.last_schema_json,
                        last_good_sync_at = excluded.last_good_sync_at,
                        updated_at = excluded.updated_at
                    """,
                    (job_id, job_doc["connector_type"], batch.next_cursor, schema_json, now, now),
                )
                conn.execute(
                    """
                    INSERT INTO _cd_connector_health (
                        job_id, connector_type, entity_id, state, last_good_sync_at,
                        last_attempt_at, consecutive_failures, blind_spot_reason,
                        remediation_hint, drift_draft_json, updated_at
                    ) VALUES (?, ?, ?, 'healthy', ?, ?, 0, NULL, NULL, NULL, ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        state = 'healthy',
                        last_good_sync_at = excluded.last_good_sync_at,
                        last_attempt_at = excluded.last_attempt_at,
                        consecutive_failures = 0,
                        blind_spot_reason = NULL,
                        remediation_hint = NULL,
                        drift_draft_json = NULL,
                        updated_at = excluded.updated_at
                    """,
                    (job_id, job_doc["connector_type"], target_eid, now, now, now),
                )
                conn.execute(
                    """
                    INSERT INTO _cd_sync_run (
                        run_id, job_id, connector_type, entity_id, direction, status,
                        rows_seen, rows_inserted, rows_updated, rows_skipped, rows_quarantined, rows_reaped,
                        cursor_before, cursor_after, error_code, error_message, started_at, finished_at
                    ) VALUES (?, ?, ?, ?, ?, 'ok', ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)
                    """,
                    (
                        run_id,
                        job_id,
                        job_doc["connector_type"],
                        target_eid,
                        job_doc["direction"],
                        len(batch.rows),
                        inserted,
                        updated,
                        skipped,
                        quarantined,
                        reaped,
                        cursor_before,
                        batch.next_cursor,
                        started_at,
                        now,
                    ),
                )
        finally:
            conn.close()

        self._emit_evidence(
            {
                "event": "customer_data.sync.run",
                "timestamp": now,
                "run_id": run_id,
                "job_id": job_id,
                "entity_id": target_eid,
                "rows_seen": len(batch.rows),
                "rows_inserted": inserted,
                "rows_updated": updated,
                "rows_skipped": skipped,
                "rows_quarantined": quarantined,
                "rows_reaped": reaped,
            }
        )
        return {
            "ok": True,
            "run_id": run_id,
            "job_id": job_id,
            "entity_id": target_eid,
            "state": "healthy",
            "rows_seen": len(batch.rows),
            "rows_inserted": inserted,
            "rows_updated": updated,
            "rows_skipped": skipped,
            "rows_quarantined": quarantined,
            "rows_reaped": reaped,
            "cursor_before": cursor_before,
            "cursor_after": batch.next_cursor,
        }

    def pause_job(self, job_id: str, *, reason: str = "operator_paused") -> dict[str, Any]:
        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)
            now = _utc_now_iso()
            existing = conn.execute(
                "SELECT connector_type, entity_id, last_good_sync_at, consecutive_failures FROM _cd_connector_health WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            ctype = existing["connector_type"] if existing else "unknown"
            eid = existing["entity_id"] if existing else "unknown"
            last_good = existing["last_good_sync_at"] if existing else None
            failures = existing["consecutive_failures"] if existing else 0
            with conn:
                conn.execute(
                    """
                    INSERT INTO _cd_connector_health (
                        job_id, connector_type, entity_id, state, last_good_sync_at,
                        last_attempt_at, consecutive_failures, blind_spot_reason,
                        remediation_hint, updated_at
                    ) VALUES (?, ?, ?, 'paused', ?, ?, ?, ?, 'Call resume_job() to re-enable.', ?)
                    ON CONFLICT(job_id) DO UPDATE SET
                        state = 'paused',
                        blind_spot_reason = excluded.blind_spot_reason,
                        remediation_hint = excluded.remediation_hint,
                        updated_at = excluded.updated_at
                    """,
                    (job_id, ctype, eid, last_good, now, failures, reason, now),
                )
            return {"ok": True, "job_id": job_id, "state": "paused", "reason": reason}
        finally:
            conn.close()

    def resume_job(self, job_id: str) -> dict[str, Any]:
        conn = db.connect_tenant_db(self.db_path)
        try:
            db.ensure_metadata_tables(conn)
            now = _utc_now_iso()
            row = conn.execute(
                "SELECT job_id FROM _cd_connector_health WHERE job_id = ?",
                (job_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Sync job health record not found: {job_id!r}")
            with conn:
                conn.execute(
                    """
                    UPDATE _cd_connector_health
                    SET state = 'ready', consecutive_failures = 0, blind_spot_reason = NULL,
                        remediation_hint = NULL, updated_at = ?
                    WHERE job_id = ?
                    """,
                    (now, job_id),
                )
            return {"ok": True, "job_id": job_id, "state": "ready"}
        finally:
            conn.close()

    def health_report(
        self,
        *,
        stale_after_hours: float = 26.0,
        now_iso: str | None = None,
    ) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "_cd_connector_health" not in tables:
                return []
            rows = conn.execute("SELECT * FROM _cd_connector_health ORDER BY job_id ASC").fetchall()
            ref_now = _parse_iso(now_iso) or datetime.now(timezone.utc)
            out: list[dict[str, Any]] = []
            for r in rows:
                item = dict(r)
                last_good = _parse_iso(item.get("last_good_sync_at"))
                lag_hours = (
                    round((ref_now - last_good).total_seconds() / 3600.0, 2)
                    if last_good is not None
                    else None
                )
                item["lag_hours"] = lag_hours
                if (
                    item["state"] == "healthy"
                    and lag_hours is not None
                    and lag_hours > float(stale_after_hours)
                ):
                    item["state"] = "stale"
                    item["blind_spot_reason"] = (
                        f"Last good sync was {lag_hours}h ago (> {stale_after_hours}h threshold)"
                    )
                out.append(item)
            return out
        finally:
            conn.close()

    def list_sync_runs(self, *, job_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "_cd_sync_run" not in tables:
                return []
            if job_id:
                rows = conn.execute(
                    "SELECT * FROM _cd_sync_run WHERE job_id = ? ORDER BY id DESC LIMIT ?",
                    (job_id, int(limit)),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM _cd_sync_run ORDER BY id DESC LIMIT ?",
                    (int(limit),),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def list_dead_letters(
        self,
        *,
        job_id: str | None = None,
        status: str = "open",
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        if not self.db_path.is_file():
            return []
        conn = db.connect_tenant_db(self.db_path, readonly=True)
        try:
            tables = {
                r["name"]
                for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
            }
            if "_cd_sync_dead_letter" not in tables:
                return []
            clauses: list[str] = []
            params: list[Any] = []
            if job_id:
                clauses.append("job_id = ?")
                params.append(job_id)
            if status:
                clauses.append("status = ?")
                params.append(status)
            where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
            params.append(int(limit))
            rows = conn.execute(
                f"SELECT * FROM _cd_sync_dead_letter {where} ORDER BY id DESC LIMIT ?",
                params,
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()
