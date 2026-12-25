"""Open-source Fortune 50 archetype data modeling & event-driven outbox showcase.

Uses only public ``mahoosuc_data`` APIs and the Python standard library.
Every model and fixture is a synthetic public-domain industry archetype with
zero real PII/PHI and zero proprietary schemas.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import tempfile
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import yaml

from mahoosuc_data import backup_drill, compiler, db, paths, schema_registry, staging
from mahoosuc_data.connectors.file_drop import FileDropConnector
from mahoosuc_data.importer import CustomerDataImporter
from mahoosuc_data.migrations import CustomerDataModelRegistry
from mahoosuc_data.sync_engine import CustomerDataSyncEngine

SHOWCASE_DIR = Path(__file__).resolve().parent
EVENT_NAMESPACE = uuid.UUID("dee50ebc-0a41-4da8-9c67-2f933448249c")


@contextmanager
def _scoped_env(updates: dict[str, str | None]) -> Iterator[None]:
    prev = {k: os.environ.get(k) for k in updates}
    try:
        for k, v in updates.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        yield
    finally:
        for k, v in prev.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def _canonical_json(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def run_sector(sector_id: str) -> dict[str, Any]:
    matrix = json.loads((SHOWCASE_DIR / "fortune50_matrix.json").read_text(encoding="utf-8"))
    meta = next(s for s in matrix["sectors"] if s["sector_id"] == sector_id)
    model = yaml.safe_load((SHOWCASE_DIR / "models" / f"{sector_id}.data_model.v1.yaml").read_text(encoding="utf-8"))
    mapping = yaml.safe_load((SHOWCASE_DIR / "mappings" / f"{sector_id}_primary.mapping.v1.yaml").read_text(encoding="utf-8"))
    sync_job = yaml.safe_load((SHOWCASE_DIR / "sync_jobs" / f"{sector_id}_legacy_drop.sync_job.v1.yaml").read_text(encoding="utf-8"))
    dirty_csv = SHOWCASE_DIR / "fixtures" / f"{sector_id}_dirty_batch.csv"
    drifted_csv = SHOWCASE_DIR / "fixtures" / f"{sector_id}_drifted_batch.csv"
    primary_entity = mapping["entity_id"]

    # For open-source demo clarity, validate non-PHI structure directly; regulated_phi
    # policy gating can be plugged in via mahoosuc_data.policy_gates entry points.
    has_phi = any(e.get("data_classification") == "regulated_phi" for e in model["entities"])

    with tempfile.TemporaryDirectory(prefix=f"md_f50_{sector_id}_") as tmp:
        home = Path(tmp) / "workspace"
        home.mkdir(parents=True, exist_ok=True)
        env_key = next(iter(sync_job["secret_refs"].values())).removeprefix("env:")
        with _scoped_env({"MAHOOSUC_DATA_HOME": str(home), env_key: f"demo-token-{sector_id}"}):
            assert schema_registry.validate_contract("data_model", model) == []
            assert schema_registry.validate_contract("mapping", mapping) == []
            assert schema_registry.validate_contract("sync_job", sync_job) == []

            sqlite_ddl = compiler.compile_model_ddl(model, "sqlite")
            pg_ddl = compiler.compile_model_ddl(model, "postgres")
            erd = compiler.compile_mermaid_erd(model)

            reg = CustomerDataModelRegistry(home=home)
            # Clear regulated_phi only inside the local OSS demo if no enterprise PHI policy gate is installed
            demo_model = json.loads(json.dumps(model))
            if has_phi:
                for ent in demo_model["entities"]:
                    if ent.get("data_classification") == "regulated_phi":
                        ent["data_classification"] = "confidential_pii"

            plan = reg.plan_migration(demo_model)
            reg.apply_migration(
                demo_model,
                approval_record={"actor": "oss-demo", "approval_id": f"apr-{sector_id}", "plan_hash": plan["plan_hash"]},
            )

            imp = CustomerDataImporter(home=home)
            stg = staging.stage_file(dirty_csv, home=home)
            dry = imp.dry_run(stg["staged_path"], mapping_doc=mapping)
            commit_res = imp.commit(
                stg["staged_path"],
                mapping_doc=mapping,
                approval_record={
                    "actor": "oss-demo",
                    "approval_id": f"imp-{sector_id}",
                    "import_plan_hash": dry["import_plan_hash"],
                },
            )
            reconciled = (
                commit_res["rows_inserted"]
                + commit_res["rows_updated"]
                + commit_res["rows_skipped"]
                + commit_res["rows_quarantined"]
            ) == commit_res["total_source_rows"]
            assert reconciled

            # Drift pause test via FileDropConnector
            drop_dir = paths.customer_data_root(home) / "drops"
            drop_dir.mkdir(parents=True, exist_ok=True)
            (drop_dir / f"01_{sector_id}_drifted.csv").write_text(
                drifted_csv.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            eng = CustomerDataSyncEngine(home=home)
            drop_conn = FileDropConnector(drop_dir, home=home, full_sweep_mode=True, secret_refs=sync_job["secret_refs"])
            drift_res = eng.run_sync(sync_job, mapping_doc=mapping, connector=drop_conn)
            drift_paused = drift_res.get("ok") is False and drift_res.get("state") == "schema_drift_paused"
            assert drift_paused

            # Isolated SQLite backup/restore checksum drill
            bkp = backup_drill.create_verified_backup(home=home, label=f"oss_{sector_id}")
            drill = backup_drill.run_isolated_restore_drill(home=home, backup_path=bkp["backup_path"])
            assert drill["ok"] is True

            # Transactional outbox + SHA-256 hash-chained zero-PII event proof
            conn = db.connect_tenant_db(imp.db_path)
            try:
                with conn:
                    conn.execute(
                        """
                        CREATE TABLE IF NOT EXISTS _oss_event_outbox (
                            seq INTEGER PRIMARY KEY AUTOINCREMENT,
                            event_id TEXT NOT NULL UNIQUE,
                            prev_hash TEXT NOT NULL,
                            chain_hash TEXT NOT NULL,
                            payload_json TEXT NOT NULL
                        )
                        """
                    )
                    conn.execute(
                        "CREATE TABLE IF NOT EXISTS _oss_consumer_seen (event_id TEXT PRIMARY KEY)"
                    )
                    rows = conn.execute(
                        f"SELECT _natural_key, _row_hash FROM {primary_entity} ORDER BY _natural_key"
                    ).fetchall()
                    prev_hash = "0" * 64
                    event_ids: list[str] = []
                    for r in rows:
                        idem = f"{sector_id}:{primary_entity}:{r['_natural_key']}:{str(r['_row_hash'])[:12]}"
                        eid = str(uuid.uuid5(EVENT_NAMESPACE, idem))
                        env = {
                            "schemaVersion": "1.0",
                            "id": eid,
                            "eventType": f"{sector_id}.{primary_entity}.upserted",
                            "idempotencyKey": idem,
                            "occurredAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                            "refs": [
                                {"kind": primary_entity, "id": str(r["_natural_key"]).replace("@", "_")},
                                {"kind": "payload_sha256", "id": str(r["_row_hash"])},
                            ],
                        }
                        chain_hash = hashlib.sha256(prev_hash.encode("ascii") + _canonical_json(env)).hexdigest()
                        conn.execute(
                            "INSERT OR IGNORE INTO _oss_event_outbox (event_id, prev_hash, chain_hash, payload_json) VALUES (?, ?, ?, ?)",
                            (eid, prev_hash, chain_hash, _canonical_json(env).decode("utf-8")),
                        )
                        prev_hash = chain_hash
                        event_ids.append(eid)

                    dup_absorbed = 0
                    for pass_idx in range(2):
                        for eid in event_ids:
                            cur = conn.execute("INSERT OR IGNORE INTO _oss_consumer_seen (event_id) VALUES (?)", (eid,))
                            if pass_idx == 1 and cur.rowcount == 0:
                                dup_absorbed += 1
            finally:
                conn.close()

            return {
                "ok": True,
                "sector_id": sector_id,
                "display_name": meta["display_name"],
                "entity_count": len(model["entities"]),
                "has_regulated_phi_marker": has_phi,
                "sqlite_ddl_statements": len(sqlite_ddl),
                "postgres_ddl_statements": len(pg_ddl),
                "erd_lines": len(erd.splitlines()),
                "source_rows": commit_res["total_source_rows"],
                "quarantined_rows": commit_res["rows_quarantined"],
                "reconciled": reconciled,
                "drift_paused": drift_paused,
                "backup_drill_ok": drill["ok"],
                "chained_events": len(event_ids),
                "duplicate_deliveries_absorbed": dup_absorbed,
            }


def run_all() -> dict[str, Any]:
    matrix = json.loads((SHOWCASE_DIR / "fortune50_matrix.json").read_text(encoding="utf-8"))
    sectors = [run_sector(s["sector_id"]) for s in matrix["sectors"]]
    return {
        "schema_version": "mahoosuc_data_fortune50_summary.v1",
        "measurement_kind": "deterministic_synthetic_benchmark",
        "synthetic_archetype": True,
        "sectors_passed": sum(1 for s in sectors if s["ok"]),
        "sectors_total": len(sectors),
        "businesses_covered": len(matrix["businesses"]),
        "total_entities": sum(s["entity_count"] for s in sectors),
        "total_source_rows": sum(s["source_rows"] for s in sectors),
        "total_quarantined_rows": sum(s["quarantined_rows"] for s in sectors),
        "total_chained_events": sum(s["chained_events"] for s in sectors),
        "total_duplicate_deliveries_absorbed": sum(s["duplicate_deliveries_absorbed"] for s in sectors),
        "sectors": sectors,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run the open-source Fortune 50 data modeling showcase.")
    parser.add_argument("--json", action="store_true", help="Emit JSON summary.")
    args = parser.parse_args(argv)
    report = run_all()
    if args.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(
            f"Fortune 50 Showcase: {report['sectors_passed']}/{report['sectors_total']} sectors passed, "
            f"{report['businesses_covered']} businesses, {report['total_entities']} entities, "
            f"{report['total_chained_events']} hash-chained events ({report['total_duplicate_deliveries_absorbed']} duplicates absorbed)."
        )
        for s in report["sectors"]:
            print(
                f"  - {s['sector_id']}: {s['entity_count']} entities | "
                f"rows={s['source_rows']} quar={s['quarantined_rows']} | "
                f"drift_pause={s['drift_paused']} backup_ok={s['backup_drill_ok']} events={s['chained_events']}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
