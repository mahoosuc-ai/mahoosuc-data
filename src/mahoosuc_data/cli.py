"""Standalone CLI entrypoint: ``mahoosuc-data {model,import,sync,backup}``."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from mahoosuc_data import (
    backup_drill,
    compiler,
    paths,
    profiler,
    schema_registry,
    staging,
)
from mahoosuc_data.connectors import FileDropConnector, ReadOnlySQLConnector
from mahoosuc_data.importer import CustomerDataImporter, ReconciliationError
from mahoosuc_data.migrations import CustomerDataModelRegistry
from mahoosuc_data.policy_gates import AutonomyBlockedError, PHIBlockedError
from mahoosuc_data.storage_guard import StorageGuardError
from mahoosuc_data.sync_engine import CustomerDataSyncEngine


def _print_json(payload: Any) -> None:
    print(json.dumps(payload, indent=2, sort_keys=True, default=str))


def _resolve_mapping(mapping_arg: str) -> dict[str, Any]:
    if mapping_arg == "smb_leads":
        return schema_registry.load_default_smb_leads_mapping()
    return schema_registry.load_mapping_file(Path(mapping_arg))


def _resolve_sync_job(job_arg: str) -> dict[str, Any]:
    if job_arg == "smb_file_drop":
        return schema_registry.load_default_smb_file_drop_job()
    return schema_registry.load_sync_job_file(Path(job_arg))


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="mahoosuc-data",
        description="Governed data modeling, deterministic import, and connector sync engine.",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=None,
        help="Workspace data directory (overrides MAHOOSUC_DATA_HOME).",
    )
    sub = parser.add_subparsers(dest="group", required=True)

    # model
    p_model = sub.add_parser("model", help="Declarative data model & migration commands")
    ms = p_model.add_subparsers(dest="action", required=True)
    p_init = ms.add_parser("init", help="Initialize default starter data model")
    p_init.add_argument("--overwrite", action="store_true")
    ms.add_parser("validate", help="Validate active data model YAML")
    ms.add_parser("diff", help="Compute deterministic SQLite/Postgres migration plan")
    p_apply = ms.add_parser("apply", help="Apply schema migration with hash-bound approval")
    p_apply.add_argument("--plan-hash", default=None)
    p_apply.add_argument("--actor", default=None)
    p_apply.add_argument("--approval-id", default=None)
    p_apply.add_argument("--confirm-destructive", action="store_true")
    p_erd = ms.add_parser("erd", help="Render Mermaid ERD from active model")
    p_erd.add_argument("--export", action="store_true")
    ms.add_parser("status", help="Show model & migration status")

    # import
    p_imp = sub.add_parser("import", help="6-stage deterministic batch import commands")
    imps = p_imp.add_subparsers(dest="action", required=True)
    p_stg = imps.add_parser("stage", help="Stage a CSV/TSV/JSON/NDJSON/XLSX file")
    p_stg.add_argument("source_path")
    p_prof = imps.add_parser("profile", help="Profile a staged source file (zero-token)")
    p_prof.add_argument("staged_path")
    p_dry = imps.add_parser("dry-run", help="Zero-write import preview with import_plan_hash")
    p_dry.add_argument("--staged", required=True)
    p_dry.add_argument("--mapping", default="smb_leads")
    p_com = imps.add_parser("commit", help="Commit staged import with hash-bound approval")
    p_com.add_argument("--staged", required=True)
    p_com.add_argument("--mapping", default="smb_leads")
    p_com.add_argument("--plan-hash", default=None)
    p_com.add_argument("--actor", default=None)
    p_com.add_argument("--approval-id", default=None)
    p_q = imps.add_parser("quarantine", help="List quarantined import rows")
    p_q.add_argument("--status", default="open")
    p_rep = imps.add_parser("replay", help="Repair and replay a quarantined row")
    p_rep.add_argument("quarantine_id")
    p_rep.add_argument("--mapping", default="smb_leads")
    p_rep.add_argument("--fixed-json", required=True)
    p_rep.add_argument("--actor", default="cli")
    imps.add_parser("runs", help="List recent import runs")

    # sync
    p_sync = sub.add_parser("sync", help="Connector sync & health commands")
    ss = p_sync.add_subparsers(dest="action", required=True)
    p_srun = ss.add_parser("run", help="Run a connector sync job")
    p_srun.add_argument("--job", default="smb_file_drop")
    p_srun.add_argument("--mapping", default="smb_leads")
    p_srun.add_argument("--drop-dir", default=None)
    p_srun.add_argument("--sql-db", default=None)
    p_srun.add_argument("--sql-query", default=None)
    ss.add_parser("health", help="Show connector health & blind spots")
    ss.add_parser("runs", help="List recent sync runs")
    ss.add_parser("dlq", help="List sync dead-letter queue rows")
    p_pause = ss.add_parser("pause", help="Pause a sync job")
    p_pause.add_argument("job_id")
    p_res = ss.add_parser("resume", help="Resume a paused sync job")
    p_res.add_argument("job_id")

    # backup
    p_bk = sub.add_parser("backup", help="Online SQLite backup & isolated restore drill")
    bks = p_bk.add_subparsers(dest="action", required=True)
    p_bkc = bks.add_parser("create", help="Create online SQLite backup with SHA-256 checksums")
    p_bkc.add_argument("--label", default="manual")
    bks.add_parser("drill", help="Run isolated temp-dir restore checksum verification drill")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    home: Path | None = args.data_dir

    try:
        reg = CustomerDataModelRegistry(home=home)
        if args.group == "model":
            if args.action == "init":
                path = reg.init_default_model(overwrite=args.overwrite)
                doc = schema_registry.load_model_file(path)
                _print_json({"ok": True, "model_path": str(path), "model_id": doc["model_id"]})
            elif args.action == "validate":
                doc = schema_registry.load_model_file(paths.default_model_path(home))
                _print_json({"ok": True, "model_id": doc["model_id"], "entities": len(doc["entities"])})
            elif args.action == "diff":
                doc = schema_registry.load_model_file(paths.default_model_path(home))
                _print_json({"ok": True, "plan": reg.plan_migration(doc)})
            elif args.action == "apply":
                doc = schema_registry.load_model_file(paths.default_model_path(home))
                approval = (
                    {
                        "plan_hash": args.plan_hash,
                        "actor": args.actor,
                        "approval_id": args.approval_id,
                        "destructive_confirmed": args.confirm_destructive,
                    }
                    if args.plan_hash
                    else None
                )
                res = reg.apply_migration(doc, approval_record=approval)
                _print_json({"ok": True, **res})
            elif args.action == "erd":
                doc = reg.current_applied_model() or schema_registry.load_model_file(
                    paths.default_model_path(home)
                )
                erd = compiler.compile_mermaid_erd(doc)
                if args.export:
                    out = paths.compiled_dir(home) / f"{doc['model_id']}.erd.mmd"
                    out.parent.mkdir(parents=True, exist_ok=True)
                    out.write_text(erd, encoding="utf-8")
                    _print_json({"ok": True, "erd_path": str(out), "mermaid_erd": erd})
                else:
                    print(erd)
            elif args.action == "status":
                migs = reg.list_migrations()
                _print_json(
                    {
                        "ok": True,
                        "db_path": str(paths.tenant_db_path(home)),
                        "db_exists": paths.tenant_db_path(home).is_file(),
                        "current_model": reg.current_applied_model(),
                        "migrations_applied": len(migs),
                        "migrations": migs,
                    }
                )
            return 0

        if args.group == "import":
            imp = CustomerDataImporter(home=home)
            if args.action == "stage":
                _print_json({"ok": True, **staging.stage_file(args.source_path, home=home)})
            elif args.action == "profile":
                _print_json({"ok": True, "profile": profiler.profile_staged_source(args.staged_path, home=home)})
            elif args.action == "dry-run":
                mapping_doc = _resolve_mapping(args.mapping)
                _print_json({"ok": True, **imp.dry_run(args.staged, mapping_doc=mapping_doc)})
            elif args.action == "commit":
                mapping_doc = _resolve_mapping(args.mapping)
                approval = (
                    {
                        "import_plan_hash": args.plan_hash,
                        "actor": args.actor,
                        "approval_id": args.approval_id,
                    }
                    if args.plan_hash
                    else None
                )
                res = imp.commit(args.staged, mapping_doc=mapping_doc, approval_record=approval)
                _print_json({"ok": True, **res})
            elif args.action == "quarantine":
                rows = imp.list_quarantine(status=args.status)
                _print_json({"ok": True, "count": len(rows), "rows": rows})
            elif args.action == "replay":
                mapping_doc = _resolve_mapping(args.mapping)
                fixed = json.loads(args.fixed_json)
                res = imp.replay_quarantine_row(
                    args.quarantine_id,
                    fixed_raw_row=fixed,
                    mapping_doc=mapping_doc,
                    actor=args.actor,
                )
                _print_json({"ok": True, **res})
            elif args.action == "runs":
                runs = imp.list_import_runs()
                _print_json({"ok": True, "count": len(runs), "runs": runs})
            return 0

        if args.group == "sync":
            eng = CustomerDataSyncEngine(home=home)
            if args.action == "run":
                job_doc = _resolve_sync_job(args.job)
                mapping_doc = _resolve_mapping(args.mapping)
                connector = None
                if job_doc["connector_type"] == "file_drop":
                    drop_dir = Path(args.drop_dir) if args.drop_dir else (paths.customer_data_root(home) / "drops")
                    connector = FileDropConnector(drop_dir)
                elif job_doc["connector_type"] == "readonly_sql":
                    if not args.sql_db or not args.sql_query:
                        raise ValueError("--sql-db and --sql-query are required for readonly_sql")
                    connector = ReadOnlySQLConnector(Path(args.sql_db), args.sql_query)
                res = eng.run_sync(job_doc, mapping_doc=mapping_doc, connector=connector)
                _print_json({"ok": True, **res})
            elif args.action == "health":
                jobs = eng.health_report()
                _print_json({"ok": True, "count": len(jobs), "jobs": jobs})
            elif args.action == "runs":
                runs = eng.list_sync_runs()
                _print_json({"ok": True, "count": len(runs), "runs": runs})
            elif args.action == "dlq":
                rows = eng.list_dead_letters()
                _print_json({"ok": True, "count": len(rows), "rows": rows})
            elif args.action == "pause":
                _print_json({"ok": True, **eng.pause_job(args.job_id, reason="cli_paused")})
            elif args.action == "resume":
                _print_json({"ok": True, **eng.resume_job(args.job_id)})
            return 0

        if args.group == "backup":
            if args.action == "create":
                _print_json({"ok": True, **backup_drill.create_verified_backup(home=home, label=args.label)})
            elif args.action == "drill":
                _print_json({"ok": True, **backup_drill.run_isolated_restore_drill(home=home)})
            return 0

    except (AutonomyBlockedError, PHIBlockedError, ReconciliationError, StorageGuardError, PermissionError, ValueError, FileNotFoundError) as exc:
        print(json.dumps({"ok": False, "error": type(exc).__name__, "detail": str(exc)}), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
