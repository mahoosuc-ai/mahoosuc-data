"""Isolated SQLite backup & restore checksum verification drill (Q35)."""

from __future__ import annotations

import hashlib
import json
import shutil
import sqlite3
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mahoosuc_data import paths, storage_guard


class RestoreChecksumMismatchError(RuntimeError):
    """Raised when restored DB integrity, file SHA-256, or per-table checksum fails."""


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            chunk = fh.read(65536)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def compute_db_checksums(db_path: Path) -> dict[str, Any]:
    """Compute integrity_check, file SHA-256, and deterministic per-table row checksums."""
    target = Path(db_path).resolve()
    if not target.is_file():
        raise FileNotFoundError(f"Database file not found: {target}")

    conn = sqlite3.connect(f"file:{target}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        ic_row = conn.execute("PRAGMA integrity_check").fetchone()
        integrity = str(ic_row[0]) if ic_row else "unknown"
        table_rows = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        ).fetchall()
        tables: dict[str, dict[str, Any]] = {}
        for tr in table_rows:
            tname = str(tr["name"])
            cols_info = conn.execute(f"PRAGMA table_info({tname})").fetchall()
            col_names = [str(c["name"]) for c in cols_info]
            if "_natural_key" in col_names:
                order_clause = "ORDER BY _natural_key"
            elif "id" in col_names:
                order_clause = "ORDER BY id"
            else:
                order_clause = "ORDER BY rowid"

            h = hashlib.sha256()
            count = 0
            cur = conn.execute(f"SELECT * FROM {tname} {order_clause}")
            for row in cur:
                count += 1
                row_dict = {col: row[col] for col in col_names}
                encoded = json.dumps(row_dict, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
                h.update(encoded.encode("utf-8"))
                h.update(b"\n")
            tables[tname] = {
                "row_count": count,
                "content_sha256": h.hexdigest(),
            }

        model_info: dict[str, Any] | None = None
        migration_count = 0
        if "_cd_schema_migrations" in tables:
            migration_count = tables["_cd_schema_migrations"]["row_count"]
        if "_cd_model_snapshots" in tables:
            snap = conn.execute(
                "SELECT model_id, version, plan_hash FROM _cd_model_snapshots ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if snap:
                model_info = {
                    "model_id": snap["model_id"],
                    "version": snap["version"],
                    "plan_hash": snap["plan_hash"],
                }
    finally:
        conn.close()

    return {
        "integrity_check": integrity,
        "db_sha256": _file_sha256(target),
        "table_count": len(tables),
        "tables": tables,
        "migration_count": migration_count,
        "latest_model": model_info,
    }


def create_verified_backup(
    home: Path | None = None,
    *,
    label: str = "manual",
) -> dict[str, Any]:
    """Create an online SQLite backup + manifest checksum file inside snapshots/."""
    safe_label = paths.validate_safe_id(label, "label")
    resolved_home = paths.resolve_home(home)
    live_db = paths.tenant_db_path(resolved_home)
    if not live_db.is_file():
        raise FileNotFoundError(f"Tenant database not found at {live_db}")

    storage_guard.check_storage_ready(paths.customer_data_root(resolved_home))
    snap_dir = paths.snapshots_dir(resolved_home)
    snap_dir.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup_path = snap_dir / f"backup_{ts}_{safe_label}.db"

    src_conn = sqlite3.connect(f"file:{live_db}?mode=ro", uri=True)
    dst_conn = sqlite3.connect(backup_path)
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()

    checksums = compute_db_checksums(backup_path)
    if checksums["integrity_check"] != "ok":
        raise RestoreChecksumMismatchError(
            f"Backup failed PRAGMA integrity_check: {checksums['integrity_check']}"
        )

    manifest = {
        "created_at": _utc_now_iso(),
        "label": safe_label,
        "backup_file": backup_path.name,
        **checksums,
    }
    manifest_path = Path(f"{backup_path}.manifest.json")
    manifest_path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "ok": True,
        "backup_path": str(backup_path),
        "manifest_path": str(manifest_path),
        "manifest": manifest,
    }


def _emit_drill_evidence(home: Path, record: dict[str, Any]) -> None:
    ev_path = paths.capabilities_evidence_path(home)
    ev_path.parent.mkdir(parents=True, exist_ok=True)
    with ev_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(record, sort_keys=True) + "\n")


def run_isolated_restore_drill(
    home: Path | None = None,
    *,
    backup_path: str | Path | None = None,
    verify_checksums: bool = True,
) -> dict[str, Any]:
    """Restore a backup into an isolated temp dir (never live DB) and verify checksums."""
    resolved_home = paths.resolve_home(home)
    snap_dir = paths.snapshots_dir(resolved_home)
    live_checksums: dict[str, Any] | None = None

    if backup_path is None:
        live_db = paths.tenant_db_path(resolved_home)
        live_checksums = compute_db_checksums(live_db)
        created = create_verified_backup(resolved_home, label="drill")
        target_backup = Path(created["backup_path"])
        manifest = created["manifest"]
    else:
        target_backup = paths.resolve_confined_path(
            backup_path,
            allowed_root=snap_dir,
            label="backup_path",
        )
        if not target_backup.is_file():
            raise FileNotFoundError(f"Backup file not found: {target_backup}")
        manifest_path = Path(f"{target_backup}.manifest.json")
        if not manifest_path.is_file():
            raise FileNotFoundError(f"Backup manifest not found: {manifest_path}")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))

    with tempfile.TemporaryDirectory(prefix="cd_restore_drill_") as tmp_dir:
        restored_db = Path(tmp_dir) / "restored.db"
        shutil.copyfile(target_backup, restored_db)
        restored_checksums = compute_db_checksums(restored_db)

    if verify_checksums:
        mismatches: list[str] = []
        if restored_checksums["integrity_check"] != "ok":
            mismatches.append(f"integrity_check={restored_checksums['integrity_check']!r}")
        if restored_checksums["db_sha256"] != manifest.get("db_sha256"):
            mismatches.append("db_sha256 mismatch against backup manifest")

        expected_tables = manifest.get("tables") or {}
        actual_tables = restored_checksums["tables"]
        if set(actual_tables.keys()) != set(expected_tables.keys()):
            mismatches.append("table set mismatch against manifest")
        else:
            for tname, exp in expected_tables.items():
                act = actual_tables[tname]
                if act["row_count"] != exp["row_count"] or act["content_sha256"] != exp["content_sha256"]:
                    mismatches.append(f"table {tname!r} row_count/content_sha256 mismatch")

        if live_checksums is not None and actual_tables != live_checksums["tables"]:
            mismatches.append("restored tables do not match live database state")

        if mismatches:
            raise RestoreChecksumMismatchError(
                "Isolated restore checksum verification failed: " + "; ".join(mismatches)
            )

    now = _utc_now_iso()
    _emit_drill_evidence(
        resolved_home,
        {
            "event": "customer_data.backup.restore_drill",
            "timestamp": now,
            "backup_file": target_backup.name,
            "db_sha256": restored_checksums["db_sha256"],
            "table_count": restored_checksums["table_count"],
            "verify_checksums": bool(verify_checksums),
            "integrity_check": restored_checksums["integrity_check"],
        },
    )
    return {
        "ok": True,
        "verified": bool(verify_checksums),
        "backup_path": str(target_backup),
        "db_sha256": restored_checksums["db_sha256"],
        "table_count": restored_checksums["table_count"],
        "tables": restored_checksums["tables"],
        "integrity_check": restored_checksums["integrity_check"],
        "latest_model": restored_checksums["latest_model"],
    }
