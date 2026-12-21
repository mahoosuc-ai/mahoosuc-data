"""SQLite WAL connection and metadata DDL helpers for plugins/customer_data."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from mahoosuc_data.paths import tenant_db_path

_METADATA_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS _cd_schema_migrations (
        id               INTEGER PRIMARY KEY,
        model_id         TEXT NOT NULL,
        version          INTEGER NOT NULL,
        plan_hash        TEXT NOT NULL UNIQUE,
        destructive      INTEGER NOT NULL DEFAULT 0,
        actor            TEXT NOT NULL,
        approval_id      TEXT,
        applied_at       TEXT NOT NULL,
        sqlite_sql_json  TEXT NOT NULL,
        postgres_sql_json TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_model_snapshots (
        id         INTEGER PRIMARY KEY,
        model_id   TEXT NOT NULL,
        version    INTEGER NOT NULL,
        plan_hash  TEXT NOT NULL,
        model_json TEXT NOT NULL,
        created_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_import_run (
        id                 INTEGER PRIMARY KEY,
        run_id             TEXT NOT NULL UNIQUE,
        model_id           TEXT NOT NULL,
        model_version      INTEGER NOT NULL,
        entity_id          TEXT NOT NULL,
        mapping_id         TEXT NOT NULL,
        source_id          TEXT NOT NULL,
        source_file_sha256 TEXT NOT NULL,
        import_plan_hash   TEXT NOT NULL,
        mode               TEXT NOT NULL,
        status             TEXT NOT NULL,
        actor              TEXT NOT NULL,
        approval_id        TEXT,
        snapshot_path      TEXT,
        total_source_rows  INTEGER NOT NULL,
        rows_inserted      INTEGER NOT NULL,
        rows_updated       INTEGER NOT NULL,
        rows_skipped       INTEGER NOT NULL,
        rows_quarantined   INTEGER NOT NULL,
        started_at         TEXT NOT NULL,
        finished_at        TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_import_quarantine (
        id             INTEGER PRIMARY KEY,
        quarantine_id  TEXT NOT NULL UNIQUE,
        run_id         TEXT NOT NULL,
        entity_id      TEXT NOT NULL,
        mapping_id     TEXT NOT NULL,
        row_index      INTEGER NOT NULL,
        raw_row_json   TEXT NOT NULL,
        error_code     TEXT NOT NULL,
        error_field    TEXT,
        error_message  TEXT NOT NULL,
        status         TEXT NOT NULL DEFAULT 'open',
        fixed_row_json TEXT,
        created_at     TEXT NOT NULL,
        resolved_at    TEXT,
        resolved_by    TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_cd_import_run_entity ON _cd_import_run(entity_id, finished_at)",
    "CREATE INDEX IF NOT EXISTS idx_cd_import_quarantine_run ON _cd_import_quarantine(run_id, status)",
    """
    CREATE TABLE IF NOT EXISTS _cd_sync_cursor (
        job_id           TEXT PRIMARY KEY,
        connector_type   TEXT NOT NULL,
        cursor_value     TEXT,
        last_schema_json TEXT,
        last_good_sync_at TEXT,
        updated_at       TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_sync_run (
        id               INTEGER PRIMARY KEY,
        run_id           TEXT NOT NULL UNIQUE,
        job_id           TEXT NOT NULL,
        connector_type   TEXT NOT NULL,
        entity_id        TEXT NOT NULL,
        direction        TEXT NOT NULL,
        status           TEXT NOT NULL,
        rows_seen        INTEGER NOT NULL DEFAULT 0,
        rows_inserted    INTEGER NOT NULL DEFAULT 0,
        rows_updated     INTEGER NOT NULL DEFAULT 0,
        rows_skipped     INTEGER NOT NULL DEFAULT 0,
        rows_quarantined INTEGER NOT NULL DEFAULT 0,
        rows_reaped      INTEGER NOT NULL DEFAULT 0,
        cursor_before    TEXT,
        cursor_after     TEXT,
        error_code       TEXT,
        error_message    TEXT,
        started_at       TEXT NOT NULL,
        finished_at      TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_connector_health (
        job_id               TEXT PRIMARY KEY,
        connector_type       TEXT NOT NULL,
        entity_id            TEXT NOT NULL,
        state                TEXT NOT NULL,
        last_good_sync_at    TEXT,
        last_attempt_at      TEXT NOT NULL,
        consecutive_failures INTEGER NOT NULL DEFAULT 0,
        blind_spot_reason    TEXT,
        remediation_hint     TEXT,
        drift_draft_json     TEXT,
        updated_at           TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_sync_dead_letter (
        id            INTEGER PRIMARY KEY,
        dlq_id        TEXT NOT NULL UNIQUE,
        run_id        TEXT NOT NULL,
        job_id        TEXT NOT NULL,
        entity_id     TEXT NOT NULL,
        payload_json  TEXT NOT NULL,
        error_code    TEXT NOT NULL,
        error_message TEXT NOT NULL,
        attempts      INTEGER NOT NULL DEFAULT 1,
        next_retry_at TEXT,
        status        TEXT NOT NULL DEFAULT 'open',
        created_at    TEXT NOT NULL,
        updated_at    TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_cd_sync_run_job ON _cd_sync_run(job_id, finished_at)",
    "CREATE INDEX IF NOT EXISTS idx_cd_sync_dlq_job ON _cd_sync_dead_letter(job_id, status)",
    """
    CREATE TABLE IF NOT EXISTS _cd_sync_conflict (
        id                     INTEGER PRIMARY KEY,
        conflict_id            TEXT NOT NULL UNIQUE,
        job_id                 TEXT NOT NULL,
        entity_id              TEXT NOT NULL,
        natural_key            TEXT NOT NULL,
        local_record_json      TEXT NOT NULL,
        remote_record_json     TEXT NOT NULL,
        conflicting_fields_json TEXT NOT NULL,
        policy                 TEXT NOT NULL,
        status                 TEXT NOT NULL DEFAULT 'open',
        resolved_record_json   TEXT,
        resolved_by            TEXT,
        created_at             TEXT NOT NULL,
        resolved_at            TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS _cd_outbound_push (
        id                  INTEGER PRIMARY KEY,
        push_id             TEXT NOT NULL UNIQUE,
        idempotency_key     TEXT NOT NULL UNIQUE,
        job_id              TEXT NOT NULL,
        entity_id           TEXT NOT NULL,
        connector_type      TEXT NOT NULL,
        action_payload_hash TEXT NOT NULL,
        record_count        INTEGER NOT NULL,
        status              TEXT NOT NULL,
        actor               TEXT NOT NULL,
        approval_id         TEXT,
        receipt_json        TEXT,
        created_at          TEXT NOT NULL,
        executed_at         TEXT
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_cd_sync_conflict_status ON _cd_sync_conflict(job_id, status)",
    "CREATE INDEX IF NOT EXISTS idx_cd_outbound_push_job ON _cd_outbound_push(job_id, status)",
)


def connect_tenant_db(db_path: Path | None = None, *, readonly: bool = False) -> sqlite3.Connection:
    """Open the tenant SQLite database with FK enforcement and WAL fallback."""
    target = Path(db_path) if db_path is not None else tenant_db_path()
    if readonly:
        uri = f"file:{target}?mode=ro"
        conn = sqlite3.connect(uri, uri=True)
        conn.row_factory = sqlite3.Row
        return conn

    target.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(target)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    try:
        conn.execute("PRAGMA journal_mode = WAL")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def ensure_metadata_tables(conn: sqlite3.Connection) -> None:
    """Idempotently create migration and model snapshot ledger tables."""
    for stmt in _METADATA_DDL:
        conn.execute(stmt)
    conn.commit()
