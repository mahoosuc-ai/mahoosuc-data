"""mahoosuc-data — Open-Source Governed Data Modeling, Import & Sync Engine (Apache 2.0)."""

from __future__ import annotations

from mahoosuc_data import (
    backup_drill,
    coercions,
    compiler,
    connectors,
    db,
    drift,
    extensions,
    hashing,
    importer,
    migrations,
    paths,
    policy_gates,
    profiler,
    schema_registry,
    secrets,
    staging,
    storage_guard,
    sync_engine,
)

__version__ = "0.1.1"

__all__ = [
    "__version__",
    "backup_drill",
    "coercions",
    "compiler",
    "connectors",
    "db",
    "drift",
    "extensions",
    "hashing",
    "importer",
    "migrations",
    "paths",
    "policy_gates",
    "profiler",
    "schema_registry",
    "secrets",
    "staging",
    "storage_guard",
    "sync_engine",
]
