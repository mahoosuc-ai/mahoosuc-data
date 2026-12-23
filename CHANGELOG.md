# Changelog

All notable changes to `mahoosuc-data` are documented in this file.
This project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- UTM funnel attribution on README upgrade links and `COMMERCIAL_UPGRADE_HINT` fail-closed error messages.
- `SECURITY.md`, `CHANGELOG.md`, and GitHub issue/PR templates (with DCO `git commit -s` checklist).
- Runnable Python plugin seam example (`examples/custom_connector_plugin.py`) showing how to register a custom `mahoosuc_data.connectors` provider.

## [0.1.1] - 2026-12-22

### Added
- Polished `README.md` with PyPI/CI/license badges, Mermaid architecture diagram, and `entry_points` plugin guide.
- Runnable 60-second end-to-end CLI demo (`examples/quickstart_demo.sh` + `examples/demo_leads.csv`).
- CLI regression tests (`tests/test_cli_demo.py`).

### Fixed
- Fixed `mahoosuc-data model erd` to call `compiler.compile_mermaid_erd`.
- Fixed `mahoosuc-data import profile` to call `profiler.profile_staged_source` and pass `home=home` for `--data-dir` path confinement.

## [0.1.0] - 2026-12-22

### Added
- Initial open-source Apache-2.0 release of `mahoosuc-data`.
- Declarative Draft 2020-12 schema registry (`data_model.v1`, `mapping.v1`, `sync_job.v1`).
- Deterministic SQLite WAL + PostgreSQL-ready DDL & Mermaid ERD compiler.
- Hash-bound approval gates for schema migrations and batch commits.
- 6-stage deterministic importer with NULL-honest coercions and quarantine repair/replay.
- Standard connectors (`file_drop`, `readonly_sql`, `rest_webhook`), schema-drift pausing, 401/403 circuit breaker, DLQ, and isolated SQLite backup/restore SHA-256 drills.
- Five Python `entry_points` extension groups (`backends`, `connectors`, `secret_resolvers`, `approval_gates`, `policy_gates`).
