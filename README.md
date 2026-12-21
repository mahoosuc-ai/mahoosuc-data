# mahoosuc-data

**Open-source governed data modeling, deterministic 6-stage importation, quarantine replay, and connector sync engine** (Apache 2.0).

Built for AI-agent and operations engineering teams that refuse silent data corruption:

- **Declarative Draft 2020-12 Schemas:** Define entities, natural keys, typed fields, relationships, and retention in YAML (`data_model.v1`, `mapping.v1`, `sync_job.v1`).
- **Deterministic DDL & Mermaid ERD Compiler:** Compile versioned SQLite WAL (and PostgreSQL-ready) migrations with mandatory provenance columns (`_natural_key`, `_source_id`, `_row_hash`, `_ingested_at`, `_updated_at`, `_sync_run_id`, `_tombstoned_at`) and Mermaid `erDiagram` output.
- **Hash-Bound Approval Gates:** Schema migrations and batch commits fail closed unless given an exact matching `plan_hash` / `import_plan_hash`, `actor`, and `approval_id` (plus explicit confirmation for destructive DDL).
- **NULL-Honest Coercions & Quarantine Replay:** Blank or unparseable numeric cells map to SQL `NULL` (never `0`). Invalid rows land in `_cd_import_quarantine` with secret-field redaction and can be repaired and replayed individually.
- **Typed Connector Bus & Resilience Guards:** Includes `file_drop`, `readonly_sql`, and HMAC-verified `rest_webhook` connectors, schema-drift fail-closed pausing, 401/403 auth circuit breaking, dead-letter queue, and isolated SQLite backup/restore checksum drills.
- **Extensible via Python `entry_points`:** Plug in custom backends, connectors, secret resolvers, approval gates, or compliance policy gates under `mahoosuc_data.*`.

## Quick Start (2 Minutes)

```bash
pip install mahoosuc-data

export MAHOOSUC_DATA_HOME=./my-workspace

# 1. Initialize, validate, diff, and apply the starter model
mahoosuc-data model init
mahoosuc-data model validate
PLAN_HASH=$(mahoosuc-data model diff | python3 -c "import json,sys; print(json.load(sys.stdin)['plan']['plan_hash'])")
mahoosuc-data model apply --plan-hash "$PLAN_HASH" --actor alice --approval-id apr-001
mahoosuc-data model erd

# 2. Stage, dry-run (0 writes), and commit a CSV import
mahoosuc-data import stage ./leads.csv
mahoosuc-data import dry-run --staged <staged_path> --mapping smb_leads
mahoosuc-data import commit --staged <staged_path> --mapping smb_leads --plan-hash <import_plan_hash> --actor alice --approval-id apr-002

# 3. Inspect quarantine & verify backup restore integrity
mahoosuc-data import quarantine --status open
mahoosuc-data backup drill
```

## Open-Source Core vs. Managed Agent Mahoo

| Capability | `mahoosuc-data` (Apache 2.0) | Managed Agent Mahoo ([mahoosuc.ai/start](https://mahoosuc.ai/start)) |
|---|---|---|
| Draft 2020-12 schemas, Mermaid ERD, CLI | Included | Included |
| Local SQLite WAL store & restore drills | Included | Included |
| 6-stage importer, NULL-honest coercions, quarantine replay | Included | Included |
| Standard connectors (`file_drop`, `readonly_sql`, `rest_webhook`) | Included | Included |
| `env:` secret resolution & local hash-bound approval gate | Included | Included |
| Multi-tenant PostgreSQL Silo-Stamp & Fleet Operations Console | Plugin seam (`mahoosuc_data.backends`) | Managed |
| HashiCorp Vault KV v2 KMS & PHI/BAA isolation enforcement | Plugin seam (`mahoosuc_data.secret_resolvers`, `policy_gates`) | Managed |
| Commercial SaaS connectors (HubSpot, Stripe, QuickBooks, Google Sheets, POS) | Plugin seam (`mahoosuc_data.connectors`) | Managed |
| Governed outbound sync, conflict inbox & Customer Portal UI | — | Managed |

Need hosted multi-tenant Postgres, Vault KMS, PHI/BAA compliance, or managed SaaS connectors? Visit **[mahoosuc.ai/start](https://mahoosuc.ai/start)**.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). All contributions require DCO sign-off (`git commit -s`); see [CONTRIBUTING.md](CONTRIBUTING.md).
