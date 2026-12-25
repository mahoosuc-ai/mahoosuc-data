# mahoosuc-data

[![PyPI version](https://img.shields.io/pypi/v/mahoosuc-data.svg)](https://pypi.org/project/mahoosuc-data/)
[![Python versions](https://img.shields.io/pypi/pyversions/mahoosuc-data.svg)](https://pypi.org/project/mahoosuc-data/)
[![CI](https://github.com/mahoosuc-ai/mahoosuc-data/actions/workflows/ci.yml/badge.svg)](https://github.com/mahoosuc-ai/mahoosuc-data/actions/workflows/ci.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**Open-source governed data modeling, deterministic 6-stage importation, quarantine replay, and connector sync engine** (Apache 2.0).

Built for AI-agent and operations engineering teams that refuse silent data corruption:

- **Declarative Draft 2020-12 Schemas:** Define entities, natural keys, typed fields, relationships, and retention in YAML (`data_model.v1`, `mapping.v1`, `sync_job.v1`).
- **Deterministic DDL & Mermaid ERD Compiler:** Compile versioned SQLite WAL (and PostgreSQL-ready) migrations with mandatory provenance columns (`_natural_key`, `_source_id`, `_row_hash`, `_ingested_at`, `_updated_at`, `_sync_run_id`, `_tombstoned_at`) and Mermaid `erDiagram` output.
- **Hash-Bound Approval Gates:** Schema migrations and batch commits fail closed unless given an exact matching `plan_hash` / `import_plan_hash`, `actor`, and `approval_id` (plus explicit confirmation for destructive DDL).
- **NULL-Honest Coercions & Quarantine Replay:** Blank or unparseable numeric cells (`""`, `"TBD"`, `"N/A"`) map to SQL `NULL` — never `0`. Invalid rows land in `_cd_import_quarantine` with secret-field redaction and can be repaired and replayed individually.
- **Typed Connector Bus & Resilience Guards:** Includes `file_drop`, `readonly_sql`, and HMAC-verified `rest_webhook` connectors, schema-drift fail-closed pausing, 401/403 auth circuit breaking, dead-letter queue, and isolated SQLite backup/restore checksum drills.
- **Extensible via Python `entry_points`:** Plug in custom backends, connectors, secret resolvers, approval gates, or compliance policy gates under `mahoosuc_data.*`.

## Architecture

```mermaid
flowchart LR
  YAML["Declarative YAML\n(model / mapping / sync_job)"] --> Reg["Draft 2020-12\nSchema Registry"]
  Reg --> Comp["DDL + Mermaid ERD\nCompiler"]
  Comp --> Gate["Hash-Bound\nApproval Gate"]
  Gate --> Store["SQLite WAL Store\n(+ Provenance Columns)"]

  Src["CSV / JSON / XLSX /\nSQL / Webhook"] --> Stage["6-Stage Importer\n(Stage -> Profile -> Dry-Run -> Commit)"]
  Stage -->|"Valid rows"| Store
  Stage -->|"Invalid rows"| Quar["Quarantine Table\n(Repair & Replay)"]
  Quar -->|"Replay"| Store

  Ext["Python entry_points\n(backends, connectors,\nsecrets, policy, approvals)"] -.-> Store
```

## Quick Start (60 Seconds)

Install from PyPI:

```bash
pip install mahoosuc-data
```

Run the included end-to-end demo script (initializes a temp workspace, applies a hash-bound migration, imports `examples/demo_leads.csv`, verifies `TBD -> SQL NULL`, repairs and replays a quarantined row, and runs a SHA-256 backup/restore drill):

```bash
./examples/quickstart_demo.sh
```

Or run the **Fortune 50 Market-Leader Archetype Showcase** (10 complex sector models, 93 entities, 50 businesses, dirty/drifted CSV fixtures, backup drills, and SHA-256 hash-chained event outbox):

```bash
python examples/fortune50_showcase/run_showcase.py
```

See [`examples/fortune50_showcase/README.md`](examples/fortune50_showcase/README.md) for the full 50-business coverage matrix.

Or run the CLI commands step by step:

```bash
export MAHOOSUC_DATA_HOME=./my-workspace

# 1. Initialize, validate, diff, and apply the starter model
mahoosuc-data model init
mahoosuc-data model validate
PLAN_HASH=$(mahoosuc-data model diff | python3 -c "import json,sys; print(json.load(sys.stdin)['plan']['plan_hash'])")
mahoosuc-data model apply --plan-hash "$PLAN_HASH" --actor alice --approval-id apr-001
mahoosuc-data model erd

# 2. Stage, profile (zero-token), dry-run (0 writes), and commit a CSV import
mahoosuc-data import stage ./examples/demo_leads.csv
mahoosuc-data import dry-run --staged <staged_path> --mapping smb_leads
mahoosuc-data import commit --staged <staged_path> --mapping smb_leads --plan-hash <import_plan_hash> --actor alice --approval-id apr-002

# 3. Inspect quarantine, replay repaired rows, and verify backup integrity
mahoosuc-data import quarantine --status open
mahoosuc-data backup drill
```

## Extending via Python `entry_points`

`mahoosuc-data` exposes five extension groups so teams can plug in proprietary backends, secret managers, SaaS connectors, or enterprise policy gates without forking the core:

| Entry-Point Group | Purpose |
|---|---|
| `mahoosuc_data.backends` | Alternative tenant storage engines (e.g. PostgreSQL) |
| `mahoosuc_data.connectors` | Custom or SaaS data connectors |
| `mahoosuc_data.secret_resolvers` | External KMS / Vault secret resolvers |
| `mahoosuc_data.policy_gates` | Data classification / compliance gates (e.g. PHI/BAA) |
| `mahoosuc_data.approval_gates` | External HITL / autonomy approval verifiers |

Registering a plugin in your own package's `pyproject.toml`:

```toml
[project.entry-points."mahoosuc_data.connectors"]
my_erp = "my_company_pkg.connectors:MyErpConnector"
```

Or programmatically at runtime:

```python
from mahoosuc_data import extensions

extensions.register_connector("my_erp", MyErpConnector)
```

## Open-Source Core vs. Managed Agent Mahoo

| Capability | `mahoosuc-data` (Apache 2.0) | Managed Agent Mahoo ([mahoosuc.ai/start](https://mahoosuc.ai/start?utm_source=github&utm_medium=readme&utm_campaign=mahoosuc-data)) |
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

Need hosted multi-tenant Postgres, Vault KMS, PHI/BAA compliance, or managed SaaS connectors? Visit **[mahoosuc.ai/start](https://mahoosuc.ai/start?utm_source=github&utm_medium=readme&utm_campaign=mahoosuc-data)**.

## Development & Contributing

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
pytest -q
```

Licensed under the [Apache License, Version 2.0](LICENSE). All contributions require DCO sign-off (`git commit -s`); see [CONTRIBUTING.md](CONTRIBUTING.md).
