# Fortune 50 Market-Leader Archetype Showcase

Synthetic public-domain data modeling and batch-to-event migration proof pack covering **50 market-leading businesses mapped to 10 complex `customer_data.model.v1` sector schemas** (~93 entities total).

> **Disclaimer:** Every model, company mapping, and CSV fixture in this directory is a **synthetic public-domain archetype** (`synthetic_archetype: true`). It contains zero proprietary schemas, zero real PII/PHI, and zero customer endorsement claims. All numbers produced by `run_showcase.py` are `deterministic_synthetic_benchmark` outputs executed locally in isolated temporary SQLite workspaces.

## Sectors Covered (10 Sectors · 50 Businesses · 93 Entities)

1. `retail_omnichannel` (10 entities) — Walmart, Amazon, Costco, Home Depot, Target
2. `healthcare_payer_clinical` (10 entities, `regulated_phi` marker) — UnitedHealth Group, CVS Health, Cigna, Elevance Health, Centene
3. `pharma_coldchain_distribution` (9 entities) — McKesson, Cencora, Cardinal Health, Johnson & Johnson, Eli Lilly
4. `banking_payments_lending` (10 entities) — JPMorgan Chase, Bank of America, Citigroup, Wells Fargo, Goldman Sachs
5. `insurance_underwriting_claims` (9 entities) — Berkshire Hathaway (GEICO), State Farm, Progressive, MetLife, Prudential
6. `cloud_ai_telecom_saas` (9 entities) — Alphabet, Microsoft, Apple, AT&T, Comcast
7. `energy_utilities_commodities` (9 entities) — ExxonMobil, Chevron, Marathon Petroleum, Phillips 66, Valero
8. `automotive_industrial_mfg` (9 entities) — Ford, General Motors, Boeing, Lockheed Martin, Caterpillar
9. `logistics_parcel_freight` (9 entities) — UPS, FedEx, Delta Air Lines, United Airlines, American Airlines
10. `cpg_food_agriculture_retail` (9 entities) — PepsiCo, Procter & Gamble, Sysco, Kroger, Albertsons

## Run the Proof Pack Locally

```bash
python examples/fortune50_showcase/run_showcase.py
python examples/fortune50_showcase/run_showcase.py --json
```

Each sector executes inside an isolated temporary directory and verifies:
- Draft 2020-12 schema validation (`data_model.v1`, `mapping.v1`, `sync_job.v1`)
- Dual-dialect SQLite + PostgreSQL DDL and Mermaid `erDiagram` compilation
- Hash-bound migration apply and zero-write dry-run preview
- 6-stage dirty-batch import with reconciliation invariant and `NULL`-honest coercion (`TBD` / `N/A` / `PEND` -> SQL `NULL`, never `0`)
- Schema-drift fail-closed pausing (`schema_drift_paused`) via `FileDropConnector`
- Online SQLite backup and isolated SHA-256 restore verification drill
- Transactional outbox with `uuid5` idempotency and SHA-256 hash-chained event verification (absorbing 2x duplicate deliveries)

## Open-Source Core vs. Managed Platform

This example uses the Apache-2.0 `mahoosuc-data` core plus Python stdlib hash-chaining. Teams needing hosted multi-tenant PostgreSQL silos, HashiCorp Vault KV v2 KMS, fail-closed PHI/BAA isolation gates, commercial SaaS connectors, or Ed25519 signed cross-service event relay can explore Managed Agent Mahoo at **[mahoosuc.ai/start](https://mahoosuc.ai/start?utm_source=github&utm_medium=readme&utm_campaign=mahoosuc-data-fortune50)**.
