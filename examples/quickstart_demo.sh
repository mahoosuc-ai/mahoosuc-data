#!/usr/bin/env bash
# End-to-end 60-second CLI demo for mahoosuc-data.
# Demonstrates: schema init/diff/apply (hash-bound approval), Mermaid ERD,
# 6-stage CSV import, NULL-honest coercion (TBD -> NULL), quarantine repair
# & replay, and isolated backup/restore SHA-256 checksum drill.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CSV_PATH="${SCRIPT_DIR}/demo_leads.csv"
DEMO_HOME="$(mktemp -d -t mahoosuc-data-demo.XXXXXX)"
trap 'rm -rf "$DEMO_HOME"' EXIT

export MAHOOSUC_DATA_HOME="$DEMO_HOME"
CLI="${MAHOOSUC_DATA_CLI:-mahoosuc-data}"

echo "=== 1. Initialize, validate, diff, and apply starter data model ==="
"$CLI" model init >/dev/null
"$CLI" model validate >/dev/null
PLAN_HASH="$("$CLI" model diff | python3 -c "import json,sys; print(json.load(sys.stdin)['plan']['plan_hash'])")"
echo "Computed plan_hash: $PLAN_HASH"
"$CLI" model apply --plan-hash "$PLAN_HASH" --actor demo-user --approval-id apr-model-001 >/dev/null
echo "Schema applied successfully."

echo ""
echo "=== 2. Render Mermaid ERD ==="
"$CLI" model erd | head -n 16

echo ""
echo "=== 3. Stage, profile (zero-token), dry-run, and commit demo_leads.csv ==="
STAGED_PATH="$("$CLI" import stage "$CSV_PATH" | python3 -c "import json,sys; print(json.load(sys.stdin)['staged_path'])")"
"$CLI" import profile "$STAGED_PATH" | python3 -c "import json,sys; p=json.load(sys.stdin)['profile']; print('Profiled rows:', p.get('row_count'), 'columns:', len(p.get('columns', [])))"
DRY_JSON="$("$CLI" import dry-run --staged "$STAGED_PATH" --mapping smb_leads)"
IMPORT_HASH="$(printf '%s' "$DRY_JSON" | python3 -c "import json,sys; d=json.load(sys.stdin); print(d['import_plan_hash'])")"
printf '%s' "$DRY_JSON" | python3 -c "import json,sys; d=json.load(sys.stdin); print('Dry-run preview -> would_insert:', d['would_insert'], 'quarantined:', d['quarantined_count'], 'plan_hash:', d['import_plan_hash'][:16] + '...')"

"$CLI" import commit \
  --staged "$STAGED_PATH" \
  --mapping smb_leads \
  --plan-hash "$IMPORT_HASH" \
  --actor demo-user \
  --approval-id apr-import-001 >/dev/null
echo "Batch committed."

echo ""
echo "=== 4. Inspect quarantine and repair + replay LD-1004 (carrier_pigeon -> referral) ==="
Q_ID="$("$CLI" import quarantine --status open | python3 -c "import json,sys; rows=json.load(sys.stdin)['rows']; print(rows[0]['quarantine_id'])")"
echo "Open quarantine row: $Q_ID"
"$CLI" import replay "$Q_ID" \
  --mapping smb_leads \
  --fixed-json '{"Lead ID":"LD-1004","Name":"Summit Trail Inn","Email":"desk@summittrail.example","Phone":"207-555-0188","Channel":"referral","Status":"new","Value":"9500.00","Next Follow Up":"2026-06-01","Opt In":"true"}' \
  --actor demo-user >/dev/null
echo "Quarantine row repaired and replayed."

echo ""
echo "=== 5. Verify NULL-honest coercion (LD-1002 Value=TBD -> SQL NULL, never 0) ==="
DB_PATH="$("$CLI" model status | python3 -c "import json,sys; print(json.load(sys.stdin)['db_path'])")"
python3 - "$DB_PATH" <<'PY'
import sqlite3, sys
con = sqlite3.connect(sys.argv[1])
rows = con.execute("SELECT lead_key, contact_name, source_channel, estimated_value_usd FROM lead ORDER BY lead_key").fetchall()
for r in rows:
    print(" ", r)
assert rows[1][0] == "LD-1002" and rows[1][3] is None, f"Expected NULL for TBD, got {rows[1]}"
assert len(rows) == 4, f"Expected 4 rows after replay, got {len(rows)}"
PY

echo ""
echo "=== 6. Run isolated backup/restore SHA-256 checksum drill ==="
"$CLI" backup drill | python3 -c "import json,sys; d=json.load(sys.stdin); print('Backup drill -> ok:', d.get('ok'), 'verified:', d.get('verified', d.get('checksums_match')))"
echo ""
echo "Demo completed cleanly in $DEMO_HOME (cleaned up on exit)."
