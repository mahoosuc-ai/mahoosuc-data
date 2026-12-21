"""Standalone end-to-end & clean-room verification tests for mahoosuc-data (Apache 2.0)."""

from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from pathlib import Path

import pytest

import mahoosuc_data
from mahoosuc_data import backup_drill, connectors, extensions, hashing, policy_gates, secrets
from mahoosuc_data.importer import CustomerDataImporter
from mahoosuc_data.migrations import CustomerDataModelRegistry
from mahoosuc_data.sync_engine import CustomerDataSyncEngine

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_clean_room_no_internal_references() -> None:
    """Public OSS repo must not contain internal repo URLs, private modules, or customer names."""
    forbidden = (
        "gitea.mahoosuc.ai",
        "closeragent",
        "Steam Mill",
        "NYeC",
        "HDIM",
        "from hermes_cli",
        "from tools.autonomy",
    )
    hits: list[str] = []
    for base in (REPO_ROOT / "src", REPO_ROOT / "README.md", REPO_ROOT / "pyproject.toml"):
        files = [base] if base.is_file() else [p for p in base.rglob("*") if p.is_file() and "__pycache__" not in p.parts]
        for path in files:
            text = path.read_text(encoding="utf-8", errors="replace")
            for token in forbidden:
                if token in text:
                    hits.append(f"{path.relative_to(REPO_ROOT)}: found forbidden token {token!r}")
    assert hits == [], "Clean-room scan failed:\n" + "\n".join(hits)


def test_phi_fails_closed_without_commercial_gate(tmp_path: Path) -> None:
    reg = CustomerDataModelRegistry(home=tmp_path)
    model_path = reg.init_default_model()
    model = mahoosuc_data.schema_registry.load_model_file(model_path)
    model["entities"][0]["data_classification"] = "regulated_phi"
    with pytest.raises(policy_gates.PHIBlockedError, match="mahoosuc.ai/start"):
        reg.plan_migration(model)


def test_end_to_end_model_import_replay_sync_and_backup_drill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MAHOOSUC_DATA_HOME", str(tmp_path))
    monkeypatch.setenv("CUSTOMER_DATA_DROP_TOKEN", "oss-test-token")

    reg = CustomerDataModelRegistry(home=tmp_path)
    model_path = reg.init_default_model()
    model = mahoosuc_data.schema_registry.load_model_file(model_path)
    plan = reg.plan_migration(model)

    with pytest.raises(policy_gates.AutonomyBlockedError):
        reg.apply_migration(model)

    res = reg.apply_migration(
        model,
        approval_record={
            "plan_hash": plan["plan_hash"],
            "actor": "alice",
            "approval_id": "apr-001",
        },
    )
    assert res["applied"] is True

    csv_file = tmp_path / "leads.csv"
    csv_file.write_text(
        "Lead ID,Name,Email,Phone,Channel,Status,Value,Next Follow Up,Opt In\n"
        "L-1,Acme Cafe,HELLO@Acme.test,,website,closed-won,TBD,2026-12-20,yes\n"
        "L-2,Broken Lead,bad@acme.test,,website,not_a_stage,500,2026-12-21,yes\n",
        encoding="utf-8",
    )

    imp = CustomerDataImporter(home=tmp_path)
    stg = mahoosuc_data.staging.stage_file(csv_file, home=tmp_path)
    mapping = mahoosuc_data.schema_registry.load_default_smb_leads_mapping()

    dry = imp.dry_run(stg["staged_path"], mapping_doc=mapping)
    assert dry["would_insert"] == 1 and dry["quarantined_count"] == 1

    with pytest.raises(policy_gates.AutonomyBlockedError):
        imp.commit(stg["staged_path"], mapping_doc=mapping)

    com = imp.commit(
        stg["staged_path"],
        mapping_doc=mapping,
        approval_record={
            "import_plan_hash": dry["import_plan_hash"],
            "actor": "alice",
            "approval_id": "apr-002",
        },
    )
    assert com["rows_inserted"] == 1 and com["rows_quarantined"] == 1

    with sqlite3.connect(mahoosuc_data.paths.tenant_db_path(tmp_path)) as conn:
        row = conn.execute(
            "SELECT contact_email, stage, estimated_value_usd FROM lead WHERE lead_key = 'L-1'"
        ).fetchone()
    assert row == ("hello@acme.test", "won", None)

    q_rows = imp.list_quarantine(status="open")
    assert len(q_rows) == 1
    fixed = dict(q_rows[0]["raw_row"])
    fixed["Status"] = "qualified"
    rep = imp.replay_quarantine_row(
        q_rows[0]["quarantine_id"],
        fixed_raw_row=fixed,
        mapping_doc=mapping,
        actor="alice",
    )
    assert rep["replayed"] is True
    assert imp.list_quarantine(status="open") == []

    drop_dir = tmp_path / "customer_data" / "drops"
    drop_dir.mkdir(parents=True, exist_ok=True)
    (drop_dir / "drop1.csv").write_text(
        "Lead ID,Name,Email,Phone,Channel,Status,Value,Next Follow Up,Opt In\n"
        "L-3,Drop Lead,drop@acme.test,,referral,new,750,2026-12-22,yes\n",
        encoding="utf-8",
    )
    eng = CustomerDataSyncEngine(home=tmp_path)
    job = mahoosuc_data.schema_registry.load_default_smb_file_drop_job()
    sync_res = eng.run_sync(job, mapping_doc=mapping, connector=connectors.FileDropConnector(drop_dir))
    assert sync_res["rows_inserted"] == 1

    drill = backup_drill.run_isolated_restore_drill(home=tmp_path)
    assert drill["verified"] is True
    assert drill["integrity_check"] == "ok"
    assert drill["tables"]["lead"]["row_count"] == 3


def test_commercial_extensions_fail_closed_in_oss() -> None:
    assert set(connectors.OSS_CONNECTOR_REGISTRY) == {"file_drop", "readonly_sql", "rest_webhook"}
    with pytest.raises(extensions.CommercialCapabilityRequiredError):
        connectors.get_connector_class("hubspot_crm")
    with pytest.raises(secrets.SecretResolutionError):
        secrets.resolve_secret_refs({"token": "vault:secret/data/app#key"})
    assert hashing.compute_plan_hash({"b": 1, "a": 2}) == hashing.compute_plan_hash({"a": 2, "b": 1})


def test_cli_smoke(tmp_path: Path) -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "mahoosuc_data.cli", "--data-dir", str(tmp_path), "model", "init"],
        capture_output=True,
        text=True,
        check=True,
    )
    payload = json.loads(proc.stdout)
    assert payload["ok"] is True
    assert payload["model_id"] == "smb_ops_core"
