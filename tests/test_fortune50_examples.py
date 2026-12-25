"""Tests for the Fortune 50 archetype showcase examples in mahoosuc-data."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import yaml

from mahoosuc_data import schema_registry

SHOWCASE_DIR = Path(__file__).resolve().parents[1] / "examples" / "fortune50_showcase"


def test_fortune50_examples_validate_all_models_mappings_and_sync_jobs() -> None:
    matrix = json.loads((SHOWCASE_DIR / "fortune50_matrix.json").read_text(encoding="utf-8"))
    assert matrix["synthetic_archetype"] is True
    assert len(matrix["sectors"]) == 10
    assert len(matrix["businesses"]) == 50

    for sec in matrix["sectors"]:
        sid = sec["sector_id"]
        model = yaml.safe_load((SHOWCASE_DIR / "models" / f"{sid}.data_model.v1.yaml").read_text(encoding="utf-8"))
        mapping = yaml.safe_load((SHOWCASE_DIR / "mappings" / f"{sid}_primary.mapping.v1.yaml").read_text(encoding="utf-8"))
        sync_job = yaml.safe_load((SHOWCASE_DIR / "sync_jobs" / f"{sid}_legacy_drop.sync_job.v1.yaml").read_text(encoding="utf-8"))

        assert schema_registry.validate_contract("data_model", model) == []
        assert schema_registry.validate_contract("mapping", mapping) == []
        assert schema_registry.validate_contract("sync_job", sync_job) == []
        assert (SHOWCASE_DIR / "fixtures" / f"{sid}_dirty_batch.csv").is_file()
        assert (SHOWCASE_DIR / "fixtures" / f"{sid}_drifted_batch.csv").is_file()


def test_fortune50_showcase_runner_passes_all_10_sectors() -> None:
    runner_path = SHOWCASE_DIR / "run_showcase.py"
    spec = importlib.util.spec_from_file_location("fortune50_run_showcase", runner_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    report = mod.run_all()
    assert report["sectors_passed"] == 10
    assert report["sectors_total"] == 10
    assert report["businesses_covered"] == 50
    assert report["total_entities"] >= 90
    assert report["total_chained_events"] > 0
    assert report["total_duplicate_deliveries_absorbed"] == report["total_chained_events"]
    for s in report["sectors"]:
        assert s["reconciled"] is True
        assert s["drift_paused"] is True
        assert s["backup_drill_ok"] is True
