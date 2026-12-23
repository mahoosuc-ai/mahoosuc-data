"""Regression tests for CLI subcommands exercised by the quickstart demo."""

from __future__ import annotations

import json
from pathlib import Path

from mahoosuc_data import cli


def test_cli_model_erd_and_import_profile(tmp_path: Path, capsys) -> None:
    assert cli.main(["--data-dir", str(tmp_path), "model", "init"]) == 0
    capsys.readouterr()

    assert cli.main(["--data-dir", str(tmp_path), "model", "erd"]) == 0
    erd_out = capsys.readouterr().out
    assert "erDiagram" in erd_out
    assert "lead {" in erd_out

    csv_file = tmp_path / "leads.csv"
    csv_file.write_text(
        "Lead ID,Name,Email,Phone,Channel,Status,Value,Next Follow Up,Opt In\n"
        "LD-1,Acme,a@acme.example,555-0100,website,new,TBD,2026-05-15,true\n",
        encoding="utf-8",
    )
    assert cli.main(["--data-dir", str(tmp_path), "import", "stage", str(csv_file)]) == 0
    staged_payload = json.loads(capsys.readouterr().out)
    staged_path = staged_payload["staged_path"]

    assert cli.main(["--data-dir", str(tmp_path), "import", "profile", staged_path]) == 0
    profile_payload = json.loads(capsys.readouterr().out)
    assert profile_payload["ok"] is True
    assert profile_payload["profile"]["row_count"] == 1


def test_commercial_upgrade_hint_includes_utm_attribution() -> None:
    from mahoosuc_data import extensions

    assert "https://mahoosuc.ai/start" in extensions.COMMERCIAL_UPGRADE_HINT
    assert "utm_source=mahoosuc-data" in extensions.COMMERCIAL_UPGRADE_HINT
    assert "utm_campaign=open-core-gate" in extensions.COMMERCIAL_UPGRADE_HINT
