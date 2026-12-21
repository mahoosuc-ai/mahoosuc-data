"""Workspace-isolated path helpers for mahoosuc-data."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Callable

_SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_BOUNDARY_VALIDATORS: list[Callable[[Path, str], None]] = []


def register_boundary_validator(validator: Callable[[Path, str], None]) -> None:
    """Register an optional host-provided path boundary guard (e.g. tenant stamp)."""
    _BOUNDARY_VALIDATORS.append(validator)


def _default_home() -> Path:
    env_home = (os.environ.get("MAHOOSUC_DATA_HOME") or "").strip()
    if env_home:
        return Path(env_home)
    return Path.home() / ".mahoosuc_data"


def assert_within_boundary(resolved: Path, *, label: str = "path") -> None:
    """Run any registered host boundary validators on *resolved*."""
    for validator in _BOUNDARY_VALIDATORS:
        validator(resolved, label)


def resolve_home(home: Path | None = None) -> Path:
    """Resolve the active data home directory."""
    base = Path(home) if home is not None else _default_home()
    return base.expanduser().resolve()


def validate_safe_id(value: str, label: str = "identifier") -> str:
    """Reject empty or traversal-bearing identifiers."""
    cleaned = str(value or "").strip()
    if not cleaned or ".." in cleaned or not _SAFE_SEGMENT_RE.match(cleaned):
        raise ValueError(f"Invalid {label}: {value!r}")
    return cleaned


def resolve_confined_path(
    raw_path: str | Path,
    *,
    allowed_root: Path,
    label: str = "path",
    allow_root: bool = False,
) -> Path:
    """Resolve *raw_path* strictly inside *allowed_root* and the active stamp."""
    text = str(raw_path or "").strip()
    if not text or "\x00" in text:
        raise ValueError(f"Invalid {label}")
    if text.startswith("~"):
        raise PermissionError(f"{label} must remain inside {allowed_root}")

    candidate = Path(text)
    if ".." in candidate.parts:
        raise PermissionError(f"{label} traversal outside {allowed_root} is blocked")

    root = allowed_root.expanduser().resolve()
    raw_joined = (root / candidate) if not candidate.is_absolute() else candidate

    # Reject symlinks whose target escapes allowed_root even if link sits inside root.
    resolved = raw_joined.resolve(strict=False)
    if not resolved.is_relative_to(root):
        raise PermissionError(f"{label} must remain inside {root}")
    if not allow_root and resolved == root:
        raise ValueError(f"{label} must target a child path inside {root}")
    assert_within_boundary(resolved, label=label)
    return resolved


def plugin_dir() -> Path:
    """Return the bundled plugins/customer_data directory."""
    return Path(__file__).resolve().parent


def defaults_dir() -> Path:
    """Return the bundled defaults directory."""
    return plugin_dir() / "defaults"


def customer_data_root(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data`` for the active profile."""
    root = resolve_home(home) / "customer_data"
    assert_within_boundary(root, label="customer_data root")
    return root


def models_dir(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data/models``."""
    return customer_data_root(home) / "models"


def default_model_path(home: Path | None = None) -> Path:
    """Return the canonical active customer data model path."""
    return models_dir(home) / "data_model.v1.yaml"


def staging_dir(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data/staging``."""
    return customer_data_root(home) / "staging"


def snapshots_dir(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data/snapshots``."""
    return customer_data_root(home) / "snapshots"


def compiled_dir(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data/compiled``."""
    return customer_data_root(home) / "compiled"


def tenant_db_path(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/customer_data/tenant.db``."""
    return customer_data_root(home) / "tenant.db"


def capabilities_evidence_path(home: Path | None = None) -> Path:
    """Return ``$HERMES_HOME/capabilities/evidence.jsonl``."""
    return resolve_home(home) / "capabilities" / "evidence.jsonl"
