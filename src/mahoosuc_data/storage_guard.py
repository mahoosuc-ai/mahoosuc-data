"""Fail-closed disk space & mountpoint guard for customer_data sync operations."""

from __future__ import annotations

import os
import shutil
from pathlib import Path
from typing import Any


class StorageGuardError(RuntimeError):
    """Raised when customer_data storage is unmounted, RAM-backed, or low on free disk."""

    def __init__(self, message: str, *, reason: str, target: Path) -> None:
        super().__init__(message)
        self.reason = reason
        self.target = target


def check_storage_ready(
    target_dir: str | Path,
    *,
    min_free_gb: float = 0.25,
    require_mountpoint: str | Path | None = None,
) -> dict[str, Any]:
    """Fail closed if *target_dir* sits on an unmounted /mnt/wsl tmpfs or low-space disk."""
    target = Path(target_dir).expanduser()
    probe = target if target.exists() else target.parent
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent

    abs_target = Path(os.path.abspath(str(target)))
    if str(abs_target).startswith("/mnt/wsl") or str(abs_target).startswith("/mnt/aidev"):
        root_dev = os.stat("/").st_dev
        mount_root = Path("/mnt/wsl") if str(abs_target).startswith("/mnt/wsl") else Path("/mnt/aidev")
        if not os.path.ismount(mount_root) or os.stat(mount_root).st_dev == root_dev:
            raise StorageGuardError(
                f"Protected storage root {mount_root} is not mounted (refusing tmpfs/root fallback)",
                reason="unmounted_storage",
                target=abs_target,
            )

    req_mp = require_mountpoint or (os.environ.get("HERMES_CUSTOMER_DATA_REQUIRE_MOUNTPOINT") or "").strip() or None
    if req_mp is not None:
        mp = Path(req_mp).expanduser()
        if not mp.exists() or not os.path.ismount(mp) or os.stat(mp).st_dev == os.stat("/").st_dev:
            raise StorageGuardError(
                f"Required mountpoint {mp} is not mounted",
                reason="missing_mountpoint",
                target=abs_target,
            )

    usage = shutil.disk_usage(probe)
    free_gb = usage.free / (1024 ** 3)
    if free_gb < float(min_free_gb):
        raise StorageGuardError(
            f"Insufficient free disk at {probe}: {free_gb:.3f} GiB < {min_free_gb:.3f} GiB",
            reason="low_disk_space",
            target=abs_target,
        )

    return {
        "ok": True,
        "target": str(abs_target),
        "free_gb": round(free_gb, 4),
    }
