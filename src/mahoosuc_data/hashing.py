"""Pure deterministic hashing and URL redaction helpers (zero external deps)."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any

_URL_USERINFO_RE = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/@\s]+)@")


def compute_plan_hash(payload: Any) -> str:
    """Return canonical SHA-256 hex digest binding a plan to its human approval."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def redact_url_userinfo(text: str) -> str:
    """Mask ``scheme://user:pass@host`` credentials in error messages or logs."""
    return _URL_USERINFO_RE.sub(r"\1***@", str(text or ""))
