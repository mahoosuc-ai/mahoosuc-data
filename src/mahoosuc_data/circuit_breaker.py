"""Non-retryable auth failure classifier and polling circuit breaker."""

from __future__ import annotations

from typing import Any


class ConnectorAuthError(PermissionError):
    """Raised on 401/403/revoked credentials; halts polling immediately."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int = 401,
        secret_ref: str = "",
        remediation: str = "",
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.secret_ref = secret_ref
        self.remediation = remediation or (
            f"Rotate/re-authorize credential {secret_ref!r} and call resume_job()."
            if secret_ref
            else "Verify connector credentials and call resume_job()."
        )


class ConnectorTransientError(RuntimeError):
    """Raised on transient upstream errors (429/5xx/network timeout); safe to DLQ/retry."""

    def __init__(self, message: str, *, status_code: int = 503) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retryable = True


def classify_http_error(status_code: int, message: str, *, secret_ref: str = "") -> Exception:
    """Classify an HTTP error into non-retryable auth failure vs transient error."""
    if status_code in (401, 403):
        return ConnectorAuthError(
            f"HTTP {status_code}: {message}",
            status_code=status_code,
            secret_ref=secret_ref,
        )
    return ConnectorTransientError(f"HTTP {status_code}: {message}", status_code=status_code)


def should_halt_polling(health_row: dict[str, Any] | None) -> tuple[bool, str]:
    """Return (True, reason) when connector state must halt polling until human action."""
    if not health_row:
        return False, ""
    state = str(health_row.get("state") or "")
    if state in ("auth_failed", "schema_drift_paused", "paused"):
        reason = str(health_row.get("blind_spot_reason") or health_row.get("remediation_hint") or state)
        return True, reason
    return False, ""
