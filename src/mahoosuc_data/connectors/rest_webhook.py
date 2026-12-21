"""REST/Webhook Wave 1 DataConnector with secret_refs, circuit-breaker errors, and HMAC verify."""

from __future__ import annotations

import hashlib
import hmac
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

from mahoosuc_data import profiler
from mahoosuc_data.circuit_breaker import (
    ConnectorAuthError,
    ConnectorTransientError,
    classify_http_error,
)
from mahoosuc_data.connectors.base import DataConnector, PullBatch
from mahoosuc_data.secrets import SecretResolutionError, VaultResolver, resolve_secret_refs

HttpTransport = Callable[[str, str, dict[str, str], dict[str, Any]], tuple[int, Any]]


def _default_transport(
    method: str,
    url: str,
    headers: dict[str, str],
    params: dict[str, Any],
) -> tuple[int, Any]:
    data_bytes: bytes | None = None
    if method.upper() in ("POST", "PUT", "PATCH"):
        data_bytes = json.dumps(params or {}, sort_keys=True).encode("utf-8")
    elif params:
        qs = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None})
        sep = "&" if "?" in url else "?"
        url = f"{url}{sep}{qs}"
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            body = resp.read().decode("utf-8")
            try:
                return resp.status, json.loads(body)
            except json.JSONDecodeError:
                return resp.status, body
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else str(exc)
        return exc.code, body
    except urllib.error.URLError as exc:
        raise ConnectorTransientError(f"Network error contacting {url}: {exc.reason}", status_code=503) from exc


def _extract_dot_path(payload: Any, path: str | None) -> Any:
    if not path:
        return payload
    cur = payload
    for part in path.split("."):
        if isinstance(cur, dict):
            cur = cur.get(part)
        else:
            return None
    return cur


def verify_webhook_hmac(raw_body: bytes, signature_hex: str, secret: str) -> bool:
    """Verify an incoming webhook HMAC-SHA256 signature in constant time."""
    if not raw_body or not signature_hex or not secret:
        return False
    cleaned = signature_hex.strip()
    if cleaned.startswith("sha256="):
        cleaned = cleaned[7:]
    expected = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, cleaned.lower())


class RestWebhookConnector(DataConnector):
    """Pulls JSON records from a REST API using resolved secret_refs and circuit breaking."""

    connector_type = "rest_webhook"

    def __init__(
        self,
        endpoint: str,
        *,
        secret_refs: dict[str, str] | None = None,
        auth_header: str = "Authorization",
        auth_scheme: str = "Bearer",
        records_path: str | None = "records",
        next_cursor_path: str | None = "next_cursor",
        cursor_param: str = "cursor",
        limit_param: str = "limit",
        full_sweep_when_no_cursor: bool = False,
        transport: HttpTransport | None = None,
        vault_resolver: VaultResolver | None = None,
    ) -> None:
        self.endpoint = endpoint
        self.secret_refs = secret_refs or {}
        self.auth_header = auth_header
        self.auth_scheme = auth_scheme
        self.records_path = records_path
        self.next_cursor_path = next_cursor_path
        self.cursor_param = cursor_param
        self.limit_param = limit_param
        self.full_sweep_when_no_cursor = full_sweep_when_no_cursor
        self._transport = transport or _default_transport
        self._vault_resolver = vault_resolver

    def _primary_secret_ref(self) -> str:
        for v in self.secret_refs.values():
            return str(v)
        return ""

    def _build_headers(self) -> dict[str, str]:
        try:
            secrets = resolve_secret_refs(self.secret_refs, vault_resolver=self._vault_resolver)
        except SecretResolutionError as exc:
            raise ConnectorAuthError(
                str(exc),
                status_code=401,
                secret_ref=self._primary_secret_ref(),
            ) from exc
        headers: dict[str, str] = {"Accept": "application/json"}
        token = secrets.get("api_token") or secrets.get("bearer_token") or next(iter(secrets.values()), "")
        if token:
            headers[self.auth_header] = f"{self.auth_scheme} {token}".strip()
        return headers

    def auth_status(self) -> dict[str, Any]:
        self._build_headers()
        return {"ok": True, "endpoint": self.endpoint, "secret_keys": sorted(self.secret_refs.keys())}

    def health(self) -> dict[str, Any]:
        return {"ok": True, "connector_type": self.connector_type, "endpoint": self.endpoint}

    def _request(self, params: dict[str, Any]) -> Any:
        headers = self._build_headers()
        status, body = self._transport("GET", self.endpoint, headers, params)
        if status >= 400:
            raise classify_http_error(
                status,
                str(body)[:240],
                secret_ref=self._primary_secret_ref(),
            )
        if isinstance(body, str):
            try:
                return json.loads(body)
            except json.JSONDecodeError as exc:
                raise ConnectorTransientError(f"Non-JSON response from {self.endpoint}") from exc
        return body

    def _infer_schema_from_rows(self, rows: list[dict[str, Any]]) -> dict[str, str]:
        if not rows:
            return {}
        headers = list(dict.fromkeys(k for r in rows for k in r.keys()))
        schema: dict[str, str] = {}
        for h in headers:
            non_null = [str(r.get(h)).strip() for r in rows[:200] if r.get(h) not in (None, "")]
            schema[h] = profiler._infer_column_type(non_null)
        return schema

    def discover_schema(self) -> dict[str, str]:
        payload = self._request({self.limit_param: 5})
        rows = _extract_dot_path(payload, self.records_path)
        if not isinstance(rows, list):
            return {}
        dict_rows = [dict(r) for r in rows if isinstance(r, dict)]
        return self._infer_schema_from_rows(dict_rows)

    def pull_incremental(self, cursor: str | None, limit: int = 1000) -> PullBatch:
        params: dict[str, Any] = {self.limit_param: int(limit)}
        if cursor is not None:
            params[self.cursor_param] = cursor
        payload = self._request(params)
        raw_rows = _extract_dot_path(payload, self.records_path)
        if raw_rows is None:
            raw_rows = []
        if not isinstance(raw_rows, list):
            raise ConnectorTransientError(f"Expected list at {self.records_path!r}")
        rows = [dict(r) for r in raw_rows if isinstance(r, dict)]
        next_cursor = _extract_dot_path(payload, self.next_cursor_path) if self.next_cursor_path else None
        return PullBatch(
            rows=rows[:limit],
            next_cursor=str(next_cursor) if next_cursor is not None else None,
            discovered_schema=self._infer_schema_from_rows(rows),
            is_full_sweep=(self.full_sweep_when_no_cursor and cursor is None and next_cursor is None),
            source_ref=self.endpoint,
        )

    def execute_push(
        self,
        approved_batch: list[dict[str, Any]],
        idempotency_key: str,
    ) -> dict[str, Any]:
        """Push an approved outbound record batch with Idempotency-Key header."""
        headers = self._build_headers()
        headers["Content-Type"] = "application/json"
        headers["Idempotency-Key"] = str(idempotency_key)
        status, body = self._transport(
            "POST",
            self.endpoint,
            headers,
            {"records": approved_batch},
        )
        if status >= 400:
            raise classify_http_error(
                status,
                str(body)[:240],
                secret_ref=self._primary_secret_ref(),
            )
        return {
            "ok": True,
            "status_code": status,
            "idempotency_key": idempotency_key,
            "record_count": len(approved_batch),
            "response": body,
        }
