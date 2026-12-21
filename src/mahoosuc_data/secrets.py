"""Fail-closed secret reference resolver (env: built-in; vault:/custom via extensions)."""

from __future__ import annotations

import os
from typing import Callable

from mahoosuc_data.extensions import EP_SECRET_RESOLVERS, get_registry
from mahoosuc_data.hashing import redact_url_userinfo

VaultResolver = Callable[[str], str]


class SecretResolutionError(PermissionError):
    """Raised when a connector secret_ref is inline, missing, or unresolvable."""


def _resolve_vault_factory() -> VaultResolver | None:
    """Resolve a ``vault:`` callable via the extension registry (or CloserAgent default)."""
    factory = get_registry().get(EP_SECRET_RESOLVERS, "vault")
    if factory is not None:
        return factory() if callable(factory) else None
    try:
        from mahoosuc_data.vault import build_default_vault_resolver

        return build_default_vault_resolver()
    except ImportError:
        return None


def resolve_secret_refs(
    secret_refs: dict[str, str] | None,
    *,
    vault_resolver: VaultResolver | None = None,
) -> dict[str, str]:
    """Resolve ``env:`` and ``vault:`` secret references without storing or logging values."""
    resolved: dict[str, str] = {}
    runtime_vault: VaultResolver | None = vault_resolver
    for key, raw_ref in (secret_refs or {}).items():
        ref = str(raw_ref or "").strip()
        if ref.startswith("env:"):
            var_name = ref[4:].strip()
            if not var_name:
                raise SecretResolutionError(f"Empty env var name in secret_ref for {key!r}")
            val = os.environ.get(var_name, "")
            if not val:
                raise SecretResolutionError(
                    f"Missing environment secret {var_name!r} (referenced by secret_refs.{key})"
                )
            resolved[key] = val
        elif ref.startswith("vault:"):
            vault_path = ref[6:].strip()
            if runtime_vault is None:
                runtime_vault = _resolve_vault_factory()
            if runtime_vault is None:
                raise SecretResolutionError(
                    f"Vault runtime secret resolver unavailable for {key!r} ({ref!r}); "
                    "configure VAULT_ADDR+VAULT_TOKEN or MAHOOSUC_DATA_VAULT_FILE"
                )
            try:
                val = runtime_vault(vault_path)
            except SecretResolutionError:
                raise
            except Exception as exc:
                raise SecretResolutionError(
                    f"Failed resolving vault secret for {key!r} ({vault_path!r}): "
                    f"{redact_url_userinfo(str(exc))}"
                ) from exc
            if not val:
                raise SecretResolutionError(f"Vault returned empty secret for {key!r} ({vault_path!r})")
            resolved[key] = val
        else:
            raise SecretResolutionError(
                f"Inline/unsupported secret value for {key!r}; must start with 'env:' or 'vault:'"
            )
    return resolved
