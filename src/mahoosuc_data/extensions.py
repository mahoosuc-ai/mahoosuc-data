"""Open-Core extension protocols and ``importlib.metadata.entry_points`` registry.

Defines the five stable extension seams separating the Apache-2.0 OSS core
(``mahoosuc-data``) from closed commercial / managed plugins (e.g. Postgres
Silo-Stamp, HashiCorp Vault KMS, PHI/BAA & ``tools/autonomy`` gates, and
Wave-2 SaaS connectors):

  - ``mahoosuc_data.backends``
  - ``mahoosuc_data.connectors``
  - ``mahoosuc_data.secret_resolvers``
  - ``mahoosuc_data.approval_gates``
  - ``mahoosuc_data.policy_gates``

Every lookup fails closed with :class:`CommercialCapabilityRequiredError` when
a requested commercial capability is not installed.
"""

from __future__ import annotations

from importlib import metadata as importlib_metadata
from typing import Any, Callable, Protocol, runtime_checkable

EP_BACKENDS = "mahoosuc_data.backends"
EP_CONNECTORS = "mahoosuc_data.connectors"
EP_SECRET_RESOLVERS = "mahoosuc_data.secret_resolvers"
EP_APPROVAL_GATES = "mahoosuc_data.approval_gates"
EP_POLICY_GATES = "mahoosuc_data.policy_gates"

ALL_ENTRY_POINT_GROUPS: tuple[str, ...] = (
    EP_BACKENDS,
    EP_CONNECTORS,
    EP_SECRET_RESOLVERS,
    EP_APPROVAL_GATES,
    EP_POLICY_GATES,
)

COMMERCIAL_UPGRADE_HINT = (
    "Install the commercial provider plugin or run on Managed Agent Mahoo "
    "(https://mahoosuc.ai/start?utm_source=mahoosuc-data&utm_medium=cli&utm_campaign=open-core-gate)."
)


class CommercialCapabilityRequiredError(PermissionError):
    """Raised fail-closed when a requested commercial extension is not installed."""


@runtime_checkable
class SecretResolverProtocol(Protocol):
    """Resolves a secret path (e.g. ``vault:secret/data/app#key``) to its value."""

    def __call__(self, secret_path: str) -> str: ...


@runtime_checkable
class PolicyGateProtocol(Protocol):
    """Enforces a data-classification or compliance policy gate on a model."""

    def enforce(self, model_doc: dict[str, Any], **kwargs: Any) -> None: ...


@runtime_checkable
class ApprovalGateProtocol(Protocol):
    """Verifies a hash-bound human approval before executing a mutating action."""

    def verify(
        self,
        *,
        action: str,
        plan_hash: str,
        actor: str,
        approval_id: str,
        **kwargs: Any,
    ) -> dict[str, Any]: ...


@runtime_checkable
class DataBackendProtocol(Protocol):
    """Tenant storage backend (SQLite in OSS core; Postgres Silo-Stamp in commercial)."""

    backend_name: str

    def apply_statements(self, statements: list[str]) -> None: ...


def _load_entry_points(group: str) -> dict[str, Any]:
    """Discover installed Python ``entry_points`` for *group*."""
    discovered: dict[str, Any] = {}
    try:
        eps = importlib_metadata.entry_points(group=group)
    except TypeError:
        eps = importlib_metadata.entry_points().get(group, ())
    for ep in eps:
        discovered[ep.name] = ep
    return discovered


class ExtensionRegistry:
    """In-process + ``entry_points`` registry for the five open-core seams."""

    def __init__(self, *, discover_entry_points: bool = True) -> None:
        self._discover_entry_points = discover_entry_points
        self._providers: dict[str, dict[str, Any]] = {g: {} for g in ALL_ENTRY_POINT_GROUPS}

    def register(self, group: str, name: str, provider: Any) -> None:
        if group not in self._providers:
            raise ValueError(f"Unknown extension group: {group!r}")
        cleaned = str(name or "").strip()
        if not cleaned:
            raise ValueError("Extension name must be non-empty")
        self._providers[group][cleaned] = provider

    def unregister(self, group: str, name: str) -> None:
        if group in self._providers:
            self._providers[group].pop(str(name or "").strip(), None)

    def available(self, group: str) -> list[str]:
        if group not in self._providers:
            raise ValueError(f"Unknown extension group: {group!r}")
        names = set(self._providers[group].keys())
        if self._discover_entry_points:
            names.update(_load_entry_points(group).keys())
        return sorted(names)

    def get(self, group: str, name: str) -> Any | None:
        if group not in self._providers:
            raise ValueError(f"Unknown extension group: {group!r}")
        cleaned = str(name or "").strip()
        if cleaned in self._providers[group]:
            return self._providers[group][cleaned]
        if self._discover_entry_points:
            eps = _load_entry_points(group)
            if cleaned in eps:
                loaded = eps[cleaned].load()
                self._providers[group][cleaned] = loaded
                return loaded
        return None

    def require(self, group: str, name: str, *, capability_label: str | None = None) -> Any:
        provider = self.get(group, name)
        if provider is None:
            label = capability_label or f"{group}:{name}"
            raise CommercialCapabilityRequiredError(
                f"Capability {label!r} is not installed in this runtime. {COMMERCIAL_UPGRADE_HINT}"
            )
        return provider


_DEFAULT_REGISTRY = ExtensionRegistry(discover_entry_points=True)


def get_registry() -> ExtensionRegistry:
    """Return the process-wide open-core extension registry."""
    return _DEFAULT_REGISTRY


def register_secret_resolver(scheme: str, factory: Callable[[], SecretResolverProtocol | None]) -> None:
    _DEFAULT_REGISTRY.register(EP_SECRET_RESOLVERS, scheme, factory)


def register_connector(connector_type: str, connector_cls: type) -> None:
    _DEFAULT_REGISTRY.register(EP_CONNECTORS, connector_type, connector_cls)


def register_backend(name: str, backend_factory: Any) -> None:
    _DEFAULT_REGISTRY.register(EP_BACKENDS, name, backend_factory)


def register_approval_gate(name: str, gate: Any) -> None:
    _DEFAULT_REGISTRY.register(EP_APPROVAL_GATES, name, gate)


def register_policy_gate(name: str, gate: Any) -> None:
    _DEFAULT_REGISTRY.register(EP_POLICY_GATES, name, gate)
