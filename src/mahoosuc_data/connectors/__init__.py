"""OSS core DataConnector registry + ``mahoosuc_data.connectors`` entry_points discovery."""

from __future__ import annotations

from mahoosuc_data.connectors.base import DataConnector, PullBatch
from mahoosuc_data.connectors.file_drop import FileDropConnector
from mahoosuc_data.connectors.readonly_sql import ReadOnlySQLConnector
from mahoosuc_data.connectors.rest_webhook import RestWebhookConnector, verify_webhook_hmac
from mahoosuc_data.extensions import (
    EP_CONNECTORS,
    get_registry,
    register_connector,
)

OSS_CONNECTOR_REGISTRY: dict[str, type[DataConnector]] = {
    "file_drop": FileDropConnector,
    "readonly_sql": ReadOnlySQLConnector,
    "rest_webhook": RestWebhookConnector,
}

CONNECTOR_REGISTRY: dict[str, type[DataConnector]] = dict(OSS_CONNECTOR_REGISTRY)

for _ctype, _ccls in OSS_CONNECTOR_REGISTRY.items():
    register_connector(_ctype, _ccls)


def get_connector_class(connector_type: str) -> type[DataConnector]:
    """Resolve a connector class via the extension registry or fail closed."""
    return get_registry().require(
        EP_CONNECTORS,
        connector_type,
        capability_label=f"connector:{connector_type}",
    )


__all__ = [
    "CONNECTOR_REGISTRY",
    "DataConnector",
    "FileDropConnector",
    "OSS_CONNECTOR_REGISTRY",
    "PullBatch",
    "ReadOnlySQLConnector",
    "RestWebhookConnector",
    "get_connector_class",
    "verify_webhook_hmac",
]
