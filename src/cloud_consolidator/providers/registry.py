from __future__ import annotations

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.models import ProviderDescriptor
from cloud_consolidator.providers.base import CloudProvider, ProviderError
from cloud_consolidator.providers.dropbox import DropboxProvider
from cloud_consolidator.providers.gdrive import GoogleDriveProvider
from cloud_consolidator.providers.local import LocalProvider
from cloud_consolidator.providers.onedrive import OneDriveProvider


class ProviderRegistry:
    """Discovers and instantiates supported cloud storage providers."""

    def __init__(self, settings: Settings, tokens: TokenStore) -> None:
        self.settings = settings
        self.tokens = tokens
        self._providers: dict[str, CloudProvider] = {
            "onedrive": OneDriveProvider(settings, tokens),
            "gdrive": GoogleDriveProvider(settings, tokens),
            "dropbox": DropboxProvider(settings, tokens),
            "local": LocalProvider(),
        }

    def get(self, provider_id: str) -> CloudProvider:
        key = provider_id.strip().lower()
        if key not in self._providers:
            available = ", ".join(sorted(self._providers))
            raise ProviderError(f"Unknown provider '{provider_id}'. Available: {available}")
        return self._providers[key]

    def list_descriptors(self) -> list[ProviderDescriptor]:
        return [p.describe() for p in self._providers.values()]
