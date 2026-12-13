from __future__ import annotations

import asyncio
import base64
import hashlib
import secrets
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from typing import Any

import httpx

from cloud_consolidator.models import CloudItem, ProviderDescriptor, QuotaInfo


class ProviderError(Exception):
    """Base error raised by cloud storage providers."""


class RateLimitError(ProviderError):
    """Raised when a provider throttles requests."""

    def __init__(self, message: str, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


def generate_pkce_pair() -> tuple[str, str]:
    """Generate an OAuth2 PKCE (code_verifier, code_challenge) pair."""
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


async def request_with_backoff(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    max_retries: int = 6,
    base_delay: float = 1.0,
    **kwargs: Any,
) -> httpx.Response:
    """Execute an HTTP request with exponential backoff and Retry-After handling."""
    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        try:
            response = await client.request(method, url, **kwargs)
            if response.status_code in (429, 500, 502, 503, 504):
                if attempt == max_retries:
                    if response.status_code == 429:
                        raise RateLimitError(
                            f"Rate limited by {url} after {max_retries} retries",
                            retry_after=_parse_retry_after(response),
                        )
                    response.raise_for_status()
                delay = _parse_retry_after(response) or min(60.0, base_delay * (2**attempt))
                await asyncio.sleep(delay)
                continue
            return response
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            if attempt == max_retries:
                raise ProviderError(f"Network error calling {url}: {exc}") from exc
            await asyncio.sleep(min(60.0, base_delay * (2**attempt)))

    raise ProviderError(f"Request failed for {url}: {last_exc}")


def _parse_retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("Retry-After")
    if not raw:
        return None
    try:
        return max(0.5, float(raw))
    except ValueError:
        return None


class CloudProvider(ABC):
    """Pluggable storage provider contract.

    Source operations are strictly read-only: providers intentionally expose no delete
    or move methods so migration jobs can never erase source data.
    """

    provider_id: str
    display_name: str
    description: str
    auth_type: str = "oauth2"
    daily_upload_limit_bytes: int | None = None

    @abstractmethod
    def describe(self) -> ProviderDescriptor:
        """Return UI/CLI metadata and current connection status."""

    def get_authorize_url(self, state: str, code_challenge: str) -> str:
        raise NotImplementedError(f"{self.provider_id} does not use OAuth2")

    async def exchange_code(self, code: str, code_verifier: str) -> dict[str, Any]:
        raise NotImplementedError(f"{self.provider_id} does not use OAuth2")

    async def disconnect(self) -> None:
        return None

    @abstractmethod
    async def get_quota(self, root_path: str = "/") -> QuotaInfo:
        """Return storage capacity / free space for the connected account."""

    @abstractmethod
    async def list_items(self, root_path: str = "/") -> list[CloudItem]:
        """Recursively list folders and files under root_path."""

    @abstractmethod
    async def stream_download(
        self,
        item: CloudItem,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        """Yield raw file bytes in chunks without buffering the whole file."""
        if False:
            yield b""

    @abstractmethod
    async def ensure_folder(self, root_path: str, relative_folder_path: str) -> str:
        """Ensure destination folder path exists and return its provider folder ID."""

    @abstractmethod
    async def upload_stream(
        self,
        *,
        dest_root: str,
        target_relative_path: str,
        parent_folder_id: str | None,
        source_item: CloudItem,
        chunks: AsyncIterator[bytes],
    ) -> str:
        """Upload a file from an async byte stream and return its destination item ID."""
