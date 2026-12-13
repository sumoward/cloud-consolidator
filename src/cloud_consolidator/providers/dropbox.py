from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any
from urllib.parse import urlencode

import httpx

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.models import CloudItem, Hashes, ProviderDescriptor, QuotaInfo
from cloud_consolidator.providers.base import CloudProvider, ProviderError, request_with_backoff

DROPBOX_AUTH_URL = "https://www.dropbox.com/oauth2/authorize"
DROPBOX_TOKEN_URL = "https://api.dropboxapi.com/oauth2/token"
DROPBOX_API_BASE = "https://api.dropboxapi.com/2"
DROPBOX_CONTENT_BASE = "https://content.dropboxapi.com/2"


def _parse_iso(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val.replace("Z", "+00:00"))
    except ValueError:
        return None


class DropboxProvider(CloudProvider):
    """Dropbox provider via Dropbox HTTP API v2."""

    provider_id = "dropbox"
    display_name = "Dropbox"
    description = "Dropbox personal or team storage"
    auth_type = "oauth2"

    def __init__(self, settings: Settings, tokens: TokenStore) -> None:
        self.settings = settings
        self.tokens = tokens

    @property
    def _redirect_uri(self) -> str:
        return f"{self.settings.redirect_base_url}/oauth/callback/dropbox"

    def describe(self) -> ProviderDescriptor:
        tok = self.tokens.get(self.provider_id)
        return ProviderDescriptor(
            id=self.provider_id,
            name=self.display_name,
            description=self.description,
            supports_source=True,
            supports_dest=True,
            auth_type=self.auth_type,
            configured=bool(self.settings.dropbox_client_id),
            connected=bool(tok and tok.get("access_token")),
            account_label=(tok or {}).get("account_label"),
            notes="Set CLOUD_CONSOLIDATOR_DROPBOX_CLIENT_ID in .env to connect.",
        )

    def get_authorize_url(self, state: str, code_challenge: str) -> str:
        if not self.settings.dropbox_client_id:
            raise ProviderError("CLOUD_CONSOLIDATOR_DROPBOX_CLIENT_ID is not configured")
        params = urlencode(
            {
                "client_id": self.settings.dropbox_client_id,
                "redirect_uri": self._redirect_uri,
                "response_type": "code",
                "token_access_type": "offline",
                "state": state,
                "code_challenge": code_challenge,
                "code_challenge_method": "S256",
            }
        )
        return f"{DROPBOX_AUTH_URL}?{params}"

    async def exchange_code(self, code: str, code_verifier: str) -> dict[str, Any]:
        payload: dict[str, str] = {
            "client_id": self.settings.dropbox_client_id,
            "grant_type": "authorization_code",
            "code": code,
            "code_verifier": code_verifier,
            "redirect_uri": self._redirect_uri,
        }
        if self.settings.dropbox_client_secret:
            payload["client_secret"] = self.settings.dropbox_client_secret

        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await request_with_backoff(client, "POST", DROPBOX_TOKEN_URL, data=payload)
            if resp.status_code >= 400:
                raise ProviderError(f"Dropbox token exchange failed: {resp.text}")
            token_data = resp.json()
            account_label = await self._fetch_account_label(client, token_data["access_token"])
            token_data["account_label"] = account_label
            self.tokens.save(self.provider_id, token_data)
            return token_data

    async def _fetch_account_label(self, client: httpx.AsyncClient, access_token: str) -> str:
        resp = await client.post(
            f"{DROPBOX_API_BASE}/users/get_current_account",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        if resp.status_code == 200:
            data = resp.json()
            return data.get("email") or (data.get("name") or {}).get("display_name") or ""
        return ""

    async def _access_token(self, client: httpx.AsyncClient) -> str:
        tok = self.tokens.get(self.provider_id)
        if not tok:
            raise ProviderError("Dropbox is not connected. Authorize in the UI or CLI first.")
        if not self.tokens.is_expired(self.provider_id):
            return str(tok["access_token"])

        refresh_token = tok.get("refresh_token")
        if not refresh_token:
            raise ProviderError("Dropbox token expired and no refresh_token is available.")

        payload: dict[str, str] = {
            "client_id": self.settings.dropbox_client_id,
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
        }
        if self.settings.dropbox_client_secret:
            payload["client_secret"] = self.settings.dropbox_client_secret

        resp = await request_with_backoff(client, "POST", DROPBOX_TOKEN_URL, data=payload)
        if resp.status_code >= 400:
            raise ProviderError(f"Dropbox token refresh failed: {resp.text}")
        new_tok = resp.json()
        new_tok["account_label"] = tok.get("account_label", "")
        new_tok["refresh_token"] = new_tok.get("refresh_token", refresh_token)
        self.tokens.save(self.provider_id, new_tok)
        return str(new_tok["access_token"])

    async def disconnect(self) -> None:
        self.tokens.delete(self.provider_id)

    async def get_quota(self, root_path: str = "/") -> QuotaInfo:
        async with httpx.AsyncClient(timeout=30.0) as client:
            token = await self._access_token(client)
            resp = await request_with_backoff(
                client,
                "POST",
                f"{DROPBOX_API_BASE}/users/get_space_usage",
                headers={"Authorization": f"Bearer {token}"},
            )
            if resp.status_code >= 400:
                raise ProviderError(f"Dropbox quota fetch failed: {resp.text}")
            data = resp.json()
            used = int(data.get("used") or 0)
            allocated = (data.get("allocation") or {}).get("allocated")
            total = int(allocated) if allocated is not None else None
            free = max(0, total - used) if total is not None else None
            return QuotaInfo(
                provider=self.provider_id,
                account_label=(self.tokens.get(self.provider_id) or {}).get("account_label", ""),
                total_bytes=total,
                used_bytes=used,
                free_bytes=free,
            )

    async def list_items(self, root_path: str = "/") -> list[CloudItem]:
        cleaned = "" if root_path.strip("/") == "" else "/" + root_path.strip("/")
        prefix_lower = cleaned.lower()
        items: list[CloudItem] = []

        async with httpx.AsyncClient(timeout=60.0) as client:
            token = await self._access_token(client)
            resp = await request_with_backoff(
                client,
                "POST",
                f"{DROPBOX_API_BASE}/files/list_folder",
                headers={"Authorization": f"Bearer {token}"},
                json={"path": cleaned, "recursive": True, "include_deleted": False},
            )
            if resp.status_code == 409:
                return []
            if resp.status_code >= 400:
                raise ProviderError(f"Dropbox listing failed: {resp.text}")
            payload = resp.json()
            while True:
                for entry in payload.get("entries", []):
                    tag = entry.get(".tag")
                    path_display = entry.get("path_display") or ""
                    if path_display.lower() == prefix_lower:
                        continue
                    rel = (
                        path_display[len(cleaned) :].lstrip("/")
                        if cleaned
                        else path_display.lstrip("/")
                    )
                    if not rel:
                        continue
                    if tag == "folder":
                        items.append(
                            CloudItem(
                                id=entry["id"],
                                name=entry["name"],
                                relative_path=rel,
                                is_folder=True,
                            )
                        )
                    elif tag == "file":
                        items.append(
                            CloudItem(
                                id=entry["id"],
                                name=entry["name"],
                                relative_path=rel,
                                is_folder=False,
                                size=int(entry.get("size") or 0),
                                modified_at=_parse_iso(
                                    entry.get("client_modified") or entry.get("server_modified")
                                ),
                                hashes=Hashes(dropbox_content_hash=entry.get("content_hash")),
                            )
                        )
                if not payload.get("has_more"):
                    break
                token = await self._access_token(client)
                resp = await request_with_backoff(
                    client,
                    "POST",
                    f"{DROPBOX_API_BASE}/files/list_folder/continue",
                    headers={"Authorization": f"Bearer {token}"},
                    json={"cursor": payload["cursor"]},
                )
                if resp.status_code >= 400:
                    raise ProviderError(f"Dropbox list continue failed: {resp.text}")
                payload = resp.json()
        return items

    async def stream_download(
        self,
        item: CloudItem,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, read=300.0)) as client:
            token = await self._access_token(client)
            headers = {
                "Authorization": f"Bearer {token}",
                "Dropbox-API-Arg": json.dumps({"path": item.id}),
            }
            async with client.stream(
                "POST", f"{DROPBOX_CONTENT_BASE}/files/download", headers=headers
            ) as resp:
                if resp.status_code >= 400:
                    body = await resp.aread()
                    raise ProviderError(
                        f"Dropbox download failed ({resp.status_code}): {body.decode(errors='ignore')}"
                    )
                async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                    if chunk:
                        yield chunk

    async def ensure_folder(self, root_path: str, relative_folder_path: str) -> str:
        full_rel = "/".join(p for p in (root_path.strip("/"), relative_folder_path.strip("/")) if p)
        if not full_rel:
            return "/"
        target = f"/{full_rel}"
        async with httpx.AsyncClient(timeout=30.0) as client:
            token = await self._access_token(client)
            resp = await request_with_backoff(
                client,
                "POST",
                f"{DROPBOX_API_BASE}/files/create_folder_v2",
                headers={"Authorization": f"Bearer {token}"},
                json={"path": target, "autorename": False},
            )
            if resp.status_code not in (200, 409):
                raise ProviderError(f"Dropbox folder creation failed: {resp.text}")
        return target

    async def upload_stream(
        self,
        *,
        dest_root: str,
        target_relative_path: str,
        parent_folder_id: str | None,
        source_item: CloudItem,
        chunks: AsyncIterator[bytes],
    ) -> str:
        full_rel = "/".join(p for p in (dest_root.strip("/"), target_relative_path.strip("/")) if p)
        target = f"/{full_rel}"
        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, read=300.0)) as client:
            token = await self._access_token(client)
            start_resp = await request_with_backoff(
                client,
                "POST",
                f"{DROPBOX_CONTENT_BASE}/files/upload_session/start",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Dropbox-API-Arg": json.dumps({"close": False}),
                    "Content-Type": "application/octet-stream",
                },
                content=b"",
            )
            if start_resp.status_code >= 400:
                raise ProviderError(f"Dropbox upload session start failed: {start_resp.text}")
            session_id = start_resp.json()["session_id"]

            offset = 0
            async for chunk in chunks:
                append_resp = await request_with_backoff(
                    client,
                    "POST",
                    f"{DROPBOX_CONTENT_BASE}/files/upload_session/append_v2",
                    headers={
                        "Authorization": f"Bearer {token}",
                        "Dropbox-API-Arg": json.dumps(
                            {"cursor": {"session_id": session_id, "offset": offset}, "close": False}
                        ),
                        "Content-Type": "application/octet-stream",
                    },
                    content=chunk,
                )
                if append_resp.status_code >= 400:
                    raise ProviderError(f"Dropbox upload append failed: {append_resp.text}")
                offset += len(chunk)

            commit: dict[str, Any] = {"path": target, "mode": "add", "autorename": True}
            if source_item.modified_at:
                commit["client_modified"] = source_item.modified_at.strftime("%Y-%m-%dT%H:%M:%SZ")

            finish_resp = await request_with_backoff(
                client,
                "POST",
                f"{DROPBOX_CONTENT_BASE}/files/upload_session/finish",
                headers={
                    "Authorization": f"Bearer {token}",
                    "Dropbox-API-Arg": json.dumps(
                        {"cursor": {"session_id": session_id, "offset": offset}, "commit": commit}
                    ),
                    "Content-Type": "application/octet-stream",
                },
                content=b"",
            )
            if finish_resp.status_code >= 400:
                raise ProviderError(f"Dropbox upload finish failed: {finish_resp.text}")
            return str(finish_resp.json().get("id", target))
