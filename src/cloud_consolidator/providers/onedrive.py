from __future__ import annotations

from collections.abc import AsyncIterator
from datetime import datetime
from typing import Any
from urllib.parse import quote, urlencode

import httpx

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.models import (
    CloudItem,
    Hashes,
    PhotoMetadata,
    ProviderDescriptor,
    QuotaInfo,
)
from cloud_consolidator.providers.base import CloudProvider, ProviderError, request_with_backoff

GRAPH_BASE = "https://graph.microsoft.com/v1.0"
ONEDRIVE_SCOPES = "offline_access Files.Read Files.ReadWrite User.Read"


def _parse_iso(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val.replace("Z", "+00:00"))
    except ValueError:
        return None


class OneDriveProvider(CloudProvider):
    """Microsoft OneDrive provider via Microsoft Graph API v1.0."""

    provider_id = "onedrive"
    display_name = "Microsoft OneDrive"
    description = "Personal or Microsoft 365 OneDrive (also covers Samsung Gallery OneDrive sync)"
    auth_type = "oauth2"

    def __init__(self, settings: Settings, tokens: TokenStore) -> None:
        self.settings = settings
        self.tokens = tokens

    @property
    def _auth_base(self) -> str:
        return f"https://login.microsoftonline.com/{self.settings.onedrive_tenant_id}/oauth2/v2.0"

    @property
    def _redirect_uri(self) -> str:
        return f"{self.settings.redirect_base_url}/oauth/callback/onedrive"

    def describe(self) -> ProviderDescriptor:
        tok = self.tokens.get(self.provider_id)
        return ProviderDescriptor(
            id=self.provider_id,
            name=self.display_name,
            description=self.description,
            supports_source=True,
            supports_dest=True,
            auth_type=self.auth_type,
            configured=bool(self.settings.onedrive_client_id),
            connected=bool(tok and tok.get("access_token")),
            account_label=(tok or {}).get("account_label"),
            notes="Set CLOUD_CONSOLIDATOR_ONEDRIVE_CLIENT_ID in .env to connect.",
        )

    def get_authorize_url(self, state: str, code_challenge: str) -> str:
        if not self.settings.onedrive_client_id:
            raise ProviderError("CLOUD_CONSOLIDATOR_ONEDRIVE_CLIENT_ID is not configured")
        params = urlencode(
            {
                "client_id": self.settings.onedrive_client_id,
                "response_type": "code",
                "redirect_uri": self._redirect_uri,
                "response_mode": "query",
                "scope": ONEDRIVE_SCOPES,
                "state": state,
                "code_challenge": code_challenge,
                "code_challenge_method": "S256",
            }
        )
        return f"{self._auth_base}/authorize?{params}"

    async def exchange_code(self, code: str, code_verifier: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await request_with_backoff(
                client,
                "POST",
                f"{self._auth_base}/token",
                data={
                    "client_id": self.settings.onedrive_client_id,
                    "grant_type": "authorization_code",
                    "code": code,
                    "redirect_uri": self._redirect_uri,
                    "code_verifier": code_verifier,
                    "scope": ONEDRIVE_SCOPES,
                },
            )
            if resp.status_code >= 400:
                raise ProviderError(f"OneDrive token exchange failed: {resp.text}")
            token_data = resp.json()
            account_label = await self._fetch_account_label(client, token_data["access_token"])
            token_data["account_label"] = account_label
            self.tokens.save(self.provider_id, token_data)
            return token_data

    async def _fetch_account_label(self, client: httpx.AsyncClient, access_token: str) -> str:
        resp = await client.get(
            f"{GRAPH_BASE}/me",
            headers={"Authorization": f"Bearer {access_token}"},
        )
        if resp.status_code == 200:
            data = resp.json()
            return (
                data.get("userPrincipalName") or data.get("mail") or data.get("displayName") or ""
            )
        return ""

    async def _access_token(self, client: httpx.AsyncClient) -> str:
        tok = self.tokens.get(self.provider_id)
        if not tok:
            raise ProviderError("OneDrive is not connected. Authorize in the UI or CLI first.")
        if not self.tokens.is_expired(self.provider_id):
            return str(tok["access_token"])

        refresh_token = tok.get("refresh_token")
        if not refresh_token:
            raise ProviderError("OneDrive token expired and no refresh_token is available.")

        resp = await request_with_backoff(
            client,
            "POST",
            f"{self._auth_base}/token",
            data={
                "client_id": self.settings.onedrive_client_id,
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "scope": ONEDRIVE_SCOPES,
            },
        )
        if resp.status_code >= 400:
            raise ProviderError(f"OneDrive token refresh failed: {resp.text}")
        new_tok = resp.json()
        new_tok["account_label"] = tok.get("account_label", "")
        if "refresh_token" not in new_tok:
            new_tok["refresh_token"] = refresh_token
        self.tokens.save(self.provider_id, new_tok)
        return str(new_tok["access_token"])

    async def disconnect(self) -> None:
        self.tokens.delete(self.provider_id)

    async def get_quota(self, root_path: str = "/") -> QuotaInfo:
        async with httpx.AsyncClient(timeout=30.0) as client:
            token = await self._access_token(client)
            resp = await request_with_backoff(
                client,
                "GET",
                f"{GRAPH_BASE}/me/drive",
                headers={"Authorization": f"Bearer {token}"},
            )
            if resp.status_code >= 400:
                raise ProviderError(f"Failed to fetch OneDrive quota: {resp.text}")
            data = resp.json()
            quota = data.get("quota") or {}
            owner = ((data.get("owner") or {}).get("user") or {}).get("displayName", "")
            return QuotaInfo(
                provider=self.provider_id,
                account_label=owner
                or (self.tokens.get(self.provider_id) or {}).get("account_label", ""),
                total_bytes=quota.get("total"),
                used_bytes=quota.get("used"),
                free_bytes=quota.get("remaining"),
            )

    def _children_url(self, root_path: str) -> str:
        cleaned = root_path.strip("/")
        if not cleaned:
            return f"{GRAPH_BASE}/me/drive/root/children"
        encoded = quote(cleaned, safe="/")
        return f"{GRAPH_BASE}/me/drive/root:/{encoded}:/children"

    async def list_items(self, root_path: str = "/") -> list[CloudItem]:
        items: list[CloudItem] = []
        async with httpx.AsyncClient(timeout=60.0) as client:
            queue: list[tuple[str, str]] = [(self._children_url(root_path), "")]
            while queue:
                url, prefix = queue.pop(0)
                next_url: str | None = url
                while next_url:
                    token = await self._access_token(client)
                    resp = await request_with_backoff(
                        client,
                        "GET",
                        next_url,
                        headers={"Authorization": f"Bearer {token}"},
                        params={"$top": 200}
                        if "$top=" not in next_url and "skiptoken" not in next_url
                        else None,
                    )
                    if resp.status_code == 404:
                        return items
                    if resp.status_code >= 400:
                        raise ProviderError(f"OneDrive listing failed: {resp.text}")
                    payload = resp.json()
                    for entry in payload.get("value", []):
                        name = entry["name"]
                        rel_path = f"{prefix}/{name}" if prefix else name
                        if "package" in entry:
                            pkg_type = (entry.get("package") or {}).get("type", "package")
                            items.append(
                                CloudItem(
                                    id=entry["id"],
                                    name=name,
                                    relative_path=rel_path,
                                    is_folder=False,
                                    size=int(entry.get("size") or 0),
                                    skippable_reason=f"Special OneDrive package ({pkg_type}) cannot be exported as a raw file",
                                )
                            )
                            continue

                        if "folder" in entry:
                            items.append(
                                CloudItem(
                                    id=entry["id"],
                                    name=name,
                                    relative_path=rel_path,
                                    is_folder=True,
                                    size=0,
                                    created_at=_parse_iso(entry.get("createdDateTime")),
                                    modified_at=_parse_iso(entry.get("lastModifiedDateTime")),
                                )
                            )
                            queue.append(
                                (f"{GRAPH_BASE}/me/drive/items/{entry['id']}/children", rel_path)
                            )
                            continue

                        file_info = entry.get("file") or {}
                        raw_hashes = file_info.get("hashes") or {}
                        photo_info = entry.get("photo") or {}
                        image_info = entry.get("image") or {}
                        photo_meta = None
                        if photo_info or image_info:
                            photo_meta = PhotoMetadata(
                                taken_at=_parse_iso(photo_info.get("takenDateTime")),
                                width=image_info.get("width"),
                                height=image_info.get("height"),
                                camera_model=photo_info.get("cameraModel"),
                            )

                        items.append(
                            CloudItem(
                                id=entry["id"],
                                name=name,
                                relative_path=rel_path,
                                is_folder=False,
                                size=int(entry.get("size") or 0),
                                mime_type=file_info.get("mimeType"),
                                created_at=_parse_iso(entry.get("createdDateTime")),
                                modified_at=_parse_iso(entry.get("lastModifiedDateTime")),
                                hashes=Hashes(
                                    sha256=raw_hashes.get("sha256Hash"),
                                    sha1=raw_hashes.get("sha1Hash"),
                                    quick_xor=raw_hashes.get("quickXorHash"),
                                ),
                                photo=photo_meta,
                            )
                        )
                    next_url = payload.get("@odata.nextLink")
        return items

    async def stream_download(
        self,
        item: CloudItem,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(120.0, read=300.0), follow_redirects=True
        ) as client:
            token = await self._access_token(client)
            url = f"{GRAPH_BASE}/me/drive/items/{item.id}/content"
            async with client.stream(
                "GET", url, headers={"Authorization": f"Bearer {token}"}
            ) as resp:
                if resp.status_code >= 400:
                    body = await resp.aread()
                    raise ProviderError(
                        f"OneDrive download failed ({resp.status_code}): {body.decode(errors='ignore')}"
                    )
                async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                    if chunk:
                        yield chunk

    async def ensure_folder(self, root_path: str, relative_folder_path: str) -> str:
        full_rel = "/".join(p for p in (root_path.strip("/"), relative_folder_path.strip("/")) if p)
        if not full_rel:
            return "root"
        async with httpx.AsyncClient(timeout=30.0) as client:
            parent_id = "root"
            for segment in full_rel.split("/"):
                token = await self._access_token(client)
                url = (
                    f"{GRAPH_BASE}/me/drive/root/children"
                    if parent_id == "root"
                    else f"{GRAPH_BASE}/me/drive/items/{parent_id}/children"
                )
                resp = await request_with_backoff(
                    client,
                    "POST",
                    url,
                    headers={"Authorization": f"Bearer {token}"},
                    json={
                        "name": segment,
                        "folder": {},
                        "@microsoft.graph.conflictBehavior": "fail",
                    },
                )
                if resp.status_code in (200, 201):
                    parent_id = resp.json()["id"]
                elif resp.status_code == 409:
                    lookup_path = quote(full_rel, safe="/")
                    get_resp = await request_with_backoff(
                        client,
                        "GET",
                        f"{GRAPH_BASE}/me/drive/root:/{lookup_path}",
                        headers={"Authorization": f"Bearer {token}"},
                    )
                    if get_resp.status_code >= 400:
                        raise ProviderError(f"OneDrive folder lookup failed: {get_resp.text}")
                    parent_id = get_resp.json()["id"]
                else:
                    raise ProviderError(f"OneDrive folder creation failed: {resp.text}")
            return parent_id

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
        encoded = quote(full_rel, safe="/")
        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, read=300.0)) as client:
            token = await self._access_token(client)
            session_resp = await request_with_backoff(
                client,
                "POST",
                f"{GRAPH_BASE}/me/drive/root:/{encoded}:/createUploadSession",
                headers={"Authorization": f"Bearer {token}"},
                json={"item": {"@microsoft.graph.conflictBehavior": "rename"}},
            )
            if session_resp.status_code >= 400:
                raise ProviderError(f"OneDrive upload session failed: {session_resp.text}")
            upload_url = session_resp.json()["uploadUrl"]

            offset = 0
            total = source_item.size
            if total == 0:
                put_resp = await request_with_backoff(
                    client,
                    "PUT",
                    f"{GRAPH_BASE}/me/drive/root:/{encoded}:/content",
                    headers={"Authorization": f"Bearer {token}"},
                    content=b"",
                )
                if put_resp.status_code >= 400:
                    raise ProviderError(f"OneDrive empty file upload failed: {put_resp.text}")
                return str(put_resp.json()["id"])

            last_id = ""
            async for chunk in chunks:
                end = offset + len(chunk) - 1
                resp = await request_with_backoff(
                    client,
                    "PUT",
                    upload_url,
                    headers={
                        "Content-Length": str(len(chunk)),
                        "Content-Range": f"bytes {offset}-{end}/{total}",
                    },
                    content=chunk,
                )
                if resp.status_code >= 400:
                    raise ProviderError(f"OneDrive chunk upload failed: {resp.text}")
                offset += len(chunk)
                if resp.status_code in (200, 201):
                    last_id = str(resp.json().get("id", ""))
            return last_id
