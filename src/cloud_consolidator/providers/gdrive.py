from __future__ import annotations

import json
from collections.abc import AsyncIterator
from datetime import datetime
from pathlib import PurePosixPath
from typing import Any
from urllib.parse import urlencode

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

GDRIVE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GDRIVE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GDRIVE_API_BASE = "https://www.googleapis.com/drive/v3"
GDRIVE_UPLOAD_BASE = "https://www.googleapis.com/upload/drive/v3"
GDRIVE_SCOPES = "https://www.googleapis.com/auth/drive"
GDRIVE_FOLDER_MIME = "application/vnd.google-apps.folder"
GDRIVE_DAILY_UPLOAD_CAP = 750 * 1024 * 1024 * 1024  # 750 GiB/day per account


def _parse_iso(val: str | None) -> datetime | None:
    if not val:
        return None
    try:
        return datetime.fromisoformat(val.replace("Z", "+00:00"))
    except ValueError:
        return None


def _parse_exif_time(val: str | None) -> datetime | None:
    if not val:
        return None
    for fmt in ("%Y:%m:%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(val, fmt)
        except ValueError:
            continue
    return None


def _escape_query(value: str) -> str:
    return value.replace("\\", "\\\\").replace("'", "\\'")


class GoogleDriveProvider(CloudProvider):
    """Google Drive provider via Drive API v3 with resumable chunked uploads."""

    provider_id = "gdrive"
    display_name = "Google Drive"
    description = "Google Drive & Google One storage (750 GiB/day upload cap handled gracefully)"
    auth_type = "oauth2"
    daily_upload_limit_bytes = GDRIVE_DAILY_UPLOAD_CAP

    def __init__(self, settings: Settings, tokens: TokenStore) -> None:
        self.settings = settings
        self.tokens = tokens

    @property
    def _redirect_uri(self) -> str:
        return f"{self.settings.redirect_base_url}/oauth/callback/gdrive"

    def describe(self) -> ProviderDescriptor:
        tok = self.tokens.get(self.provider_id)
        return ProviderDescriptor(
            id=self.provider_id,
            name=self.display_name,
            description=self.description,
            supports_source=True,
            supports_dest=True,
            auth_type=self.auth_type,
            configured=bool(self.settings.gdrive_client_id and self.settings.gdrive_client_secret),
            connected=bool(tok and tok.get("access_token")),
            account_label=(tok or {}).get("account_label"),
            notes="Set CLOUD_CONSOLIDATOR_GDRIVE_CLIENT_ID and _SECRET in .env to connect.",
        )

    def get_authorize_url(self, state: str, code_challenge: str) -> str:
        if not self.settings.gdrive_client_id:
            raise ProviderError("CLOUD_CONSOLIDATOR_GDRIVE_CLIENT_ID is not configured")
        params = urlencode(
            {
                "client_id": self.settings.gdrive_client_id,
                "redirect_uri": self._redirect_uri,
                "response_type": "code",
                "scope": GDRIVE_SCOPES,
                "access_type": "offline",
                "prompt": "consent",
                "state": state,
                "code_challenge": code_challenge,
                "code_challenge_method": "S256",
            }
        )
        return f"{GDRIVE_AUTH_URL}?{params}"

    async def exchange_code(self, code: str, code_verifier: str) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=30.0) as client:
            resp = await request_with_backoff(
                client,
                "POST",
                GDRIVE_TOKEN_URL,
                data={
                    "client_id": self.settings.gdrive_client_id,
                    "client_secret": self.settings.gdrive_client_secret,
                    "code": code,
                    "code_verifier": code_verifier,
                    "grant_type": "authorization_code",
                    "redirect_uri": self._redirect_uri,
                },
            )
            if resp.status_code >= 400:
                raise ProviderError(f"Google token exchange failed: {resp.text}")
            token_data = resp.json()
            account_label = await self._fetch_account_label(client, token_data["access_token"])
            token_data["account_label"] = account_label
            self.tokens.save(self.provider_id, token_data)
            return token_data

    async def _fetch_account_label(self, client: httpx.AsyncClient, access_token: str) -> str:
        resp = await client.get(
            f"{GDRIVE_API_BASE}/about",
            params={"fields": "user(emailAddress,displayName)"},
            headers={"Authorization": f"Bearer {access_token}"},
        )
        if resp.status_code == 200:
            user = resp.json().get("user") or {}
            return user.get("emailAddress") or user.get("displayName") or ""
        return ""

    async def _access_token(self, client: httpx.AsyncClient) -> str:
        tok = self.tokens.get(self.provider_id)
        if not tok:
            raise ProviderError("Google Drive is not connected. Authorize in the UI or CLI first.")
        if not self.tokens.is_expired(self.provider_id):
            return str(tok["access_token"])

        refresh_token = tok.get("refresh_token")
        if not refresh_token:
            raise ProviderError("Google Drive token expired and no refresh_token is available.")

        resp = await request_with_backoff(
            client,
            "POST",
            GDRIVE_TOKEN_URL,
            data={
                "client_id": self.settings.gdrive_client_id,
                "client_secret": self.settings.gdrive_client_secret,
                "refresh_token": refresh_token,
                "grant_type": "refresh_token",
            },
        )
        if resp.status_code >= 400:
            raise ProviderError(f"Google Drive token refresh failed: {resp.text}")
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
                "GET",
                f"{GDRIVE_API_BASE}/about",
                params={"fields": "storageQuota,user(emailAddress,displayName)"},
                headers={"Authorization": f"Bearer {token}"},
            )
            if resp.status_code >= 400:
                raise ProviderError(f"Failed to fetch Google Drive quota: {resp.text}")
            data = resp.json()
            quota = data.get("storageQuota") or {}
            user = data.get("user") or {}
            limit_val = int(quota["limit"]) if quota.get("limit") else None
            usage_val = int(quota["usage"]) if quota.get("usage") else 0
            free_val = max(0, limit_val - usage_val) if limit_val is not None else None
            return QuotaInfo(
                provider=self.provider_id,
                account_label=user.get("emailAddress") or user.get("displayName") or "",
                total_bytes=limit_val,
                used_bytes=usage_val,
                free_bytes=free_val,
                daily_upload_limit_bytes=self.daily_upload_limit_bytes,
            )

    async def _find_folder(
        self,
        client: httpx.AsyncClient,
        parent_id: str,
        name: str,
    ) -> str | None:
        token = await self._access_token(client)
        q = (
            f"'{_escape_query(parent_id)}' in parents "
            f"and name = '{_escape_query(name)}' "
            f"and mimeType = '{GDRIVE_FOLDER_MIME}' and trashed = false"
        )
        resp = await request_with_backoff(
            client,
            "GET",
            f"{GDRIVE_API_BASE}/files",
            params={"q": q, "fields": "files(id,name)", "pageSize": 1},
            headers={"Authorization": f"Bearer {token}"},
        )
        if resp.status_code >= 400:
            raise ProviderError(f"Google Drive folder lookup failed: {resp.text}")
        files = resp.json().get("files") or []
        return str(files[0]["id"]) if files else None

    async def _resolve_folder_path(
        self,
        client: httpx.AsyncClient,
        path: str,
        *,
        create: bool,
    ) -> str | None:
        cleaned = path.strip("/")
        if not cleaned:
            return "root"
        parent_id = "root"
        for segment in cleaned.split("/"):
            found = await self._find_folder(client, parent_id, segment)
            if found:
                parent_id = found
                continue
            if not create:
                return None
            token = await self._access_token(client)
            resp = await request_with_backoff(
                client,
                "POST",
                f"{GDRIVE_API_BASE}/files",
                headers={"Authorization": f"Bearer {token}"},
                json={
                    "name": segment,
                    "mimeType": GDRIVE_FOLDER_MIME,
                    "parents": [parent_id],
                },
            )
            if resp.status_code >= 400:
                raise ProviderError(f"Google Drive folder create failed: {resp.text}")
            parent_id = str(resp.json()["id"])
        return parent_id

    async def list_items(self, root_path: str = "/") -> list[CloudItem]:
        items: list[CloudItem] = []
        fields = (
            "nextPageToken,files(id,name,mimeType,size,createdTime,modifiedTime,"
            "md5Checksum,sha1Checksum,sha256Checksum,imageMediaMetadata)"
        )
        async with httpx.AsyncClient(timeout=60.0) as client:
            start_id = await self._resolve_folder_path(client, root_path, create=False)
            if start_id is None:
                return []
            queue: list[tuple[str, str]] = [(start_id, "")]
            while queue:
                folder_id, prefix = queue.pop(0)
                page_token: str | None = None
                while True:
                    token = await self._access_token(client)
                    params: dict[str, Any] = {
                        "q": f"'{_escape_query(folder_id)}' in parents and trashed = false",
                        "fields": fields,
                        "pageSize": 500,
                    }
                    if page_token:
                        params["pageToken"] = page_token
                    resp = await request_with_backoff(
                        client,
                        "GET",
                        f"{GDRIVE_API_BASE}/files",
                        params=params,
                        headers={"Authorization": f"Bearer {token}"},
                    )
                    if resp.status_code >= 400:
                        raise ProviderError(f"Google Drive listing failed: {resp.text}")
                    data = resp.json()
                    for entry in data.get("files", []):
                        name = entry["name"]
                        mime = entry.get("mimeType") or ""
                        rel_path = f"{prefix}/{name}" if prefix else name
                        if mime == GDRIVE_FOLDER_MIME:
                            items.append(
                                CloudItem(
                                    id=entry["id"],
                                    name=name,
                                    relative_path=rel_path,
                                    is_folder=True,
                                    created_at=_parse_iso(entry.get("createdTime")),
                                    modified_at=_parse_iso(entry.get("modifiedTime")),
                                )
                            )
                            queue.append((entry["id"], rel_path))
                            continue

                        if mime.startswith("application/vnd.google-apps."):
                            items.append(
                                CloudItem(
                                    id=entry["id"],
                                    name=name,
                                    relative_path=rel_path,
                                    is_folder=False,
                                    size=0,
                                    mime_type=mime,
                                    skippable_reason=f"Google Workspace native doc ({mime}) requires export",
                                )
                            )
                            continue

                        img_meta = entry.get("imageMediaMetadata") or {}
                        photo_meta = None
                        if img_meta:
                            photo_meta = PhotoMetadata(
                                taken_at=_parse_exif_time(img_meta.get("time")),
                                width=img_meta.get("width"),
                                height=img_meta.get("height"),
                                camera_model=img_meta.get("cameraModel"),
                            )

                        items.append(
                            CloudItem(
                                id=entry["id"],
                                name=name,
                                relative_path=rel_path,
                                is_folder=False,
                                size=int(entry.get("size") or 0),
                                mime_type=mime or None,
                                created_at=_parse_iso(entry.get("createdTime")),
                                modified_at=_parse_iso(entry.get("modifiedTime")),
                                hashes=Hashes(
                                    md5=entry.get("md5Checksum"),
                                    sha1=entry.get("sha1Checksum"),
                                    sha256=entry.get("sha256Checksum"),
                                ),
                                photo=photo_meta,
                            )
                        )
                    page_token = data.get("nextPageToken")
                    if not page_token:
                        break
        return items

    async def stream_download(
        self,
        item: CloudItem,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, read=300.0)) as client:
            token = await self._access_token(client)
            url = f"{GDRIVE_API_BASE}/files/{item.id}?alt=media"
            async with client.stream(
                "GET", url, headers={"Authorization": f"Bearer {token}"}
            ) as resp:
                if resp.status_code >= 400:
                    body = await resp.aread()
                    raise ProviderError(
                        f"Google Drive download failed ({resp.status_code}): {body.decode(errors='ignore')}"
                    )
                async for chunk in resp.aiter_bytes(chunk_size=chunk_size):
                    if chunk:
                        yield chunk

    async def ensure_folder(self, root_path: str, relative_folder_path: str) -> str:
        full_rel = "/".join(p for p in (root_path.strip("/"), relative_folder_path.strip("/")) if p)
        async with httpx.AsyncClient(timeout=30.0) as client:
            folder_id = await self._resolve_folder_path(client, full_rel, create=True)
            assert folder_id is not None
            return folder_id

    async def upload_stream(
        self,
        *,
        dest_root: str,
        target_relative_path: str,
        parent_folder_id: str | None,
        source_item: CloudItem,
        chunks: AsyncIterator[bytes],
    ) -> str:
        rel_posix = PurePosixPath(target_relative_path)
        file_name = rel_posix.name
        parent_rel = "" if str(rel_posix.parent) == "." else str(rel_posix.parent)
        folder_id = parent_folder_id or await self.ensure_folder(dest_root, parent_rel)

        metadata: dict[str, Any] = {
            "name": file_name,
            "parents": [folder_id],
        }
        if source_item.created_at:
            metadata["createdTime"] = source_item.created_at.isoformat()
        if source_item.modified_at:
            metadata["modifiedTime"] = source_item.modified_at.isoformat()

        async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, read=300.0)) as client:
            token = await self._access_token(client)
            init_headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json; charset=UTF-8",
                "X-Upload-Content-Type": source_item.mime_type or "application/octet-stream",
                "X-Upload-Content-Length": str(source_item.size),
            }
            init_resp = await request_with_backoff(
                client,
                "POST",
                f"{GDRIVE_UPLOAD_BASE}/files?uploadType=resumable&fields=id",
                headers=init_headers,
                content=json.dumps(metadata).encode("utf-8"),
            )
            if init_resp.status_code >= 400:
                raise ProviderError(f"Google Drive upload init failed: {init_resp.text}")
            upload_url = init_resp.headers["Location"]

            if source_item.size == 0:
                put_resp = await request_with_backoff(
                    client,
                    "PUT",
                    upload_url,
                    headers={"Content-Length": "0"},
                    content=b"",
                )
                if put_resp.status_code >= 400:
                    raise ProviderError(f"Google Drive empty upload failed: {put_resp.text}")
                return str(put_resp.json()["id"])

            offset = 0
            total = source_item.size
            file_id = ""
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
                if resp.status_code not in (200, 201, 308):
                    raise ProviderError(
                        f"Google Drive chunk upload failed ({resp.status_code}): {resp.text}"
                    )
                offset += len(chunk)
                if resp.status_code in (200, 201):
                    file_id = str(resp.json().get("id", ""))
            return file_id
