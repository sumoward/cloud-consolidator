from __future__ import annotations

import asyncio
import hashlib
import mimetypes
import os
import shutil
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

from cloud_consolidator.dedupe import extract_photo_metadata, is_photo_item
from cloud_consolidator.models import CloudItem, Hashes, ProviderDescriptor, QuotaInfo
from cloud_consolidator.providers.base import CloudProvider, ProviderError


def _hash_file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


class LocalProvider(CloudProvider):
    """Local filesystem provider.

    Supports importing Samsung Smart Switch / Google Takeout exports, migrating to/from
    external drives, and running end-to-end local tests without cloud credentials.
    """

    provider_id = "local"
    display_name = "Local Folder / Export"
    description = "Local directory, external drive, or Samsung Smart Switch / Takeout export"
    auth_type = "none"

    def describe(self) -> ProviderDescriptor:
        return ProviderDescriptor(
            id=self.provider_id,
            name=self.display_name,
            description=self.description,
            supports_source=True,
            supports_dest=True,
            auth_type=self.auth_type,
            configured=True,
            connected=True,
            account_label="Local filesystem",
            notes="Use this for local folders, external drives, or Samsung Smart Switch / Takeout exports.",
        )

    def _resolve_root(self, root_path: str) -> Path:
        if not root_path:
            raise ProviderError("Local provider requires a directory path")
        return Path(root_path).expanduser().resolve()

    async def get_quota(self, root_path: str = "/") -> QuotaInfo:
        target = self._resolve_root(root_path)
        probe = target
        while not probe.exists() and probe.parent != probe:
            probe = probe.parent
        usage = shutil.disk_usage(probe)
        return QuotaInfo(
            provider=self.provider_id,
            account_label=str(target),
            total_bytes=usage.total,
            used_bytes=usage.used,
            free_bytes=usage.free,
            daily_upload_limit_bytes=None,
        )

    async def list_items(self, root_path: str = "/") -> list[CloudItem]:
        root = self._resolve_root(root_path)
        if not root.exists():
            return []
        if not root.is_dir():
            raise ProviderError(f"Path is not a directory: {root}")
        return await asyncio.to_thread(self._scan_sync, root)

    def _scan_sync(self, root: Path) -> list[CloudItem]:
        items: list[CloudItem] = []
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames.sort()
            filenames.sort()
            current_dir = Path(dirpath)
            rel_dir = current_dir.relative_to(root)
            if rel_dir != Path("."):
                rel_posix = rel_dir.as_posix()
                stat = current_dir.stat()
                items.append(
                    CloudItem(
                        id=str(current_dir),
                        name=current_dir.name,
                        relative_path=rel_posix,
                        is_folder=True,
                        size=0,
                        created_at=datetime.fromtimestamp(stat.st_ctime, tz=UTC),
                        modified_at=datetime.fromtimestamp(stat.st_mtime, tz=UTC),
                    )
                )

            for fname in filenames:
                fpath = current_dir / fname
                if fpath.is_symlink():
                    continue
                stat = fpath.stat()
                rel_posix = fpath.relative_to(root).as_posix()
                mime_type, _ = mimetypes.guess_type(fname)
                sha256 = _hash_file_sha256(fpath)
                item = CloudItem(
                    id=str(fpath),
                    name=fname,
                    relative_path=rel_posix,
                    is_folder=False,
                    size=stat.st_size,
                    mime_type=mime_type,
                    created_at=datetime.fromtimestamp(stat.st_ctime, tz=UTC),
                    modified_at=datetime.fromtimestamp(stat.st_mtime, tz=UTC),
                    hashes=Hashes(sha256=sha256),
                )
                if is_photo_item(item):
                    item.photo = extract_photo_metadata(fpath)
                items.append(item)
        return items

    async def stream_download(
        self,
        item: CloudItem,
        chunk_size: int = 8 * 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        path = Path(item.id)
        if not path.is_file():
            raise ProviderError(f"Source file not found: {path}")

        def _read_chunk(f_obj: object, size: int) -> bytes:
            return f_obj.read(size)  # type: ignore[attr-defined]

        with path.open("rb") as handle:
            while True:
                data = await asyncio.to_thread(_read_chunk, handle, chunk_size)
                if not data:
                    break
                yield data

    async def ensure_folder(self, root_path: str, relative_folder_path: str) -> str:
        root = self._resolve_root(root_path)
        target = root / PurePosixPath(relative_folder_path) if relative_folder_path else root
        await asyncio.to_thread(target.mkdir, parents=True, exist_ok=True)
        return str(target)

    async def upload_stream(
        self,
        *,
        dest_root: str,
        target_relative_path: str,
        parent_folder_id: str | None,
        source_item: CloudItem,
        chunks: AsyncIterator[bytes],
    ) -> str:
        root = self._resolve_root(dest_root)
        target_path = root / PurePosixPath(target_relative_path)
        await asyncio.to_thread(target_path.parent.mkdir, parents=True, exist_ok=True)

        tmp_path = target_path.with_name(f".{target_path.name}.part")
        try:
            with tmp_path.open("wb") as out:
                async for chunk in chunks:
                    await asyncio.to_thread(out.write, chunk)
            await asyncio.to_thread(tmp_path.replace, target_path)
            if source_item.modified_at is not None:
                mtime = source_item.modified_at.timestamp()
                os.utime(target_path, (mtime, mtime))
            return str(target_path)
        except Exception:
            if tmp_path.exists():
                tmp_path.unlink(missing_ok=True)
            raise
