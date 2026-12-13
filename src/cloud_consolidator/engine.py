from __future__ import annotations

import asyncio
import hashlib
import uuid
from collections import Counter
from collections.abc import AsyncIterator, Callable
from pathlib import PurePosixPath

from cloud_consolidator.config import Settings
from cloud_consolidator.dedupe import DedupeIndex, is_photo_item, is_video_item
from cloud_consolidator.models import (
    CloudItem,
    DedupeAction,
    InventorySummary,
    JobStatus,
    MigrationJob,
    PreflightReport,
    TransferStatus,
)
from cloud_consolidator.providers.base import CloudProvider
from cloud_consolidator.providers.registry import ProviderRegistry
from cloud_consolidator.state import StateStore


def build_inventory_summary(
    provider_id: str,
    root_path: str,
    items: list[CloudItem],
) -> InventorySummary:
    files = [i for i in items if not i.is_folder and not i.skippable_reason]
    folders = [i for i in items if i.is_folder]
    special = [i for i in items if i.skippable_reason]

    ext_counts: Counter[str] = Counter()
    photo_count = 0
    video_count = 0
    for f in files:
        ext = PurePosixPath(f.name).suffix.lower() or "(no ext)"
        ext_counts[ext] += 1
        if is_photo_item(f):
            photo_count += 1
        elif is_video_item(f):
            video_count += 1

    largest = sorted(files, key=lambda x: x.size, reverse=True)[:10]

    return InventorySummary(
        provider=provider_id,
        root_path=root_path,
        total_files=len(files),
        total_folders=len(folders),
        total_bytes=sum(f.size for f in files),
        photo_count=photo_count,
        video_count=video_count,
        skipped_special_count=len(special),
        skipped_special_items=[f"{s.relative_path}: {s.skippable_reason}" for s in special[:25]],
        extension_breakdown=dict(ext_counts.most_common(12)),
        largest_files=[{"path": f.relative_path, "size": f.size} for f in largest],
    )


class MigrationEngine:
    """Async, resumable, read-only-source migration engine."""

    def __init__(
        self,
        settings: Settings,
        registry: ProviderRegistry,
        store: StateStore,
    ) -> None:
        self.settings = settings
        self.registry = registry
        self.store = store
        self._pause_flags: dict[str, asyncio.Event] = {}
        self._running_tasks: dict[str, asyncio.Task[MigrationJob]] = {}

    def request_pause(self, job_id: str) -> None:
        flag = self._pause_flags.get(job_id)
        if flag is not None:
            flag.set()

    def is_running(self, job_id: str) -> bool:
        task = self._running_tasks.get(job_id)
        return task is not None and not task.done()

    async def preflight(
        self,
        source_provider_id: str,
        source_path: str,
        dest_provider_id: str,
        dest_path: str,
    ) -> PreflightReport:
        source = self.registry.get(source_provider_id)
        dest = self.registry.get(dest_provider_id)

        source_items, dest_items, dest_quota = await asyncio.gather(
            source.list_items(source_path),
            dest.list_items(dest_path),
            dest.get_quota(dest_path),
        )

        summary = build_inventory_summary(source_provider_id, source_path, source_items)
        dest_files = [d for d in dest_items if not d.is_folder and not d.skippable_reason]

        index = DedupeIndex(dest_files)
        est_dupes = 0
        est_transfer_files = 0
        est_transfer_bytes = 0
        for item in source_items:
            if item.is_folder or item.skippable_reason:
                continue
            decision = index.evaluate(item)
            if decision.action == DedupeAction.SKIP_EXACT_DUPLICATE:
                est_dupes += 1
            else:
                est_transfer_files += 1
                est_transfer_bytes += item.size

        enough_space: bool | None = None
        margin_bytes: int | None = None
        warnings: list[str] = []

        if dest_quota.free_bytes is not None:
            margin_bytes = dest_quota.free_bytes - est_transfer_bytes
            enough_space = margin_bytes >= 0
            if not enough_space:
                warnings.append(
                    f"Destination appears short by {abs(margin_bytes):,} bytes for estimated transfer."
                )

        est_days: float | None = None
        if dest_quota.daily_upload_limit_bytes and est_transfer_bytes > 0:
            est_days = round(est_transfer_bytes / dest_quota.daily_upload_limit_bytes, 2)
            if est_days > 1.0:
                warnings.append(
                    f"Transfer exceeds {dest_provider_id}'s daily upload cap (~{est_days:.1f} days). "
                    "Resumable checkpoints will let you continue cleanly across days."
                )

        if summary.skipped_special_count > 0:
            warnings.append(
                f"{summary.skipped_special_count} special cloud item(s) (e.g. OneNote/native docs) "
                "cannot be transferred as raw files and will be logged as skipped."
            )

        return PreflightReport(
            source_inventory=summary,
            dest_quota=dest_quota,
            dest_existing_files=len(dest_files),
            dest_existing_bytes=sum(f.size for f in dest_files),
            estimated_duplicates=est_dupes,
            estimated_transfer_files=est_transfer_files,
            estimated_transfer_bytes=est_transfer_bytes,
            enough_space=enough_space,
            margin_bytes=margin_bytes,
            estimated_days_at_daily_cap=est_days,
            warnings=warnings,
        )

    async def start_job(
        self,
        *,
        source_provider_id: str,
        source_path: str,
        dest_provider_id: str,
        dest_path: str,
        dry_run: bool = False,
        on_progress: Callable[[MigrationJob], None] | None = None,
    ) -> MigrationJob:
        job_id = uuid.uuid4().hex[:12]
        await self.store.create_job(
            job_id=job_id,
            source_provider=source_provider_id,
            source_path=source_path,
            dest_provider=dest_provider_id,
            dest_path=dest_path,
            dry_run=dry_run,
        )
        return await self.execute_job(job_id, on_progress=on_progress)

    def start_job_background(
        self,
        *,
        job_id: str,
        on_progress: Callable[[MigrationJob], None] | None = None,
    ) -> asyncio.Task[MigrationJob]:
        task = asyncio.create_task(self.execute_job(job_id, on_progress=on_progress))
        self._running_tasks[job_id] = task
        task.add_done_callback(lambda _: self._running_tasks.pop(job_id, None))
        return task

    async def execute_job(
        self,
        job_id: str,
        *,
        on_progress: Callable[[MigrationJob], None] | None = None,
    ) -> MigrationJob:
        job = await self.store.get_job(job_id)
        if job is None:
            raise ValueError(f"Job not found: {job_id}")

        pause_event = asyncio.Event()
        self._pause_flags[job_id] = pause_event

        source = self.registry.get(job.source_provider)
        dest = self.registry.get(job.dest_provider)

        try:
            await self.store.update_job(job_id, status=JobStatus.PREFLIGHT, error_message="")
            source_items, dest_items = await asyncio.gather(
                source.list_items(job.source_path),
                dest.list_items(job.dest_path),
            )

            completed_ids = await self.store.get_completed_source_ids(job_id)
            index = DedupeIndex(
                [d for d in dest_items if not d.is_folder and not d.skippable_reason]
            )

            # Pre-create folder tree on destination (unless dry-run) and cache folder IDs.
            folder_items = sorted(
                (i for i in source_items if i.is_folder),
                key=lambda x: x.relative_path.count("/"),
            )
            folder_id_map: dict[str, str] = {}
            if not job.dry_run:
                root_id = await dest.ensure_folder(job.dest_path, "")
                folder_id_map[""] = root_id
                await self.store.cache_folder(job_id, "", root_id)
                for folder in folder_items:
                    cached = await self.store.get_cached_folder(job_id, folder.relative_path)
                    if cached:
                        folder_id_map[folder.relative_path] = cached
                    else:
                        fid = await dest.ensure_folder(job.dest_path, folder.relative_path)
                        folder_id_map[folder.relative_path] = fid
                        await self.store.cache_folder(job_id, folder.relative_path, fid)

            # Plan every file item into SQLite before starting transfers.
            transfer_queue: list[tuple[CloudItem, str, str, str]] = []
            for item in source_items:
                if item.is_folder:
                    continue
                if item.id in completed_ids:
                    continue
                if item.skippable_reason:
                    await self.store.upsert_item(
                        job_id=job_id,
                        source_id=item.id,
                        relative_path=item.relative_path,
                        target_path=item.relative_path,
                        size=item.size,
                        status=TransferStatus.SKIPPED_SPECIAL,
                        dedupe_reason=item.skippable_reason,
                    )
                    continue

                decision = index.evaluate(item)
                if decision.action == DedupeAction.SKIP_EXACT_DUPLICATE:
                    await self.store.upsert_item(
                        job_id=job_id,
                        source_id=item.id,
                        relative_path=item.relative_path,
                        target_path=decision.target_relative_path,
                        size=item.size,
                        status=TransferStatus.SKIPPED_DUPLICATE,
                        dedupe_action=decision.action.value,
                        dedupe_reason=decision.reason,
                    )
                    continue

                await self.store.upsert_item(
                    job_id=job_id,
                    source_id=item.id,
                    relative_path=item.relative_path,
                    target_path=decision.target_relative_path,
                    size=item.size,
                    status=TransferStatus.COMPLETED if job.dry_run else TransferStatus.PENDING,
                    dedupe_action=decision.action.value,
                    dedupe_reason=decision.reason,
                    bytes_transferred=item.size if job.dry_run else 0,
                )
                if not job.dry_run:
                    transfer_queue.append(
                        (
                            item,
                            decision.target_relative_path,
                            decision.action.value,
                            decision.reason,
                        )
                    )

            await self.store.update_job(job_id, status=JobStatus.RUNNING)
            refreshed = await self.store.refresh_job_counters(job_id)
            if refreshed and on_progress:
                on_progress(refreshed)

            if job.dry_run or not transfer_queue:
                await self.store.update_job(job_id, status=JobStatus.COMPLETED)
                final = await self.store.refresh_job_counters(job_id)
                assert final is not None
                if on_progress:
                    on_progress(final)
                return final

            small_sem = asyncio.Semaphore(self.settings.small_file_concurrency)
            large_sem = asyncio.Semaphore(self.settings.large_file_concurrency)
            folder_lock = asyncio.Lock()

            async def _worker(
                item: CloudItem,
                target_rel: str,
                dedupe_action: str,
                dedupe_reason: str,
            ) -> None:
                if pause_event.is_set():
                    return
                sem = (
                    large_sem
                    if item.size >= self.settings.large_file_threshold_bytes
                    else small_sem
                )
                async with sem:
                    if pause_event.is_set():
                        return
                    await self._transfer_single_file(
                        job_id=job_id,
                        source=source,
                        dest=dest,
                        dest_root=job.dest_path,
                        item=item,
                        target_rel=target_rel,
                        dedupe_action=dedupe_action,
                        dedupe_reason=dedupe_reason,
                        folder_id_map=folder_id_map,
                        folder_lock=folder_lock,
                    )
                    updated = await self.store.refresh_job_counters(job_id)
                    if updated and on_progress:
                        on_progress(updated)

            await asyncio.gather(*(_worker(*entry) for entry in transfer_queue))

            final_status = JobStatus.PAUSED if pause_event.is_set() else JobStatus.COMPLETED
            await self.store.update_job(job_id, status=final_status)
            final_job = await self.store.refresh_job_counters(job_id)
            assert final_job is not None
            if on_progress:
                on_progress(final_job)
            return final_job
        except Exception as exc:
            await self.store.update_job(job_id, status=JobStatus.FAILED, error_message=str(exc))
            failed_job = await self.store.refresh_job_counters(job_id)
            assert failed_job is not None
            if on_progress:
                on_progress(failed_job)
            return failed_job
        finally:
            self._pause_flags.pop(job_id, None)

    async def _transfer_single_file(
        self,
        *,
        job_id: str,
        source: CloudProvider,
        dest: CloudProvider,
        dest_root: str,
        item: CloudItem,
        target_rel: str,
        dedupe_action: str,
        dedupe_reason: str,
        folder_id_map: dict[str, str],
        folder_lock: asyncio.Lock,
    ) -> None:
        await self.store.mark_item_attempt(job_id, item.id, TransferStatus.IN_PROGRESS)
        parent_rel = str(PurePosixPath(target_rel).parent)
        parent_rel = "" if parent_rel == "." else parent_rel

        parent_folder_id = folder_id_map.get(parent_rel)
        if parent_folder_id is None:
            async with folder_lock:
                parent_folder_id = folder_id_map.get(parent_rel)
                if parent_folder_id is None:
                    parent_folder_id = await dest.ensure_folder(dest_root, parent_rel)
                    folder_id_map[parent_rel] = parent_folder_id
                    await self.store.cache_folder(job_id, parent_rel, parent_folder_id)

        hasher = hashlib.sha256()
        bytes_seen = 0

        async def _hashed_stream() -> AsyncIterator[bytes]:
            nonlocal bytes_seen
            async for chunk in source.stream_download(
                item,
                chunk_size=self.settings.chunk_size_bytes,
            ):
                hasher.update(chunk)
                bytes_seen += len(chunk)
                yield chunk

        try:
            dest_id = await dest.upload_stream(
                dest_root=dest_root,
                target_relative_path=target_rel,
                parent_folder_id=parent_folder_id,
                source_item=item,
                chunks=_hashed_stream(),
            )
            await self.store.upsert_item(
                job_id=job_id,
                source_id=item.id,
                relative_path=item.relative_path,
                target_path=target_rel,
                size=item.size,
                status=TransferStatus.COMPLETED,
                dedupe_action=dedupe_action,
                dedupe_reason=dedupe_reason,
                sha256=hasher.hexdigest(),
                dest_id=dest_id,
                bytes_transferred=bytes_seen,
            )
        except Exception as exc:
            await self.store.upsert_item(
                job_id=job_id,
                source_id=item.id,
                relative_path=item.relative_path,
                target_path=target_rel,
                size=item.size,
                status=TransferStatus.FAILED,
                dedupe_action=dedupe_action,
                dedupe_reason=dedupe_reason,
                bytes_transferred=bytes_seen,
                error_message=str(exc),
            )
