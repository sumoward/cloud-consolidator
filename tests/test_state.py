from __future__ import annotations

from pathlib import Path

from cloud_consolidator.models import JobStatus, TransferStatus
from cloud_consolidator.state import StateStore


async def test_state_store_lifecycle(tmp_path: Path) -> None:
    store = StateStore(tmp_path / "state.db")
    await store.initialize()
    try:
        job = await store.create_job(
            job_id="job001",
            source_provider="local",
            source_path="/src",
            dest_provider="local",
            dest_path="/dst",
        )
        assert job.status == JobStatus.CREATED

        await store.upsert_item(
            job_id="job001",
            source_id="f1",
            relative_path="a/file1.txt",
            target_path="a/file1.txt",
            size=100,
            status=TransferStatus.COMPLETED,
            dedupe_action="transfer",
            sha256="deadbeef",
            bytes_transferred=100,
        )
        await store.upsert_item(
            job_id="job001",
            source_id="f2",
            relative_path="a/file2.txt",
            target_path="a/file2.txt",
            size=200,
            status=TransferStatus.SKIPPED_DUPLICATE,
            dedupe_action="skip_exact_duplicate",
        )
        await store.cache_folder("job001", "a", "folder-id-a")

        refreshed = await store.refresh_job_counters("job001")
        assert refreshed is not None
        assert refreshed.total_files == 2
        assert refreshed.completed_files == 1
        assert refreshed.completed_bytes == 100
        assert refreshed.skipped_duplicates == 1

        completed_ids = await store.get_completed_source_ids("job001")
        assert completed_ids == {"f1", "f2"}
        assert await store.get_cached_folder("job001", "a") == "folder-id-a"
    finally:
        await store.close()
