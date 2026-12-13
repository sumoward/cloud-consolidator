from __future__ import annotations

from pathlib import Path

from cloud_consolidator.config import Settings, TokenStore
from cloud_consolidator.engine import MigrationEngine
from cloud_consolidator.models import JobStatus
from cloud_consolidator.providers.registry import ProviderRegistry
from cloud_consolidator.state import StateStore


async def _make_engine(tmp_path: Path) -> tuple[MigrationEngine, StateStore]:
    settings = Settings(data_dir=str(tmp_path / "data"))
    tokens = TokenStore(settings.tokens_path)
    registry = ProviderRegistry(settings, tokens)
    store = StateStore(settings.db_path)
    await store.initialize()
    return MigrationEngine(settings, registry, store), store


async def test_preflight_and_non_destructive_migration_with_dedupe(tmp_path: Path) -> None:
    src = tmp_path / "source"
    dst = tmp_path / "dest"
    (src / "Photos" / "2024").mkdir(parents=True)
    (src / "Docs").mkdir(parents=True)
    dst.mkdir()

    # Create source files
    (src / "Photos" / "2024" / "beach.txt").write_bytes(b"same-content-12345")
    (src / "Docs" / "notes.txt").write_bytes(b"new-version-of-notes")
    (src / "Docs" / "fresh.txt").write_bytes(b"brand-new-file")

    # Pre-populate destination with:
    # 1. Exact duplicate at a different path (should be skipped)
    (dst / "Existing").mkdir()
    (dst / "Existing" / "already_here.txt").write_bytes(b"same-content-12345")
    # 2. Different file at same path Docs/notes.txt (should keep both -> Docs/notes_copy.txt)
    (dst / "Docs").mkdir()
    (dst / "Docs" / "notes.txt").write_bytes(b"old-version-of-notes")

    engine, store = await _make_engine(tmp_path)
    try:
        report = await engine.preflight("local", str(src), "local", str(dst))
        assert report.source_inventory.total_files == 3
        assert report.estimated_duplicates == 1
        assert report.estimated_transfer_files == 2
        assert report.enough_space is True

        # Dry run must not write anything
        dry_job = await engine.start_job(
            source_provider_id="local",
            source_path=str(src),
            dest_provider_id="local",
            dest_path=str(dst),
            dry_run=True,
        )
        assert dry_job.status == JobStatus.COMPLETED
        assert not (dst / "Docs" / "fresh.txt").exists()

        # Real run
        job = await engine.start_job(
            source_provider_id="local",
            source_path=str(src),
            dest_provider_id="local",
            dest_path=str(dst),
            dry_run=False,
        )
        assert job.status == JobStatus.COMPLETED
        assert job.completed_files == 2
        assert job.skipped_duplicates == 1
        assert job.kept_with_suffix == 1
        assert job.failed_files == 0

        # Verify destination contents
        assert (dst / "Docs" / "fresh.txt").read_bytes() == b"brand-new-file"
        assert (dst / "Docs" / "notes.txt").read_bytes() == b"old-version-of-notes"
        assert (dst / "Docs" / "notes_copy.txt").read_bytes() == b"new-version-of-notes"
        assert not (dst / "Photos" / "2024" / "beach.txt").exists()

        # Verify source was never modified or deleted
        assert (src / "Photos" / "2024" / "beach.txt").read_bytes() == b"same-content-12345"
        assert (src / "Docs" / "notes.txt").read_bytes() == b"new-version-of-notes"
        assert (src / "Docs" / "fresh.txt").read_bytes() == b"brand-new-file"

        # Verify resume is idempotent
        resumed = await engine.execute_job(job.id)
        assert resumed.status == JobStatus.COMPLETED
        assert resumed.completed_files == 2
        assert resumed.skipped_duplicates == 1
    finally:
        await store.close()
