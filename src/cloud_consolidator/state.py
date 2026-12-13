from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import aiosqlite

from cloud_consolidator.models import (
    JobItemRecord,
    JobStatus,
    MigrationJob,
    TransferStatus,
)

SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    source_provider TEXT NOT NULL,
    source_path TEXT NOT NULL,
    dest_provider TEXT NOT NULL,
    dest_path TEXT NOT NULL,
    status TEXT NOT NULL,
    dry_run INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    total_files INTEGER NOT NULL DEFAULT 0,
    total_bytes INTEGER NOT NULL DEFAULT 0,
    completed_files INTEGER NOT NULL DEFAULT 0,
    completed_bytes INTEGER NOT NULL DEFAULT 0,
    skipped_duplicates INTEGER NOT NULL DEFAULT 0,
    kept_with_suffix INTEGER NOT NULL DEFAULT 0,
    skipped_special INTEGER NOT NULL DEFAULT 0,
    failed_files INTEGER NOT NULL DEFAULT 0,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS job_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    target_path TEXT NOT NULL,
    size INTEGER NOT NULL,
    status TEXT NOT NULL,
    dedupe_action TEXT,
    dedupe_reason TEXT,
    sha256 TEXT,
    dest_id TEXT,
    bytes_transferred INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    error_message TEXT,
    updated_at TEXT NOT NULL,
    UNIQUE(job_id, source_id)
);

CREATE INDEX IF NOT EXISTS idx_job_items_job_status ON job_items(job_id, status);

CREATE TABLE IF NOT EXISTS folder_cache (
    job_id TEXT NOT NULL,
    relative_path TEXT NOT NULL,
    dest_folder_id TEXT NOT NULL,
    PRIMARY KEY (job_id, relative_path)
);
"""


def _now_iso() -> str:
    return datetime.now(UTC).isoformat()


class StateStore:
    """SQLite-backed state store for resumable migration jobs and audit logs."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self._conn: aiosqlite.Connection | None = None

    async def initialize(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = await aiosqlite.connect(str(self.db_path))
        self._conn.row_factory = aiosqlite.Row
        await self._conn.executescript(SCHEMA_SQL)
        await self._conn.commit()

    async def close(self) -> None:
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("StateStore is not initialized")
        return self._conn

    async def create_job(
        self,
        job_id: str,
        source_provider: str,
        source_path: str,
        dest_provider: str,
        dest_path: str,
        dry_run: bool = False,
    ) -> MigrationJob:
        now = _now_iso()
        await self.conn.execute(
            """
            INSERT INTO jobs (
                id, source_provider, source_path, dest_provider, dest_path,
                status, dry_run, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job_id,
                source_provider,
                source_path,
                dest_provider,
                dest_path,
                JobStatus.CREATED.value,
                1 if dry_run else 0,
                now,
                now,
            ),
        )
        await self.conn.commit()
        job = await self.get_job(job_id)
        assert job is not None
        return job

    def _row_to_job(self, row: aiosqlite.Row) -> MigrationJob:
        return MigrationJob(
            id=row["id"],
            source_provider=row["source_provider"],
            source_path=row["source_path"],
            dest_provider=row["dest_provider"],
            dest_path=row["dest_path"],
            status=JobStatus(row["status"]),
            dry_run=bool(row["dry_run"]),
            created_at=datetime.fromisoformat(row["created_at"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            total_files=row["total_files"],
            total_bytes=row["total_bytes"],
            completed_files=row["completed_files"],
            completed_bytes=row["completed_bytes"],
            skipped_duplicates=row["skipped_duplicates"],
            kept_with_suffix=row["kept_with_suffix"],
            skipped_special=row["skipped_special"],
            failed_files=row["failed_files"],
            error_message=row["error_message"],
        )

    def _row_to_item(self, row: aiosqlite.Row) -> JobItemRecord:
        return JobItemRecord(
            id=row["id"],
            job_id=row["job_id"],
            source_id=row["source_id"],
            relative_path=row["relative_path"],
            target_path=row["target_path"],
            size=row["size"],
            status=TransferStatus(row["status"]),
            dedupe_action=row["dedupe_action"],
            dedupe_reason=row["dedupe_reason"],
            sha256=row["sha256"],
            dest_id=row["dest_id"],
            bytes_transferred=row["bytes_transferred"],
            attempts=row["attempts"],
            error_message=row["error_message"],
            updated_at=datetime.fromisoformat(row["updated_at"]),
        )

    async def get_job(self, job_id: str) -> MigrationJob | None:
        cursor = await self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = await cursor.fetchone()
        return self._row_to_job(row) if row else None

    async def list_jobs(self, limit: int = 50) -> list[MigrationJob]:
        cursor = await self.conn.execute(
            "SELECT * FROM jobs ORDER BY created_at DESC LIMIT ?",
            (limit,),
        )
        rows = await cursor.fetchall()
        return [self._row_to_job(r) for r in rows]

    async def update_job(
        self,
        job_id: str,
        *,
        status: JobStatus | None = None,
        total_files: int | None = None,
        total_bytes: int | None = None,
        error_message: str | None = None,
    ) -> None:
        fields: list[str] = ["updated_at = ?"]
        values: list[object] = [_now_iso()]
        if status is not None:
            fields.append("status = ?")
            values.append(status.value)
        if total_files is not None:
            fields.append("total_files = ?")
            values.append(total_files)
        if total_bytes is not None:
            fields.append("total_bytes = ?")
            values.append(total_bytes)
        if error_message is not None:
            fields.append("error_message = ?")
            values.append(error_message)
        values.append(job_id)
        await self.conn.execute(f"UPDATE jobs SET {', '.join(fields)} WHERE id = ?", values)
        await self.conn.commit()

    async def upsert_item(
        self,
        *,
        job_id: str,
        source_id: str,
        relative_path: str,
        target_path: str,
        size: int,
        status: TransferStatus,
        dedupe_action: str | None = None,
        dedupe_reason: str | None = None,
        sha256: str | None = None,
        dest_id: str | None = None,
        bytes_transferred: int = 0,
        error_message: str | None = None,
    ) -> None:
        now = _now_iso()
        await self.conn.execute(
            """
            INSERT INTO job_items (
                job_id, source_id, relative_path, target_path, size, status,
                dedupe_action, dedupe_reason, sha256, dest_id, bytes_transferred,
                attempts, error_message, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?)
            ON CONFLICT(job_id, source_id) DO UPDATE SET
                target_path = excluded.target_path,
                status = excluded.status,
                dedupe_action = excluded.dedupe_action,
                dedupe_reason = excluded.dedupe_reason,
                sha256 = COALESCE(excluded.sha256, job_items.sha256),
                dest_id = COALESCE(excluded.dest_id, job_items.dest_id),
                bytes_transferred = excluded.bytes_transferred,
                error_message = excluded.error_message,
                updated_at = excluded.updated_at
            """,
            (
                job_id,
                source_id,
                relative_path,
                target_path,
                size,
                status.value,
                dedupe_action,
                dedupe_reason,
                sha256,
                dest_id,
                bytes_transferred,
                error_message,
                now,
            ),
        )
        await self.conn.commit()

    async def mark_item_attempt(self, job_id: str, source_id: str, status: TransferStatus) -> None:
        await self.conn.execute(
            """
            UPDATE job_items
            SET status = ?, attempts = attempts + 1, updated_at = ?
            WHERE job_id = ? AND source_id = ?
            """,
            (status.value, _now_iso(), job_id, source_id),
        )
        await self.conn.commit()

    async def refresh_job_counters(self, job_id: str) -> MigrationJob | None:
        cursor = await self.conn.execute(
            """
            SELECT
                COUNT(*) AS total_files,
                COALESCE(SUM(size), 0) AS total_bytes,
                SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_files,
                COALESCE(SUM(CASE WHEN status = 'completed' THEN size ELSE 0 END), 0) AS completed_bytes,
                SUM(CASE WHEN status = 'skipped_duplicate' THEN 1 ELSE 0 END) AS skipped_duplicates,
                SUM(CASE WHEN status = 'completed' AND dedupe_action = 'transfer_with_suffix' THEN 1 ELSE 0 END) AS kept_with_suffix,
                SUM(CASE WHEN status = 'skipped_special' THEN 1 ELSE 0 END) AS skipped_special,
                SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_files
            FROM job_items
            WHERE job_id = ?
            """,
            (job_id,),
        )
        row = await cursor.fetchone()
        if row is not None:
            await self.conn.execute(
                """
                UPDATE jobs SET
                    total_files = ?,
                    total_bytes = ?,
                    completed_files = ?,
                    completed_bytes = ?,
                    skipped_duplicates = ?,
                    kept_with_suffix = ?,
                    skipped_special = ?,
                    failed_files = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    row["total_files"] or 0,
                    row["total_bytes"] or 0,
                    row["completed_files"] or 0,
                    row["completed_bytes"] or 0,
                    row["skipped_duplicates"] or 0,
                    row["kept_with_suffix"] or 0,
                    row["skipped_special"] or 0,
                    row["failed_files"] or 0,
                    _now_iso(),
                    job_id,
                ),
            )
            await self.conn.commit()
        return await self.get_job(job_id)

    async def get_items(
        self,
        job_id: str,
        *,
        status: TransferStatus | None = None,
        limit: int = 200,
    ) -> list[JobItemRecord]:
        if status is not None:
            cursor = await self.conn.execute(
                "SELECT * FROM job_items WHERE job_id = ? AND status = ? ORDER BY id ASC LIMIT ?",
                (job_id, status.value, limit),
            )
        else:
            cursor = await self.conn.execute(
                "SELECT * FROM job_items WHERE job_id = ? ORDER BY id ASC LIMIT ?",
                (job_id, limit),
            )
        rows = await cursor.fetchall()
        return [self._row_to_item(r) for r in rows]

    async def get_completed_source_ids(self, job_id: str) -> set[str]:
        cursor = await self.conn.execute(
            """
            SELECT source_id FROM job_items
            WHERE job_id = ? AND status IN ('completed', 'skipped_duplicate', 'skipped_special')
            """,
            (job_id,),
        )
        rows = await cursor.fetchall()
        return {row["source_id"] for row in rows}

    async def get_cached_folder(self, job_id: str, relative_path: str) -> str | None:
        cursor = await self.conn.execute(
            "SELECT dest_folder_id FROM folder_cache WHERE job_id = ? AND relative_path = ?",
            (job_id, relative_path),
        )
        row = await cursor.fetchone()
        return str(row["dest_folder_id"]) if row else None

    async def cache_folder(self, job_id: str, relative_path: str, dest_folder_id: str) -> None:
        await self.conn.execute(
            """
            INSERT OR REPLACE INTO folder_cache (job_id, relative_path, dest_folder_id)
            VALUES (?, ?, ?)
            """,
            (job_id, relative_path, dest_folder_id),
        )
        await self.conn.commit()
