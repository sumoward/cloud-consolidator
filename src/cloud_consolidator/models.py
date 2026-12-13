from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field


class Hashes(BaseModel):
    sha256: str | None = None
    sha1: str | None = None
    md5: str | None = None
    quick_xor: str | None = None
    dropbox_content_hash: str | None = None

    def normalized(self) -> dict[str, str]:
        result: dict[str, str] = {}
        for field in ("sha256", "sha1", "md5", "quick_xor", "dropbox_content_hash"):
            val = getattr(self, field)
            if val:
                result[field] = val.strip().lower() if field != "quick_xor" else val.strip()
        return result

    def compare(self, other: Hashes) -> tuple[bool | None, str | None]:
        """Compare overlapping hash algorithms.

        Returns:
            (True, algo) if any shared hash algorithm matches.
            (False, algo) if any shared hash algorithm disagrees.
            (None, None) if there are no overlapping hash algorithms.
        """
        a = self.normalized()
        b = other.normalized()
        for algo in ("sha256", "sha1", "md5", "quick_xor", "dropbox_content_hash"):
            if algo in a and algo in b:
                if a[algo] == b[algo]:
                    return True, algo
                return False, algo
        return None, None


class PhotoMetadata(BaseModel):
    taken_at: datetime | None = None
    width: int | None = None
    height: int | None = None
    camera_model: str | None = None

    @property
    def dedupe_key(self) -> tuple[str, int, int] | None:
        if self.taken_at is None or self.width is None or self.height is None:
            return None
        return (self.taken_at.strftime("%Y-%m-%dT%H:%M:%S"), self.width, self.height)


class CloudItem(BaseModel):
    id: str
    name: str
    relative_path: str
    is_folder: bool = False
    size: int = 0
    mime_type: str | None = None
    created_at: datetime | None = None
    modified_at: datetime | None = None
    hashes: Hashes = Field(default_factory=Hashes)
    photo: PhotoMetadata | None = None
    skippable_reason: str | None = None


class QuotaInfo(BaseModel):
    provider: str
    account_label: str = ""
    total_bytes: int | None = None
    used_bytes: int | None = None
    free_bytes: int | None = None
    daily_upload_limit_bytes: int | None = None


class InventorySummary(BaseModel):
    provider: str
    root_path: str
    total_files: int = 0
    total_folders: int = 0
    total_bytes: int = 0
    photo_count: int = 0
    video_count: int = 0
    skipped_special_count: int = 0
    skipped_special_items: list[str] = Field(default_factory=list)
    extension_breakdown: dict[str, int] = Field(default_factory=dict)
    largest_files: list[dict[str, object]] = Field(default_factory=list)


class PreflightReport(BaseModel):
    source_inventory: InventorySummary
    dest_quota: QuotaInfo
    dest_existing_files: int = 0
    dest_existing_bytes: int = 0
    estimated_duplicates: int = 0
    estimated_transfer_files: int = 0
    estimated_transfer_bytes: int = 0
    enough_space: bool | None = None
    margin_bytes: int | None = None
    estimated_days_at_daily_cap: float | None = None
    warnings: list[str] = Field(default_factory=list)


class DedupeAction(StrEnum):
    TRANSFER = "transfer"
    SKIP_EXACT_DUPLICATE = "skip_exact_duplicate"
    TRANSFER_WITH_SUFFIX = "transfer_with_suffix"


class DedupeDecision(BaseModel):
    action: DedupeAction
    reason: str
    target_relative_path: str
    matched_dest_path: str | None = None


class TransferStatus(StrEnum):
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    SKIPPED_DUPLICATE = "skipped_duplicate"
    SKIPPED_SPECIAL = "skipped_special"
    FAILED = "failed"


class JobStatus(StrEnum):
    CREATED = "created"
    PREFLIGHT = "preflight"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    FAILED = "failed"


class MigrationJob(BaseModel):
    id: str
    source_provider: str
    source_path: str
    dest_provider: str
    dest_path: str
    status: JobStatus = JobStatus.CREATED
    dry_run: bool = False
    created_at: datetime
    updated_at: datetime
    total_files: int = 0
    total_bytes: int = 0
    completed_files: int = 0
    completed_bytes: int = 0
    skipped_duplicates: int = 0
    kept_with_suffix: int = 0
    skipped_special: int = 0
    failed_files: int = 0
    error_message: str | None = None


class JobItemRecord(BaseModel):
    id: int
    job_id: str
    source_id: str
    relative_path: str
    target_path: str
    size: int
    status: TransferStatus
    dedupe_action: str | None = None
    dedupe_reason: str | None = None
    sha256: str | None = None
    dest_id: str | None = None
    bytes_transferred: int = 0
    attempts: int = 0
    error_message: str | None = None
    updated_at: datetime


class ProviderDescriptor(BaseModel):
    id: str
    name: str
    description: str
    supports_source: bool = True
    supports_dest: bool = True
    auth_type: str = "oauth2"
    configured: bool = False
    connected: bool = False
    account_label: str | None = None
    notes: str | None = None
