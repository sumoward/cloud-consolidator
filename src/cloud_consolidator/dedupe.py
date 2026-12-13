from __future__ import annotations

import io
from datetime import datetime
from pathlib import Path, PurePosixPath

from PIL import ExifTags, Image

from cloud_consolidator.models import (
    CloudItem,
    DedupeAction,
    DedupeDecision,
    PhotoMetadata,
)

PHOTO_EXTENSIONS = {
    ".jpg",
    ".jpeg",
    ".png",
    ".heic",
    ".heif",
    ".webp",
    ".tif",
    ".tiff",
    ".gif",
    ".bmp",
    ".dng",
    ".cr2",
    ".nef",
    ".arw",
}

VIDEO_EXTENSIONS = {
    ".mp4",
    ".mov",
    ".mkv",
    ".avi",
    ".wmv",
    ".m4v",
    ".3gp",
    ".webm",
}

_EXIF_DATE_TAG_IDS = {
    tag_id
    for tag_id, name in ExifTags.TAGS.items()
    if name in ("DateTimeOriginal", "DateTimeDigitized", "DateTime")
}
_EXIF_MODEL_TAG_ID = next((k for k, v in ExifTags.TAGS.items() if v == "Model"), None)


def is_photo_item(item: CloudItem) -> bool:
    if item.mime_type and item.mime_type.startswith("image/"):
        return True
    return PurePosixPath(item.name).suffix.lower() in PHOTO_EXTENSIONS


def is_video_item(item: CloudItem) -> bool:
    if item.mime_type and item.mime_type.startswith("video/"):
        return True
    return PurePosixPath(item.name).suffix.lower() in VIDEO_EXTENSIONS


def _parse_exif_datetime(raw: str) -> datetime | None:
    cleaned = raw.strip().split("\x00")[0]
    for fmt in ("%Y:%m:%d %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y:%m:%d %H:%M:%S%z"):
        try:
            return datetime.strptime(cleaned, fmt)
        except ValueError:
            continue
    return None


def extract_photo_metadata(source: Path | bytes) -> PhotoMetadata | None:
    """Safely extract photo dimensions and EXIF capture timestamp.

    Returns None on non-image or unreadable inputs so dedupe never fails a transfer.
    """
    try:
        img_source: Path | io.BytesIO = io.BytesIO(source) if isinstance(source, bytes) else source
        with Image.open(img_source) as img:
            width, height = img.size
            taken_at: datetime | None = None
            camera_model: str | None = None

            exif = img.getexif()
            if exif:
                for tag_id in _EXIF_DATE_TAG_IDS:
                    val = exif.get(tag_id)
                    if isinstance(val, str):
                        parsed = _parse_exif_datetime(val)
                        if parsed is not None:
                            taken_at = parsed
                            break
                if _EXIF_MODEL_TAG_ID is not None:
                    model_val = exif.get(_EXIF_MODEL_TAG_ID)
                    if isinstance(model_val, str):
                        camera_model = model_val.strip() or None

            return PhotoMetadata(
                taken_at=taken_at,
                width=width,
                height=height,
                camera_model=camera_model,
            )
    except Exception:
        return None


def make_conflict_path(relative_path: str, existing_paths: set[str]) -> str:
    """Return a non-colliding sibling path with a deterministic _copy suffix."""
    p = PurePosixPath(relative_path)
    parent = "" if str(p.parent) == "." else str(p.parent)
    stem = p.stem
    suffix = p.suffix

    counter = 1
    while True:
        tag = "_copy" if counter == 1 else f"_copy_{counter}"
        candidate_name = f"{stem}{tag}{suffix}"
        candidate = f"{parent}/{candidate_name}" if parent else candidate_name
        if candidate not in existing_paths:
            return candidate
        counter += 1


class DedupeIndex:
    """In-memory index of destination items for fast, conservative duplicate checks."""

    def __init__(self, dest_items: list[CloudItem] | None = None) -> None:
        self.by_hash: dict[tuple[str, str], CloudItem] = {}
        self.by_path: dict[str, CloudItem] = {}
        self.by_photo_sig: dict[tuple[str, int, int, int], CloudItem] = {}
        self.known_paths: set[str] = set()

        for item in dest_items or []:
            if not item.is_folder:
                self.add(item)

    def add(self, item: CloudItem) -> None:
        self.by_path[item.relative_path] = item
        self.known_paths.add(item.relative_path)
        for algo, digest in item.hashes.normalized().items():
            self.by_hash[(algo, digest)] = item
        if item.photo and item.photo.dedupe_key is not None:
            taken, width, height = item.photo.dedupe_key
            self.by_photo_sig[(taken, width, height, item.size)] = item

    def evaluate(self, source_item: CloudItem) -> DedupeDecision:
        """Decide how to handle source_item against destination.

        Safety principle: only skip when we have strong evidence of an exact duplicate.
        Whenever a path collision is ambiguous, upload under a suffixed copy name.
        """
        # Tier 1: Exact cryptographic/content hash match with matching byte size.
        for algo, digest in source_item.hashes.normalized().items():
            matched = self.by_hash.get((algo, digest))
            if matched is not None and matched.size == source_item.size:
                return DedupeDecision(
                    action=DedupeAction.SKIP_EXACT_DUPLICATE,
                    reason=f"Exact {algo} hash match with destination",
                    target_relative_path=source_item.relative_path,
                    matched_dest_path=matched.relative_path,
                )

        # Tier 2: Photo EXIF capture timestamp + dimensions + exact byte size.
        if source_item.photo and source_item.photo.dedupe_key is not None:
            taken, width, height = source_item.photo.dedupe_key
            matched = self.by_photo_sig.get((taken, width, height, source_item.size))
            if matched is not None:
                hash_cmp, _ = source_item.hashes.compare(matched.hashes)
                if hash_cmp is not False:
                    return DedupeDecision(
                        action=DedupeAction.SKIP_EXACT_DUPLICATE,
                        reason="Photo EXIF date, dimensions, and byte size match",
                        target_relative_path=source_item.relative_path,
                        matched_dest_path=matched.relative_path,
                    )

        # Tier 3: Same relative path already exists on destination.
        existing = self.by_path.get(source_item.relative_path)
        if existing is not None:
            hash_cmp, cmp_algo = source_item.hashes.compare(existing.hashes)
            if hash_cmp is True and existing.size == source_item.size:
                return DedupeDecision(
                    action=DedupeAction.SKIP_EXACT_DUPLICATE,
                    reason=f"Same path and matching {cmp_algo} hash",
                    target_relative_path=source_item.relative_path,
                    matched_dest_path=existing.relative_path,
                )

            # If providers have no overlapping hash algorithm, only skip if both size
            # and modification timestamp match within 2 seconds.
            if (
                hash_cmp is None
                and existing.size == source_item.size
                and existing.modified_at is not None
                and source_item.modified_at is not None
                and abs((existing.modified_at - source_item.modified_at).total_seconds()) <= 2.0
            ):
                return DedupeDecision(
                    action=DedupeAction.SKIP_EXACT_DUPLICATE,
                    reason="Same path, size, and modified timestamp",
                    target_relative_path=source_item.relative_path,
                    matched_dest_path=existing.relative_path,
                )

            # Ambiguous or differing content at same path -> keep both copies safely.
            conflict_path = make_conflict_path(source_item.relative_path, self.known_paths)
            self.known_paths.add(conflict_path)
            reason = (
                f"Same path exists with different {cmp_algo} hash; keeping both copies"
                if hash_cmp is False
                else "Same path exists without verifiable hash match; keeping both copies"
            )
            return DedupeDecision(
                action=DedupeAction.TRANSFER_WITH_SUFFIX,
                reason=reason,
                target_relative_path=conflict_path,
                matched_dest_path=existing.relative_path,
            )

        self.known_paths.add(source_item.relative_path)
        return DedupeDecision(
            action=DedupeAction.TRANSFER,
            reason="New file",
            target_relative_path=source_item.relative_path,
        )
