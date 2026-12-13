from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from PIL import Image

from cloud_consolidator.dedupe import DedupeIndex, extract_photo_metadata, make_conflict_path
from cloud_consolidator.models import CloudItem, DedupeAction, Hashes, PhotoMetadata


def _item(
    rel_path: str,
    size: int = 100,
    hashes: Hashes | None = None,
    modified_at: datetime | None = None,
    photo: PhotoMetadata | None = None,
) -> CloudItem:
    return CloudItem(
        id=f"id:{rel_path}",
        name=rel_path.split("/")[-1],
        relative_path=rel_path,
        is_folder=False,
        size=size,
        modified_at=modified_at,
        hashes=hashes or Hashes(),
        photo=photo,
    )


def test_exact_hash_match_skips_duplicate() -> None:
    dest = _item("Photos/old_name.jpg", size=512, hashes=Hashes(sha256="abc123"))
    src = _item("2024/IMG_0001.jpg", size=512, hashes=Hashes(sha256="ABC123"))
    idx = DedupeIndex([dest])

    decision = idx.evaluate(src)
    assert decision.action == DedupeAction.SKIP_EXACT_DUPLICATE
    assert decision.matched_dest_path == "Photos/old_name.jpg"


def test_conflicting_hash_at_same_path_keeps_both_with_suffix() -> None:
    dest = _item("Docs/report.pdf", size=100, hashes=Hashes(sha256="hash_a"))
    src = _item("Docs/report.pdf", size=100, hashes=Hashes(sha256="hash_b"))
    idx = DedupeIndex([dest])

    decision = idx.evaluate(src)
    assert decision.action == DedupeAction.TRANSFER_WITH_SUFFIX
    assert decision.target_relative_path == "Docs/report_copy.pdf"


def test_ambiguous_cross_provider_collision_prefers_duplicate_over_loss() -> None:
    # OneDrive gives quickXorHash, Google Drive gives md5, timestamps differ -> keep both!
    dest = _item(
        "Docs/notes.txt",
        size=42,
        hashes=Hashes(md5="deadbeef"),
        modified_at=datetime(2025, 1, 1, 10, 0, 0, tzinfo=UTC),
    )
    src = _item(
        "Docs/notes.txt",
        size=42,
        hashes=Hashes(quick_xor="xyz=="),
        modified_at=datetime(2025, 1, 2, 10, 0, 0, tzinfo=UTC),
    )
    idx = DedupeIndex([dest])

    decision = idx.evaluate(src)
    assert decision.action == DedupeAction.TRANSFER_WITH_SUFFIX
    assert decision.target_relative_path == "Docs/notes_copy.txt"


def test_photo_exif_date_and_dimensions_dedupe() -> None:
    taken = datetime(2024, 7, 14, 18, 30, 0)
    dest = _item(
        "CameraRoll/photo_a.jpg",
        size=2048,
        photo=PhotoMetadata(taken_at=taken, width=4000, height=3000),
    )
    src = _item(
        "OneDrive/Vacation/IMG_9999.jpg",
        size=2048,
        photo=PhotoMetadata(taken_at=taken, width=4000, height=3000),
    )
    idx = DedupeIndex([dest])

    decision = idx.evaluate(src)
    assert decision.action == DedupeAction.SKIP_EXACT_DUPLICATE
    assert "EXIF" in decision.reason


def test_extract_photo_metadata_from_real_jpeg(tmp_path: Path) -> None:
    img_path = tmp_path / "sample.jpg"
    img = Image.new("RGB", (320, 240), color=(40, 120, 200))
    exif = img.getexif()
    exif[306] = "2024:08:15 12:34:56"  # DateTime
    exif[272] = "Pixel 9"  # Model
    img.save(img_path, exif=exif)

    meta = extract_photo_metadata(img_path)
    assert meta is not None
    assert meta.width == 320
    assert meta.height == 240
    assert meta.taken_at == datetime(2024, 8, 15, 12, 34, 56)
    assert meta.camera_model == "Pixel 9"


def test_make_conflict_path_increments_cleanly() -> None:
    existing = {"a/b.txt", "a/b_copy.txt", "a/b_copy_2.txt"}
    assert make_conflict_path("a/b.txt", existing) == "a/b_copy_3.txt"
