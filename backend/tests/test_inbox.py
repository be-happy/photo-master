import base64
import json
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from celery import Celery
from celery.exceptions import Retry
from fastapi.testclient import TestClient
from kombu import Queue
from PIL import Image, ImageDraw, ImageOps
from sqlalchemy import create_engine, func, select
from sqlalchemy.dialects import postgresql
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.processing import (
    analyze_photo as analyze_regular_photo,
    create_thumbnail,
    extract_metadata,
    storyboard_visual_fingerprints,
    visual_analysis_fingerprints,
)
from app.db import Base
from app.models import (
    AppSetting,
    InboxFileAction,
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    PhotoVisualBucket,
    Scan,
    ScanExclusion,
    ScanItem,
    Source,
    UnsupportedFile,
)
from app.previews import (
    inbox_preview_path,
    inbox_storyboard_preview_path,
    library_preview_path,
)


def _visual_fixture(color: str = "#ddd8c8") -> Image.Image:
    image = Image.new("RGB", (320, 240), color)
    draw = ImageDraw.Draw(image)
    draw.rectangle((18, 28, 124, 162), fill="#1c5a9a")
    draw.ellipse((153, 17, 283, 147), fill="#d2632d")
    draw.polygon(((31, 211), (175, 145), (221, 223)), fill="#345c35")
    draw.rectangle((235, 172, 301, 225), fill="#633c82")
    return image


def _mock_video_analysis(monkeypatch: pytest.MonkeyPatch) -> None:
    def analyze(
        _source,
        _thumbnail_path,
        frame_paths,
        fingerprint_destinations=None,
    ):
        for frame_path in fingerprint_destinations or frame_paths:
            frame_path.parent.mkdir(parents=True, exist_ok=True)
            _visual_fixture().save(frame_path, format="JPEG")
        return {
            "width": 640,
            "height": 480,
            "captured_at": datetime(2024, 1, 2, 3, 4, 5),
            "camera_make": "Test Camera",
            "camera_model": "Video One",
            "lens_model": None,
            "latitude": None,
            "longitude": None,
            "video_duration_seconds": 18.5,
            "video_codec": "h264",
            "video_frame_count": len(frame_paths),
        }

    monkeypatch.setattr(tasks, "analyze_video", analyze)


@pytest.fixture
def inbox_client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    test_session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", test_session)
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    monkeypatch.setattr(
        tasks.process_inbox_item,
        "apply_async",
        lambda args, task_id=None, **_kwargs: tasks.process_inbox_item.run(*args),
    )
    monkeypatch.setattr(
        tasks.process_inbox_match,
        "apply_async",
        lambda args, task_id=None, **_kwargs: tasks.process_inbox_match.run(*args),
    )
    monkeypatch.setattr(
        tasks.process_library_item,
        "apply_async",
        lambda args, task_id=None: tasks.process_library_item.run(*args),
    )
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda args, task_id=None, **_kwargs: None,
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(
        main,
        "control_redis",
        type(
            "IdleRedis",
            (),
            {
                "get": lambda self, _key: None,
                "scan_iter": lambda self, _pattern: [],
                "hgetall": lambda self, _key: {},
            },
        )(),
    )
    monkeypatch.setattr(
        tasks,
        "control_redis",
        type(
            "IdleControlRedis",
            (),
            {
                "get": lambda self, _key: None,
                "delete": lambda self, _key: 0,
            },
        )(),
    )
    photo_root = tmp_path / "photos"
    inbox_root = tmp_path / "inbox"
    preview_root = tmp_path / "cache" / "previews"
    trash_root = tmp_path / "trash"
    photo_root.mkdir()
    inbox_root.mkdir()
    monkeypatch.setattr(tasks.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "inbox_root", inbox_root)
    monkeypatch.setattr(tasks.settings, "preview_root", preview_root)
    monkeypatch.setattr(tasks.settings, "trash_root", trash_root)
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", "")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root_2", "")
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    monkeypatch.setattr(main.settings, "trash_root", trash_root)
    with TestClient(main.app) as client:
        yield client, test_session, photo_root, inbox_root
    engine.dispose()


def test_inbox_scan_classifies_exact_unmatched_and_damaged_files(
    inbox_client, monkeypatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    progress_updates = []
    monkeypatch.setattr(
        tasks,
        "_update_active_task",
        lambda _task_id, _task, **updates: progress_updates.append(updates),
    )
    original = photo_root / "original.jpg"
    _visual_fixture().save(original, quality=95)
    original_bytes = original.read_bytes()
    inbox_copy = inbox_root / "copy.jpg"
    inbox_copy.write_bytes(original_bytes)
    inbox_copy_bytes = inbox_copy.read_bytes()
    raw_copy = inbox_root / "copy.CR2"
    raw_copy.write_bytes(original_bytes)
    raw_copy_bytes = raw_copy.read_bytes()
    raw_nef_copy = inbox_root / "copy.NEF"
    raw_nef_copy.write_bytes(original_bytes)
    raw_nef_copy_bytes = raw_nef_copy.read_bytes()

    def analyze_with_mock_raw(path: Path, destination: Path):
        if path.name == "broken.NEF":
            raise RuntimeError("Could not decode NEF")
        if path.suffix.lower() in {".cr2", ".nef"}:
            create_thumbnail(original, destination)
            return extract_metadata(original), *visual_analysis_fingerprints(original)
        metadata, visual_hash, color_hash, region_hashes = analyze_regular_photo(
            path, destination
        )
        if path.name == "copy.jpg":
            metadata["latitude"] = 43.6532
            metadata["longitude"] = -79.3832
        return metadata, visual_hash, color_hash, region_hashes

    monkeypatch.setattr(tasks, "analyze_photo", analyze_with_mock_raw)
    with Image.open(original) as source:
        source.transpose(Image.Transpose.ROTATE_90).resize(
            (180, 240), Image.Resampling.LANCZOS
        ).save(inbox_root / "rotated-resized.jpg", quality=78)
        crop_width = round(source.width * 0.55)
        crop_height = round(source.height * 0.55)
        left = (source.width - crop_width) // 2
        top = (source.height - crop_height) // 2
        source.crop((left, top, left + crop_width, top + crop_height)).transpose(
            Image.Transpose.ROTATE_90
        ).resize((120, 180), Image.Resampling.LANCZOS).save(
            inbox_root / "cropped-copy.webp", format="WEBP", quality=72
        )
        ImageOps.colorize(
            source.convert("L"),
            black="#4f0000",
            white="#00ffff",
        ).save(inbox_root / "color-lookalike.jpg")
    unrelated = Image.new("RGB", (320, 240), "#222222")
    ImageDraw.Draw(unrelated).line((0, 0, 320, 240), fill="#eeeeee", width=25)
    unrelated.save(inbox_root / "new.jpg")
    (inbox_root / "broken.jpg").write_bytes(b"not a valid image")
    (inbox_root / "broken.NEF").write_bytes(b"not a valid NEF")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            file_size=original.stat().st_size,
            availability="available",
        )
        db.flush()
        visual_hash, color_hash, region_hashes = visual_analysis_fingerprints(original)
        create_thumbnail(
            original, library_preview_path(tasks.settings.preview_root, photo.id)
        )
        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=original.stat().st_size,
            modified_ns=original.stat().st_mtime_ns,
            sha256=tasks._sha256_file(original),
            visual_hash=visual_hash,
            visual_color_hash=color_hash,
            visual_region_hashes=json.dumps(region_hashes),
        )
        db.add(fingerprint)
        tasks._index_visual_fingerprint(db, photo.id, visual_hash, region_hashes)
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.flush()
        fingerprint_id = photo.id
        stored_fingerprint = (
            fingerprint.sha256,
            fingerprint.visual_hash,
            fingerprint.visual_color_hash,
            fingerprint.visual_region_hashes,
        )
        db.commit()
        scan_id = scan.id

    tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        completed_items = scan.items_finished
        copy_item_id = db.scalar(
            select(ScanItem.id).where(
                ScanItem.scan_type == "inbox",
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "file",
                ScanItem.relative_path == "copy.jpg",
            )
        )
        items = {
            item.file_name: item
            for item in db.scalars(select(InboxItem).where(InboxItem.scan_id == scan_id)).all()
        }
        assert scan.status == "completed"
        assert {
            name: items[name].status
            for name in ("rotated-resized.jpg", "cropped-copy.webp")
        } == {
            "rotated-resized.jpg": "possible_match",
            "cropped-copy.webp": "unmatched",
        }
        assert (scan.total_items, scan.exact_matches, scan.unmatched, scan.damaged) == (
            9,
            3,
            3,
            2,
        )
        assert items["copy.jpg"].status == "exact_duplicate"
        assert items["copy.CR2"].status == "exact_duplicate"
        assert items["copy.NEF"].status == "exact_duplicate"
        assert items["new.jpg"].status == "unmatched"
        assert items["color-lookalike.jpg"].status == "unmatched"
        assert items["broken.jpg"].status == "damaged"
        assert items["broken.NEF"].status == "damaged"
        assert items["rotated-resized.jpg"].status == "possible_match"
        assert items["cropped-copy.webp"].status == "unmatched"
        assert scan.items_total == 16
        assert scan.items_finished == 16
        assert scan.items_failed == 0
        assert scan.catalog_photos_total == 0
        assert scan.catalog_photos_finished == 0
        assert db.scalar(
            select(func.count()).select_from(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match",
            )
        ) == 7
        assert db.scalar(
            select(func.count()).select_from(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "catalog_fingerprint",
            )
        ) == 0
        fingerprint = db.get(PhotoFingerprint, fingerprint_id)
        assert fingerprint is not None
        assert (
            fingerprint.sha256,
            fingerprint.visual_hash,
            fingerprint.visual_color_hash,
            fingerprint.visual_region_hashes,
        ) == stored_fingerprint
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == items["copy.jpg"].id)
        ).photo_id == photo.id
        assert db.scalar(
            select(InboxMatch).where(
                InboxMatch.inbox_item_id == items["copy.CR2"].id
            )
        ).photo_id == photo.id
        visual_match = db.scalar(
            select(InboxMatch).where(
                InboxMatch.inbox_item_id == items["rotated-resized.jpg"].id
            )
        )
        assert visual_match.photo_id == photo.id
        assert visual_match.match_type == "visual"
        assert visual_match.distance <= 3
    tasks.process_inbox_item.run(str(copy_item_id), str(scan_id))
    with test_session() as db:
        assert db.get(InboxScan, scan_id).items_finished == completed_items
        assert len(
            db.scalars(
                select(InboxItem).where(InboxItem.scan_id == scan_id)
            ).all()
        ) == 9

    assert any(
        update.get("current_path", "").startswith(str(inbox_root))
        for update in progress_updates
    )
    assert not any("inbox_catalog_photos_total" in update for update in progress_updates)
    assert progress_updates[-1]["inbox_items_checked"] == 9
    assert progress_updates[-1]["inbox_exact_matches"] == 3
    assert progress_updates[-1]["inbox_possible_matches"] == 1
    assert progress_updates[-1]["inbox_unmatched"] == 3
    assert progress_updates[-1]["inbox_damaged"] == 2

    with test_session() as db:
        catalog_photo = db.scalar(
            select(Photo).where(Photo.file_path == str(original))
        )
        catalog_photo.captured_at = datetime(2020, 2, 3, 4, 5)
        catalog_photo.camera_make = "Example Camera"
        catalog_photo.camera_model = "Model 1"
        catalog_photo.lens_model = "Example Lens"
        catalog_photo.width = 320
        catalog_photo.height = 240
        for relative_path in ("copy.jpg", "new.jpg"):
            inbox_item = db.scalar(
                select(InboxItem).where(
                    InboxItem.scan_id == scan_id,
                    InboxItem.relative_path == relative_path,
                )
            )
            inbox_item.captured_at = datetime(2021, 6, 7, 8, 9)
            inbox_item.camera_make = "Inbox Camera"
            inbox_item.camera_model = "Inbox Model"
            inbox_item.lens_model = "Inbox Lens"
            inbox_item.width = 640
            inbox_item.height = 480
        db.commit()

    response = client.get("/api/inbox")
    assert response.status_code == 200
    result = {item["file_name"]: item for item in response.json()["items"]}
    assert result["rotated-resized.jpg"]["visual_matches"][0]["photo"]["file_path"] == str(original)
    assert result["rotated-resized.jpg"]["visual_matches"][0]["distance"] <= 3
    assert result["copy.jpg"]["matches"][0]["file_path"] == str(original)
    assert result["copy.CR2"]["matches"][0]["file_path"] == str(original)
    assert result["copy.NEF"]["matches"][0]["file_path"] == str(original)
    assert result["copy.jpg"]["captured_at"] == "2021-06-07T08:09:00"
    assert result["copy.jpg"]["camera_make"] == "Inbox Camera"
    assert result["copy.jpg"]["lens_model"] == "Inbox Lens"
    assert result["copy.jpg"]["latitude"] == 43.6532
    assert result["copy.jpg"]["longitude"] == -79.3832
    assert result["copy.jpg"]["file_size"] == inbox_copy.stat().st_size
    assert result["copy.jpg"]["matches"][0]["captured_at"] == "2020-02-03T04:05:00"
    assert result["copy.jpg"]["matches"][0]["file_size"] == original.stat().st_size
    assert result["rotated-resized.jpg"]["visual_matches"][0]["photo"]["file_size"] == original.stat().st_size
    assert result["new.jpg"]["status"] == "unmatched"
    assert result["new.jpg"]["captured_at"] == "2021-06-07T08:09:00"
    assert result["new.jpg"]["camera_model"] == "Inbox Model"
    assert result["new.jpg"]["lens_model"] == "Inbox Lens"
    assert result["new.jpg"]["file_size"] == (inbox_root / "new.jpg").stat().st_size
    assert response.json()["scan"]["possible_matches"] == 1
    assert result["new.jpg"]["visual_matches"] == []
    assert result["cropped-copy.webp"]["visual_matches"] == []
    assert result["copy.jpg"]["thumbnail_available"] is True
    thumbnail = client.get(f"/api/inbox/items/{result['copy.jpg']['id']}/thumbnail")
    assert thumbnail.status_code == 200
    item_id = UUID(result["copy.jpg"]["id"])
    with test_session() as db:
        assert db.get(InboxItem, item_id).thumbnail_path == str(
            inbox_preview_path(main.settings.preview_root, item_id)
        )
    assert inbox_preview_path(main.settings.preview_root, item_id).is_file()
    assert raw_copy.read_bytes() == raw_copy_bytes
    assert raw_nef_copy.read_bytes() == raw_nef_copy_bytes
    assert original.read_bytes() == original_bytes
    assert inbox_copy.read_bytes() == inbox_copy_bytes


def test_inbox_response_truncates_oversized_saved_errors(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    relative_path = "failed-image.jpg"
    (inbox_root / relative_path).write_bytes(b"still present")
    with test_session() as db:
        scan = InboxScan(status="scanning")
        db.add(scan)
        db.flush()
        db.add(
            InboxItem(
                scan_id=scan.id,
                relative_path=relative_path,
                file_name=relative_path,
                status="match_failed",
                error="x" * 100_000,
            )
        )
        db.commit()

    response = client.get("/api/inbox?limit=1")

    assert response.status_code == 200
    error = response.json()["items"][0]["error"]
    assert len(error) == 2000
    assert error.endswith("... [truncated]")


def test_legacy_inbox_fingerprint_task_does_not_read_or_refresh_library_photo(
    inbox_client, monkeypatch
) -> None:
    _, test_session, photo_root, _ = inbox_client
    original = photo_root / "legacy.jpg"
    _visual_fixture().save(original)
    file_stat = original.stat()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="available",
        )
        scan = InboxScan(status="scanning", catalog_photos_total=1)
        db.add_all([photo, scan])
        db.flush()
        old_hash = ":".join(["0" * 16] * 8)
        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=file_stat.st_size,
            modified_ns=file_stat.st_mtime_ns,
            sha256="a" * 64,
            visual_hash=old_hash,
        )
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="catalog_fingerprint",
            relative_path=original.name,
            file_path=str(original),
            photo_id=photo.id,
        )
        db.add_all([fingerprint, item])
        db.commit()
        photo_id = photo.id
        item_id = item.id
        scan_id = scan.id

    def unexpected_fingerprint(*_args, **_kwargs):
        raise AssertionError("Inbox scan must not read Library originals")

    monkeypatch.setattr(tasks, "_sha256_file", unexpected_fingerprint)
    monkeypatch.setattr(tasks, "visual_analysis_fingerprints", unexpected_fingerprint)
    tasks.process_inbox_item.run(str(item_id), str(scan_id))

    with test_session() as db:
        fingerprint = db.get(PhotoFingerprint, photo_id)
        assert fingerprint.visual_hash == old_hash
        assert fingerprint.visual_color_hash is None
        assert fingerprint.visual_region_hashes is None
        assert fingerprint.sha256 == "a" * 64
        assert db.query(PhotoVisualBucket).filter_by(photo_id=photo_id).count() == 0
        assert db.get(ScanItem, item_id).status == "complete"


def test_active_inbox_match_does_not_restore_removed_library_photo(
    inbox_client, monkeypatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    library_path = photo_root / "removed.jpg"
    inbox_path = inbox_root / "incoming.jpg"
    library_path.write_bytes(b"library original")
    inbox_path.write_bytes(b"inbox original")
    monkeypatch.setattr(main, "mark_source_inventory_stale", lambda *_args: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        inbox_scan = InboxScan(status="scanning", items_total=1)
        db.add_all([source, inbox_scan])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(library_path),
            file_name=library_path.name,
            availability="available",
        )
        db.add(photo)
        db.flush()
        photo_id = photo.id
        stale_candidate = Photo(
            id=photo.id,
            source_id=source.id,
            file_path=photo.file_path,
            file_name=photo.file_name,
        )
        inbox_item = InboxItem(
            scan_id=inbox_scan.id,
            relative_path=inbox_path.name,
            file_name=inbox_path.name,
            file_size=inbox_path.stat().st_size,
            modified_ns=inbox_path.stat().st_mtime_ns,
            sha256="c" * 64,
            visual_hash=":".join(["0000000000000000"] * 8),
            visual_color_hash="11" * 24,
            status="matching",
        )
        db.add(inbox_item)
        db.flush()
        scan_item = ScanItem(
            scan_type="inbox",
            scan_id=inbox_scan.id,
            item_kind="match",
            relative_path=inbox_item.relative_path,
            file_path=str(inbox_path),
            status="processing",
        )
        db.add_all(
            [
                PhotoFingerprint(
                    photo_id=photo_id,
                    file_size=library_path.stat().st_size,
                    modified_ns=library_path.stat().st_mtime_ns,
                    sha256="a" * 64,
                    visual_hash=":".join(["0000000000000000"] * 8),
                    visual_color_hash="11" * 24,
                    visual_region_hashes="[]",
                ),
                scan_item,
            ]
        )
        db.commit()
        inbox_item_id = inbox_item.id
        scan_item_id = scan_item.id
        inbox_scan_id = inbox_scan.id

    monkeypatch.setattr(
        tasks,
        "_visual_candidates",
        lambda *_args, **_kwargs: [(stale_candidate, 0)],
    )

    removal_response = client.delete(f"/api/photos/{photo_id}")
    assert removal_response.status_code == 200

    tasks.process_inbox_match.run(str(scan_item_id), str(inbox_scan_id))

    with test_session() as db:
        inbox_item = db.get(InboxItem, inbox_item_id)
        assert inbox_item.status == "unmatched"
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == inbox_item_id)
        ) is None
        assert db.get(Photo, photo_id) is None


def test_inbox_scan_does_not_backfill_missing_library_fingerprint(
    inbox_client, monkeypatch
) -> None:
    _, test_session, photo_root, inbox_root = inbox_client
    original = photo_root / "restored-original.jpg"
    _visual_fixture().save(original, quality=95)
    with Image.open(original) as source_image:
        source_image.transpose(Image.Transpose.ROTATE_90).resize(
            (180, 240), Image.Resampling.LANCZOS
        ).save(inbox_root / "rotated-copy.jpg", quality=78)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="missing",
        )
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.commit()
        photo_id = photo.id
        scan_id = scan.id

    original_sha256_file = tasks._sha256_file

    def reject_library_reads(path: Path) -> str:
        if path == original:
            raise AssertionError("Inbox scan must not read Library originals")
        return original_sha256_file(path)

    monkeypatch.setattr(tasks, "_sha256_file", reject_library_reads)
    tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        fingerprint = db.get(PhotoFingerprint, photo_id)
        item = db.scalar(select(InboxItem).where(InboxItem.scan_id == scan_id))
        assert fingerprint is None
        assert item.status == "unmatched"
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == item.id)
        ) is None
        assert db.get(Photo, photo_id).availability == "missing"


def test_explicit_library_scan_refreshes_incomplete_fingerprint(inbox_client) -> None:
    _, test_session, photo_root, _ = inbox_client
    original = photo_root / "legacy-library-photo.jpg"
    _visual_fixture().save(original, quality=95)
    file_stat = original.stat()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            file_size=file_stat.st_size,
            modified_at=datetime.fromtimestamp(file_stat.st_mtime),
            availability="available",
            processing_status="complete",
        )
        db.add(photo)
        db.flush()
        preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
        create_thumbnail(original, preview_path)
        old_visual_hash = ":".join(["0" * 16] * 8)
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=file_stat.st_size,
                modified_ns=file_stat.st_mtime_ns,
                sha256="0" * 64,
                visual_hash=old_visual_hash,
            )
        )
        scan = Scan(source_id=source.id, status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path=original.name,
            file_path=str(original),
            photo_id=photo.id,
        )
        db.add(item)
        db.commit()
        photo_id = photo.id
        scan_id = scan.id
        item_id = item.id

    tasks.process_library_item.run(str(item_id), str(scan_id))

    with test_session() as db:
        job = db.scalar(
            select(PhotoJob).where(
                PhotoJob.scan_id == scan_id, PhotoJob.photo_id == photo_id
            )
        )
        assert job is not None
        assert job.status == "queued"

    tasks.process_photo.run(str(job.id))

    with test_session() as db:
        fingerprint = db.get(PhotoFingerprint, photo_id)
        assert fingerprint.sha256 == tasks._sha256_file(original)
        assert fingerprint.visual_hash != old_visual_hash
        assert fingerprint.visual_color_hash is not None
        assert fingerprint.visual_region_hashes is not None
        assert db.query(PhotoVisualBucket).filter_by(photo_id=photo_id).count() > 0


def test_inbox_analysis_queues_matching_immediately_from_stored_fingerprints(
    inbox_client, monkeypatch
) -> None:
    _, test_session, photo_root, inbox_root = inbox_client
    monkeypatch.setattr(tasks, "_set_active_task_stage", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(tasks, "_update_active_task", lambda *_args, **_kwargs: None)
    original = photo_root / "photo.jpg"
    _visual_fixture().save(original, quality=95)
    inbox_path = inbox_root / "photo.jpg"
    inbox_path.write_bytes(original.read_bytes())
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="available",
        )
        scan = InboxScan(
            status="scanning",
            items_total=1,
            traversal_complete=True,
        )
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=original.stat().st_size,
                modified_ns=original.stat().st_mtime_ns,
                sha256=tasks._sha256_file(original),
            )
        )
        file_item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="photo.jpg",
            file_path=str(inbox_path),
        )
        db.add(file_item)
        db.commit()
        scan_id = scan.id
        file_item_id = file_item.id

    queued_match_tasks = []

    def queue_match(args, task_id, **options):
        queued_match_tasks.append((args, task_id, options))

    monkeypatch.setattr(
        tasks.process_inbox_match,
        "apply_async",
        queue_match,
    )

    tasks.process_inbox_item.run(str(file_item_id), str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        file_item = db.get(ScanItem, file_item_id)
        inbox_item = db.scalar(
            select(InboxItem).where(InboxItem.scan_id == scan_id)
        )
        match_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match",
            )
        )
        assert file_item.status == "complete"
        assert inbox_item.status == "matching"
        assert match_item.status == "queued"
        assert scan.catalog_photos_total == 0
        assert scan.catalog_photos_finished == 0
        assert scan.items_total == 2
        assert scan.items_finished == 1
        assert scan.items_failed == 0
        assert scan.status == "scanning"
        assert len(queued_match_tasks) == 1
        assert queued_match_tasks[0][2]["priority"] == tasks.INBOX_MATCH_PRIORITY
        assert tasks.celery_app.conf.task_default_priority == 5
        assert tasks.celery_app.conf.broker_transport_options["priority_steps"] == [
            0,
            1,
            5,
            9,
        ]
        assert (
            tasks.celery_app.conf.broker_transport_options["queue_order_strategy"]
            == "priority"
        )

    tasks.process_inbox_match.run(*queued_match_tasks[0][0])

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        inbox_item = db.scalar(
            select(InboxItem).where(InboxItem.scan_id == scan_id)
        )
        match_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match",
            )
        )
        match = db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == inbox_item.id)
        )
        assert match_item.status == "complete"
        assert scan.items_total == 2
        assert scan.items_finished == 2
        assert scan.items_failed == 0
        assert scan.status == "completed"
        assert inbox_item.status == "exact_duplicate"
        assert match.photo_id == db.scalar(
            select(Photo.id).where(Photo.file_path == str(original))
        )


def test_paused_workers_leave_inbox_items_queued(inbox_client, monkeypatch) -> None:
    _, test_session, _, _ = inbox_client

    class PausedRedis:
        def get(self, key):
            return "1" if key == "workers:paused" else None

    def retry_paused(**_kwargs):
        raise Retry("workers are paused")

    monkeypatch.setattr(tasks, "control_redis", PausedRedis())
    monkeypatch.setattr(tasks.process_inbox_item, "retry", retry_paused)
    with test_session() as db:
        scan = InboxScan(status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="photo.jpg",
            file_path="/inbox/photo.jpg",
            status="processing",
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        item_id = item.id

    with pytest.raises(Retry):
        tasks.process_inbox_item.run(str(item_id), str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        item = db.get(ScanItem, item_id)
        assert item.status == "queued"
        assert scan.items_finished == 0
        assert scan.items_failed == 0
        assert scan.status == "scanning"


def test_paused_workers_leave_inbox_match_tasks_queued(
    inbox_client, monkeypatch
) -> None:
    _, test_session, _, _ = inbox_client

    class PausedRedis:
        def get(self, key):
            return "1" if key == "workers:paused" else None

    def retry_paused(**_kwargs):
        raise Retry("workers are paused")

    monkeypatch.setattr(tasks, "control_redis", PausedRedis())
    monkeypatch.setattr(tasks.process_inbox_match, "retry", retry_paused)
    with test_session() as db:
        scan = InboxScan(status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="match",
            relative_path="photo.jpg",
            file_path="/inbox/photo.jpg",
            status="processing",
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        item_id = item.id

    with pytest.raises(Retry):
        tasks.process_inbox_match.run(str(item_id), str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        item = db.get(ScanItem, item_id)
        assert item.status == "queued"
        assert scan.items_finished == 0
        assert scan.items_failed == 0
        assert scan.status == "scanning"


def test_inbox_file_change_after_analysis_fails_matching(inbox_client, monkeypatch) -> None:
    _, test_session, _, inbox_root = inbox_client
    inbox_path = inbox_root / "photo.jpg"
    _visual_fixture().save(inbox_path, quality=95)
    with test_session() as db:
        scan = InboxScan(status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="photo.jpg",
            file_path=str(inbox_path),
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        file_item_id = item.id

    queued = []
    monkeypatch.setattr(
        tasks.process_inbox_match,
        "apply_async",
        lambda args, task_id, **_options: queued.append(args),
    )
    tasks.process_inbox_item.run(str(file_item_id), str(scan_id))
    inbox_path.write_bytes(inbox_path.read_bytes() + b"changed")

    assert len(queued) == 1
    with pytest.raises(OSError, match="Inbox file changed after it was analyzed"):
        tasks.process_inbox_match.run(*queued[0])

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        inbox_item = db.scalar(
            select(InboxItem).where(InboxItem.scan_id == scan_id)
        )
        match_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match",
            )
        )
        assert inbox_item.status == "match_failed"
        assert "changed after it was analyzed" in inbox_item.error
        assert match_item.status == "failed"
        assert scan.items_failed == 1


def test_inbox_match_enqueue_failure_is_visible_on_item(inbox_client, monkeypatch) -> None:
    _, test_session, _, inbox_root = inbox_client
    inbox_path = inbox_root / "photo.jpg"
    _visual_fixture().save(inbox_path, quality=95)
    with test_session() as db:
        scan = InboxScan(status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="file",
            relative_path="photo.jpg",
            file_path=str(inbox_path),
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        file_item_id = item.id

    def fail_enqueue(*_args, **_kwargs):
        raise RuntimeError("broker unavailable")

    monkeypatch.setattr(tasks.process_inbox_match, "apply_async", fail_enqueue)
    tasks.process_inbox_item.run(str(file_item_id), str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        inbox_item = db.scalar(
            select(InboxItem).where(InboxItem.scan_id == scan_id)
        )
        match_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match",
            )
        )
        assert inbox_item.status == "match_failed"
        assert "Could not enqueue Library match: broker unavailable" in inbox_item.error
        assert match_item.status == "failed"
        assert scan.items_failed == 1


def test_inbox_scan_tracks_and_reconciles_unsupported_files(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    unsupported_file = inbox_root / "clip.XYZ"
    extensionless = inbox_root / "README"
    unsupported_file.write_bytes(b"unsupported bytes")
    extensionless.write_bytes(b"no suffix")

    with test_session() as db:
        stale = UnsupportedFile(
            location="inbox",
            relative_path="gone.wav",
            extension=".wav",
            file_size=10,
            modified_ns=0,
            last_seen_scan_id=uuid4(),
        )
        first_scan = InboxScan(status="queued")
        db.add_all([stale, first_scan])
        db.commit()
        first_scan_id = first_scan.id

    tasks.scan_inbox.run(str(first_scan_id))

    with test_session() as db:
        records = {
            record.relative_path: record
            for record in db.query(UnsupportedFile).filter_by(location="inbox").all()
        }
        assert set(records) == {"clip.XYZ", "README"}
        assert records["clip.XYZ"].extension == ".xyz"
        assert records["clip.XYZ"].file_size == len(b"unsupported bytes")
        assert records["README"].extension is None
        assert records["README"].file_size == len(b"no suffix")
        second_scan = InboxScan(status="queued")
        db.add(second_scan)
        db.commit()
        second_scan_id = second_scan.id

    unsupported_file.unlink()
    tasks.scan_inbox.run(str(second_scan_id))

    with test_session() as db:
        assert [
            record.relative_path
            for record in db.query(UnsupportedFile).filter_by(location="inbox").all()
        ] == ["README"]

    response = client.get("/api/unsupported-files?location=inbox&no_extension=true")
    assert response.status_code == 200
    assert response.json()["total"] == 1
    assert response.json()["items"][0]["relative_path"] == "README"


def test_video_inbox_uses_dedicated_queue_and_matches_exact_bytes_only(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    _mock_video_analysis(monkeypatch)
    original_bytes = b"exact video bytes"
    original_path = photo_root / "original.mov"
    incoming_path = inbox_root / "copy.MOV"
    original_path.write_bytes(original_bytes)
    incoming_path.write_bytes(original_bytes)
    queued_options = []
    monkeypatch.setattr(
        tasks.process_inbox_item,
        "apply_async",
        lambda args, task_id=None, **kwargs: queued_options.append(kwargs),
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original_path),
            file_name=original_path.name,
            file_size=len(original_bytes),
            availability="available",
            is_video=True,
        )
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=len(original_bytes),
                modified_ns=original_path.stat().st_mtime_ns,
                sha256=tasks._sha256_file(original_path),
            )
        )
        photo_id = photo.id
        scan_id = scan.id
        db.commit()

    hash_file = tasks._sha256_file

    def hash_inbox_only(path: Path) -> str:
        assert not path.is_relative_to(photo_root)
        return hash_file(path)

    monkeypatch.setattr(tasks, "_sha256_file", hash_inbox_only)
    tasks.scan_inbox.run(str(scan_id))

    assert queued_options == [{"queue": tasks.VIDEO_QUEUE}]
    with test_session() as db:
        scan_item = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "file",
            )
        )
        scan_item_id = scan_item.id
    tasks.process_inbox_item.run(str(scan_item_id), str(scan_id))
    with test_session() as db:
        item = db.scalar(select(InboxItem).where(InboxItem.scan_id == scan_id))
        item_id = item.id

    result = client.get(f"/api/inbox?scan_id={scan_id}").json()
    item_result = result["items"][0]
    assert item_result["is_video"] is True
    assert item_result["status"] == "exact_duplicate"
    assert item_result["video_duration_seconds"] == 18.5
    assert item_result["video_codec"] == "h264"
    assert item_result["video_frame_count"] == 3
    assert item_result["visual_matches"] == []
    assert item_result["matches"][0]["id"] == str(photo_id)
    assert incoming_path.read_bytes() == original_bytes
    assert original_path.read_bytes() == original_bytes
    for frame_index in range(3):
        response = client.get(
            f"/api/inbox/items/{item_id}/storyboard/{frame_index}"
        )
        assert response.status_code == 200
        assert response.headers["content-type"] == "image/jpeg"
    assert client.get(
        f"/api/inbox/items/{item_id}/storyboard/3"
    ).status_code == 404


def test_video_photo_jobs_use_dedicated_queue_and_store_exact_fingerprint(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, test_session, photo_root, _inbox_root = inbox_client
    _mock_video_analysis(monkeypatch)
    source_path = photo_root / "clip.m4v"
    original_bytes = b"source video remains unchanged"
    source_path.write_bytes(original_bytes)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(source_path),
            file_name=source_path.name,
            is_video=True,
            processing_status="queued",
        )
        scan = Scan(source_id=source.id, status="scanning", jobs_total=1)
        db.add_all([photo, scan])
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.flush()
        photo_id = photo.id
        job_id = job.id
        db.commit()

    queue_options = []
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda args, task_id=None, **kwargs: queue_options.append(kwargs),
    )
    with test_session() as db:
        tasks.enqueue_photo_job(db.get(PhotoJob, job_id), db.get(Photo, photo_id))
    assert queue_options == [{"queue": tasks.VIDEO_QUEUE}]

    tasks.process_photo.run(str(job_id))

    with test_session() as db:
        photo = db.get(Photo, photo_id)
        fingerprint = db.get(PhotoFingerprint, photo_id)
        job = db.get(PhotoJob, job_id)
        assert photo.is_video is True
        assert photo.video_duration_seconds == 18.5
        assert photo.video_codec == "h264"
        assert photo.video_frame_count == 3
        assert photo.width == 640
        assert photo.height == 480
        assert photo.processing_status == "complete"
        assert job.status == "complete"
        assert fingerprint.sha256 == tasks._sha256_file(source_path)
        assert fingerprint.visual_hash is None
        assert fingerprint.visual_color_hash is None
        assert fingerprint.visual_region_hashes is None
        assert fingerprint.storyboard_fingerprints is not None
        assert len(fingerprint.storyboard_fingerprints) < 1800
        assert len(json.loads(fingerprint.storyboard_fingerprints)) == 7
        assert db.scalar(select(PhotoVisualBucket.photo_id)) is None
    assert source_path.read_bytes() == original_bytes


def test_video_storyboard_fingerprints_suggest_possible_match(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    _mock_video_analysis(monkeypatch)
    original_path = photo_root / "library.mov"
    incoming_path = inbox_root / "reencoded.mov"
    original_bytes = b"library video bytes"
    incoming_bytes = b"re-encoded video bytes"
    original_path.write_bytes(original_bytes)
    incoming_path.write_bytes(incoming_bytes)

    storyboard_dir = tmp_path / "library-storyboard"
    storyboard_dir.mkdir()
    frame_paths = []
    for frame_index in range(tasks.VIDEO_MATCH_SAMPLE_COUNT):
        frame_path = storyboard_dir / f"{frame_index}.jpg"
        _visual_fixture().save(frame_path, format="JPEG")
        frame_paths.append(frame_path)
    library_storyboard_fingerprints = json.dumps(
        storyboard_visual_fingerprints(frame_paths)
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original_path),
            file_name=original_path.name,
            file_size=len(original_bytes),
            availability="available",
            is_video=True,
            video_frame_count=3,
        )
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=len(original_bytes),
                modified_ns=original_path.stat().st_mtime_ns,
                sha256=tasks._sha256_file(original_path),
                storyboard_fingerprints=library_storyboard_fingerprints,
            )
        )
        photo_id = photo.id
        scan_id = scan.id
        db.commit()

    hash_file = tasks._sha256_file

    def hash_inbox_only(path: Path) -> str:
        assert not path.is_relative_to(photo_root)
        return hash_file(path)

    monkeypatch.setattr(tasks, "_sha256_file", hash_inbox_only)
    tasks.scan_inbox.run(str(scan_id))

    result = client.get(f"/api/inbox?scan_id={scan_id}").json()
    item_result = result["items"][0]
    assert item_result["status"] == "possible_match"
    assert [
        match["photo"]["id"] for match in item_result["visual_matches"]
    ] == [str(photo_id)]
    assert original_path.read_bytes() == original_bytes
    assert incoming_path.read_bytes() == incoming_bytes
    with test_session() as db:
        item = db.scalar(select(InboxItem).where(InboxItem.scan_id == scan_id))
        assert item is not None
        assert item.storyboard_fingerprints is not None
        assert len(item.storyboard_fingerprints) < 1800
        assert len(json.loads(item.storyboard_fingerprints)) == 7


def test_video_match_retry_reanalyzes_stale_inbox_video_fingerprints(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    _mock_video_analysis(monkeypatch)
    library_path = photo_root / "library.mov"
    inbox_path = inbox_root / "ROOT" / "i00088.mov"
    library_path.write_bytes(b"library video bytes")
    inbox_path.parent.mkdir()
    inbox_path.write_bytes(b"re-encoded video bytes")
    storyboard_dir = inbox_root / "library-storyboard"
    storyboard_dir.mkdir()
    storyboard_fingerprints = []
    for frame_index in range(tasks.VIDEO_MATCH_SAMPLE_COUNT):
        frame_path = storyboard_dir / f"{frame_index}.jpg"
        _visual_fixture().save(frame_path, format="JPEG")
        storyboard_fingerprints.append(frame_path)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(library_path),
            file_name=library_path.name,
            availability="available",
            is_video=True,
        )
        scan = InboxScan(status="completed", traversal_complete=True)
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=library_path.stat().st_size,
                modified_ns=library_path.stat().st_mtime_ns,
                sha256=tasks._sha256_file(library_path),
                storyboard_fingerprints=json.dumps(
                    storyboard_visual_fingerprints(storyboard_fingerprints)
                ),
            )
        )
        item = InboxItem(
            scan_id=scan.id,
            relative_path="ROOT/i00088.mov",
            file_name=inbox_path.name,
            file_size=inbox_path.stat().st_size,
            modified_ns=inbox_path.stat().st_mtime_ns,
            sha256=tasks._sha256_file(inbox_path),
            status="matching",
            is_video=True,
        )
        db.add(item)
        db.flush()
        scan_item = ScanItem(
            scan_type="inbox",
            scan_id=scan.id,
            item_kind="match_retry",
            relative_path=item.relative_path,
            file_path=str(inbox_path),
            status="queued",
        )
        db.add(scan_item)
        db.flush()
        item.storyboard_fingerprints = json.dumps(
            [{"hash": "0000000000000000", "color": "11" * 24}] * 3
        )
        item_id = item.id
        scan_item_id = scan_item.id
        scan_id = scan.id
        photo_id = photo.id
        db.commit()

    tasks.process_inbox_match.run(str(scan_item_id), str(scan_id))

    result = client.get(f"/api/inbox?scan_id={scan_id}").json()
    item_result = next(
        item for item in result["items"] if item["id"] == str(item_id)
    )
    assert item_result["status"] == "possible_match"
    assert [
        match["photo"]["id"] for match in item_result["visual_matches"]
    ] == [str(photo_id)]
    with test_session() as db:
        item = db.get(InboxItem, item_id)
        assert item is not None
        assert item.storyboard_fingerprints is not None
        assert len(json.loads(item.storyboard_fingerprints)) == 7


def test_video_storyboard_match_requires_four_supporting_frames() -> None:
    matching_frame = {
        "hash": "0000000000000000",
        "color": "11" * 24,
        "informative": True,
    }
    different_frame = {
        "hash": "ffffffffffffffff",
        "color": "ff" * 24,
        "informative": True,
    }
    uninformative_frame = {**matching_frame, "informative": False}
    query = json.dumps([matching_frame] * 4 + [uninformative_frame] * 3)

    assert (
        tasks._video_storyboard_distance(
            query,
            json.dumps(
                [
                    matching_frame,
                    matching_frame,
                    matching_frame,
                    matching_frame,
                    different_frame,
                    *([uninformative_frame] * 2),
                ]
            ),
        )
        == (4, 0)
    )
    assert (
        tasks._video_storyboard_distance(
            query,
            json.dumps(
                [
                    matching_frame,
                    matching_frame,
                    different_frame,
                    *([uninformative_frame] * 4),
                ]
            ),
        )
        is None
    )
    assert tasks._video_storyboard_distance(query, json.dumps([matching_frame] * 3)) is None


def test_video_storyboard_match_accepts_strong_reencoded_frame_support() -> None:
    query = [
        {"hash": "0000000000000000", "color": "11" * 24, "informative": True}
        for _ in range(7)
    ]
    frame_distances = [1, 2, 3, 4, 12, 14, 16]
    catalog = [
        {
            "hash": f"{(1 << distance) - 1:016x}",
            "color": "11" * 24,
            "informative": True,
        }
        for distance in frame_distances
    ]

    assert tasks._video_storyboard_distance(json.dumps(query), json.dumps(catalog)) == (
        4,
        2,
    )


@pytest.mark.parametrize(
    "frame_distances",
    [
        [10, 12, 7, 4, 6, 6, 6],
        [10, 12, 6, 5, 5, 7, 7],
        [8, 5, 5, 5, 6, 4, 6],
        [4, 3, 6, 4, 6, 4, 10],
        [9, 6, 6, 9, 13, 13, 18],
    ],
)
def test_video_storyboard_match_rejects_observed_false_positive_scores(
    frame_distances: list[int],
) -> None:
    query = [
        {"hash": "0000000000000000", "color": "11" * 24, "informative": True}
        for _ in frame_distances
    ]
    catalog = [
        {
            "hash": f"{(1 << distance) - 1:016x}",
            "color": "11" * 24,
            "informative": True,
        }
        for distance in frame_distances
    ]

    assert tasks._video_storyboard_distance(json.dumps(query), json.dumps(catalog)) is None


def test_video_storyboard_match_ignores_black_frame_support(
    tmp_path: Path,
) -> None:
    informative_query = tmp_path / "informative-query.jpg"
    informative_catalog = tmp_path / "informative-catalog.jpg"
    black_frame = tmp_path / "black.jpg"
    _visual_fixture("#ddd8c8").save(informative_query, format="JPEG")
    _visual_fixture("#c0c5d0").save(informative_catalog, format="JPEG")
    Image.new("RGB", (320, 240), "black").save(black_frame, format="JPEG")

    query_paths = [
        informative_query,
        *([black_frame] * (tasks.VIDEO_MATCH_SAMPLE_COUNT - 1)),
    ]
    catalog_paths = [
        informative_catalog,
        *([black_frame] * (tasks.VIDEO_MATCH_SAMPLE_COUNT - 1)),
    ]
    query = storyboard_visual_fingerprints(query_paths)
    catalog = storyboard_visual_fingerprints(catalog_paths)

    assert sum(frame["informative"] is True for frame in query) == 1
    assert sum(frame["informative"] is True for frame in catalog) == 1
    assert tasks._video_storyboard_distance(
        json.dumps(query), json.dumps(catalog)
    ) is None


def test_video_visual_candidates_are_available_video_only_and_limited(
    inbox_client,
) -> None:
    _client, test_session, photo_root, _inbox_root = inbox_client
    original_bytes = b"library clip"
    first = {"hash": "0000000000000000", "color": "11" * 24, "informative": True}
    second = {"hash": "1111111111111111", "color": "22" * 24, "informative": True}
    third = {"hash": "2222222222222222", "color": "33" * 24, "informative": True}
    storyboard_fingerprints = json.dumps(
        [first, second, third, first, second, third, first]
    )
    candidates = []
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        for index in range(7):
            path = photo_root / f"video-{index}.mov"
            path.write_bytes(original_bytes)
            photo = Photo(
                source_id=source.id,
                file_path=str(path),
                file_name=path.name,
                availability="available" if index < 6 else "offline",
                is_video=True,
            )
            db.add(photo)
            db.flush()
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=len(original_bytes),
                    modified_ns=path.stat().st_mtime_ns,
                    sha256=tasks._sha256_file(path),
                    storyboard_fingerprints=storyboard_fingerprints,
                )
            )
            candidates.append(photo.id)
        image_path = photo_root / "still.jpg"
        image_path.write_bytes(original_bytes)
        still = Photo(
            source_id=source.id,
            file_path=str(image_path),
            file_name=image_path.name,
            availability="available",
            is_video=False,
        )
        db.add(still)
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=still.id,
                file_size=len(original_bytes),
                modified_ns=image_path.stat().st_mtime_ns,
                sha256=tasks._sha256_file(image_path),
                storyboard_fingerprints=storyboard_fingerprints,
            )
        )
        db.commit()

        metrics: dict[str, int | float] = {}
        matches = tasks._video_visual_candidates(
            db, storyboard_fingerprints, metrics
        )

    assert [photo.id for photo, _distance in matches] == candidates[:5]
    assert metrics["visual_fingerprint_rows"] == 6
    assert metrics["visual_ranked_candidates"] == 6
    assert metrics["visual_fingerprint_scan_ms"] >= 0
    assert metrics["visual_candidate_scoring_ms"] >= 0
    assert metrics["visual_candidate_photo_load_ms"] >= 0


def test_video_visual_candidates_reject_extreme_duration_mismatch(
    inbox_client,
) -> None:
    _client, test_session, photo_root, _inbox_root = inbox_client
    frame = {
        "hash": "0000000000000000",
        "color": "11" * 24,
        "informative": True,
    }
    fingerprints = json.dumps([frame] * tasks.VIDEO_MATCH_SAMPLE_COUNT)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        path = photo_root / "short-video.mov"
        photo = Photo(
            source_id=source.id,
            file_path=str(path),
            file_name=path.name,
            availability="available",
            is_video=True,
            video_duration_seconds=2.6,
        )
        db.add(photo)
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=1,
                modified_ns=0,
                sha256="0" * 64,
                storyboard_fingerprints=fingerprints,
            )
        )
        db.flush()

        assert tasks._video_visual_candidates(
            db, fingerprints, query_duration_seconds=284.33
        ) == []
        candidates = tasks._video_visual_candidates(
            db, fingerprints, query_duration_seconds=10.0
        )

    assert [candidate.id for candidate, _distance in candidates] == [photo.id]


def test_incomplete_inbox_scan_does_not_reconcile_unsupported_files(
    inbox_client, monkeypatch
) -> None:
    _, test_session, photo_root, inbox_root = inbox_client
    with test_session() as db:
        scan = InboxScan(status="queued")
        db.add_all(
            [
                scan,
                UnsupportedFile(
                    location="inbox",
                    relative_path="unseen.avi",
                    extension=".avi",
                    file_size=12,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id

    original_walk = tasks.os.walk

    def incomplete_walk(path, *args, **kwargs):
        if Path(path) == inbox_root:
            yield str(inbox_root), [], []
            kwargs["onerror"](PermissionError("scan traversal blocked"))
            return
        yield from original_walk(path, *args, **kwargs)

    monkeypatch.setattr(tasks.os, "walk", incomplete_walk)
    with pytest.raises(PermissionError, match="scan traversal blocked"):
        tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        assert db.get(InboxScan, scan_id).status == "failed"
        assert db.query(UnsupportedFile).filter_by(relative_path="unseen.avi").one()


def test_inbox_scan_endpoint_prevents_parallel_scans(inbox_client, monkeypatch) -> None:
    client, _, _, _ = inbox_client
    monkeypatch.setattr(main.scan_inbox, "apply_async", lambda args: None)

    first = client.post("/api/inbox/scans")
    second = client.post("/api/inbox/scans")

    assert first.status_code == 202
    assert first.json()["status"] == "queued"
    assert second.status_code == 409


def test_inbox_scan_archives_existing_trash_before_scan(inbox_client, monkeypatch) -> None:
    client, test_session, _, inbox_root = inbox_client
    trash_root = main.settings.trash_root
    existing_archive = trash_root / "trash-20240101-000000"
    existing_archive.mkdir(parents=True)
    (existing_archive / "old.jpg").write_bytes(b"old archive")

    incoming = inbox_root / "trip" / "copy.jpg"
    incoming.parent.mkdir()
    incoming.write_bytes(b"inbox file")
    trashed = trash_root / "trip" / "copy.jpg"
    trashed.parent.mkdir(parents=True)
    trashed.write_bytes(b"trashed file")

    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="trip/copy.jpg",
            file_name="copy.jpg",
            status="exact_duplicate",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path=item.relative_path,
            trash_relative_path=item.relative_path,
            status="trashed",
        )
        db.add(action)
        db.commit()
        scan_id = scan.id
        item_id = item.id
        action_id = action.id

    preview = inbox_preview_path(tasks.settings.preview_root, item_id)
    preview.parent.mkdir(parents=True)
    preview.write_bytes(b"preview")
    queued = []
    monkeypatch.setattr(
        main.scan_inbox,
        "apply_async",
        lambda args: queued.append(args),
    )

    response = client.post("/api/inbox/scans")

    assert response.status_code == 202
    assert response.json()["status"] == "queued"
    assert len(queued) == 1
    assert incoming.read_bytes() == b"inbox file"
    assert existing_archive.exists()
    assert (existing_archive / "old.jpg").read_bytes() == b"old archive"
    archived_prefix = next(
        path.name for path in trash_root.iterdir() if path.name.startswith("trash-")
        and path.name != existing_archive.name
    )
    archived_path = trash_root / archived_prefix / "trip" / "copy.jpg"
    assert archived_path.read_bytes() == b"trashed file"
    assert not (trash_root / "trip").exists()
    assert not preview.exists()
    with test_session() as db:
        assert db.get(InboxScan, scan_id).status == "completed"
        assert db.get(InboxItem, item_id) is None
        assert db.get(InboxFileAction, action_id) is None
        assert db.scalar(select(func.count()).select_from(InboxScan)) == 2


@pytest.mark.parametrize("action_status", ["moving", "restoring"])
def test_inbox_scan_waits_for_active_trash_action(
    inbox_client, monkeypatch, action_status: str
) -> None:
    client, test_session, _, _ = inbox_client
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="trip/copy.jpg",
            file_name="copy.jpg",
            status="exact_duplicate",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path=item.relative_path,
            status=action_status,
        )
        db.add(action)
        db.commit()
        item_id = item.id
        action_id = action.id

    queued = []
    monkeypatch.setattr(
        main.scan_inbox,
        "apply_async",
        lambda args: queued.append(args),
    )

    response = client.post("/api/inbox/scans")

    assert response.status_code == 409
    assert (
        "Wait for the active Inbox Trash or restore action"
        in response.json()["detail"]
    )
    assert queued == []
    with test_session() as db:
        assert db.get(InboxItem, item_id) is not None
        assert db.get(InboxFileAction, action_id).status == action_status


def test_inbox_scan_clears_previous_records_when_trash_is_empty(
    inbox_client, monkeypatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    trash_root = main.settings.trash_root
    trash_root.mkdir(parents=True, exist_ok=True)
    trash_metadata = trash_root / ".DS_Store"
    trash_metadata.write_bytes(b"macOS metadata")
    incoming = inbox_root / "trip" / "copy.jpg"
    incoming.parent.mkdir()
    _visual_fixture().save(incoming, format="JPEG", quality=90)
    original_bytes = incoming.read_bytes()

    with test_session() as db:
        old_scan = InboxScan(status="completed")
        source = Source(root_path=str(photo_root))
        db.add_all([old_scan, source])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "catalog.jpg"),
            file_name="catalog.jpg",
            file_size=1,
            availability="available",
        )
        old_item = InboxItem(
            scan_id=old_scan.id,
            relative_path="trip/copy.jpg",
            file_name="copy.jpg",
            status="exact_duplicate",
        )
        db.add_all([photo, old_item])
        db.flush()
        action = InboxFileAction(
            inbox_item_id=old_item.id,
            relative_path=old_item.relative_path,
            trash_relative_path=old_item.relative_path,
            status="trashed",
        )
        match = InboxMatch(inbox_item_id=old_item.id, photo_id=photo.id)
        db.add_all([action, match])
        db.commit()
        old_item_id = old_item.id
        action_id = action.id

    old_preview = inbox_preview_path(tasks.settings.preview_root, old_item_id)
    old_preview.parent.mkdir(parents=True)
    old_preview.write_bytes(b"old preview")

    monkeypatch.setattr(
        main.scan_inbox,
        "apply_async",
        lambda args: tasks.scan_inbox.run(*args),
    )

    response = client.post("/api/inbox/scans")

    assert response.status_code == 202
    assert incoming.read_bytes() == original_bytes
    archived_entries = [
        path for path in trash_root.iterdir() if path.name.startswith("trash-")
    ]
    assert len(archived_entries) == 1
    assert (archived_entries[0] / ".DS_Store").read_bytes() == b"macOS metadata"
    assert not trash_metadata.exists()
    assert not old_preview.exists()
    inbox_response = client.get("/api/inbox")
    assert inbox_response.status_code == 200
    assert inbox_response.json()["scan"]["status"] == "completed"
    assert len(inbox_response.json()["items"]) == 1
    assert inbox_response.json()["items"][0]["relative_path"] == "trip/copy.jpg"
    assert inbox_response.json()["items"][0]["id"] != str(old_item_id)
    with test_session() as db:
        assert db.get(InboxItem, old_item_id) is None
        assert db.get(InboxFileAction, action_id) is None
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == old_item_id)
        ) is None


def test_inbox_stale_scan_can_be_recovered(inbox_client, monkeypatch) -> None:
    client, test_session, _, _ = inbox_client
    with test_session() as db:
        scan = InboxScan(
            status="scanning",
            created_at=tasks.utc_now() - timedelta(minutes=20),
        )
        db.add(scan)
        db.commit()
        old_scan_id = scan.id

    queued = []
    monkeypatch.setattr(
        main.scan_inbox,
        "apply_async",
        lambda args: queued.append(args),
    )

    inbox_response = client.get("/api/inbox")
    assert inbox_response.status_code == 200
    old_scan = inbox_response.json()["scan"]
    assert old_scan["recovery_available"] is True
    assert old_scan["task_state"] == "stale_queue"

    response = client.post(f"/api/inbox/scans/{old_scan_id}/recover")
    assert response.status_code == 202
    replacement = response.json()
    assert replacement["status"] == "queued"
    assert replacement["id"] != str(old_scan_id)
    assert queued == [[replacement["id"]]]

    with test_session() as db:
        interrupted_scan = db.get(InboxScan, old_scan_id)
        assert interrupted_scan.status == "failed"
        assert "marked interrupted" in interrupted_scan.error
        assert db.get(InboxScan, UUID(replacement["id"])).status == "queued"


def test_inbox_stale_scan_recovery_preserves_live_task(inbox_client, monkeypatch) -> None:
    client, test_session, _, _ = inbox_client
    with test_session() as db:
        scan = InboxScan(
            status="scanning",
            created_at=tasks.utc_now() - timedelta(minutes=20),
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id

    class ActiveTaskRedis:
        def scan_iter(self, pattern):
            if pattern == "workers:heartbeat:*":
                return ["workers:heartbeat:worker-one"]
            if pattern == "workers:active:*":
                return ["workers:active:worker-one:active-scan"]
            return []

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": tasks.utc_now().isoformat()}
            if key == "workers:active:worker-one:active-scan":
                return {
                    "task_name": "app.scan_inbox",
                    "scan_id": str(scan_id),
                    "stage": "Scanning inbox files",
                }
            return {}

    monkeypatch.setattr(main, "control_redis", ActiveTaskRedis())
    inbox_response = client.get("/api/inbox")
    assert inbox_response.json()["scan"]["recovery_available"] is False
    assert inbox_response.json()["scan"]["task_state"] == "active"

    response = client.post(f"/api/inbox/scans/{scan_id}/recover")
    assert response.status_code == 409
    with test_session() as db:
        assert db.get(InboxScan, scan_id).status == "scanning"


def test_inbox_items_can_page_each_match_status_during_scan(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    relative_paths = (
        "a-exact.jpg",
        "b-exact.jpg",
        "c-possible.jpg",
        "d-possible.jpg",
        "e-unmatched.jpg",
        "f-damaged.jpg",
    )
    for path in relative_paths:
        (inbox_root / path).write_bytes(b"inbox file")
    with test_session() as db:
        scan = InboxScan(status="scanning")
        db.add(scan)
        db.flush()
        db.add_all(
            [
                InboxItem(
                    scan_id=scan.id,
                    relative_path=path,
                    file_name=path,
                    status=status,
                )
                for path, status in (
                    ("a-exact.jpg", "exact_duplicate"),
                    ("b-exact.jpg", "exact_duplicate"),
                    ("c-possible.jpg", "possible_match"),
                    ("d-possible.jpg", "possible_match"),
                    ("e-unmatched.jpg", "unmatched"),
                    ("f-damaged.jpg", "damaged"),
                )
            ]
        )
        db.commit()
        scan_id = scan.id

    exact_page = client.get(
        f"/api/inbox?scan_id={scan_id}&status=exact_duplicate&limit=1&offset=1"
    )
    possible_page = client.get(
        f"/api/inbox?scan_id={scan_id}&status=possible_match&limit=1&offset=1"
    )
    unmatched_page = client.get(
        f"/api/inbox?scan_id={scan_id}&status=unmatched"
    )
    damaged_page = client.get(
        f"/api/inbox?scan_id={scan_id}&status=damaged"
    )
    first_all_page = client.get(
        f"/api/inbox?scan_id={scan_id}&limit=2&offset=0"
    )
    last_all_page = client.get(
        f"/api/inbox?scan_id={scan_id}&limit=2&offset=4"
    )
    empty_all_page = client.get(
        f"/api/inbox?scan_id={scan_id}&limit=2&offset=6"
    )

    assert exact_page.status_code == 200
    assert [item["relative_path"] for item in exact_page.json()["items"]] == [
        "b-exact.jpg"
    ]
    assert exact_page.json()["scan"]["exact_matches"] == 2
    assert exact_page.json()["scan"]["possible_matches"] == 2
    assert possible_page.status_code == 200
    assert [item["relative_path"] for item in possible_page.json()["items"]] == [
        "d-possible.jpg"
    ]
    assert [item["relative_path"] for item in unmatched_page.json()["items"]] == [
        "e-unmatched.jpg"
    ]
    assert [item["relative_path"] for item in damaged_page.json()["items"]] == [
        "f-damaged.jpg"
    ]
    assert first_all_page.json()["scan"]["total_items"] == 6
    assert [item["relative_path"] for item in first_all_page.json()["items"]] == [
        "a-exact.jpg",
        "b-exact.jpg",
    ]
    assert [item["relative_path"] for item in last_all_page.json()["items"]] == [
        "e-unmatched.jpg",
        "f-damaged.jpg",
    ]
    assert empty_all_page.json()["items"] == []

    (inbox_root / "z-unmatched.jpg").write_bytes(b"inbox file")
    with test_session() as db:
        db.add(
            InboxItem(
                scan_id=scan_id,
                relative_path="z-unmatched.jpg",
                file_name="z-unmatched.jpg",
                status="unmatched",
            )
        )
        db.commit()
    changed_total_page = client.get(
        f"/api/inbox?scan_id={scan_id}&limit=2&offset=6"
    )
    assert changed_total_page.json()["scan"]["total_items"] == 7
    assert [item["relative_path"] for item in changed_total_page.json()["items"]] == [
        "z-unmatched.jpg"
    ]


def _add_unmatched_match_retry_candidate(db, inbox_root: Path, scan_id, relative_path: str):
    path = inbox_root / relative_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"saved inbox analysis")
    file_stat = path.stat()
    inbox_item = InboxItem(
        scan_id=scan_id,
        relative_path=relative_path,
        file_name=path.name,
        file_size=file_stat.st_size,
        modified_ns=file_stat.st_mtime_ns,
        sha256="a" * 64,
        status="unmatched",
    )
    scan_item = ScanItem(
        scan_type="inbox",
        scan_id=scan_id,
        item_kind="match",
        relative_path=relative_path,
        file_path=str(path),
        status="complete",
    )
    db.add_all([inbox_item, scan_item])
    return inbox_item, scan_item


def test_unmatched_inbox_item_can_retry_matching_against_updated_library_index(
    inbox_client,
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    file_path = inbox_root / "new-match.jpg"
    file_path.write_bytes(b"saved inbox analysis")
    file_stat = file_path.stat()
    sha256 = "a" * 64
    retry_created_at = datetime(2000, 1, 1)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        db.add_all([source, scan])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "new-original.jpg"),
            file_name="new-original.jpg",
            availability="available",
        )
        db.add(photo)
        db.flush()
        db.add_all(
            [
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=123,
                    modified_ns=456,
                    sha256=sha256,
                ),
                InboxItem(
                    scan_id=scan.id,
                    relative_path="new-match.jpg",
                    file_name="new-match.jpg",
                    file_size=file_stat.st_size,
                    modified_ns=file_stat.st_mtime_ns,
                    sha256=sha256,
                    status="unmatched",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan.id,
                    item_kind="match",
                    relative_path="new-match.jpg",
                    file_path=str(file_path),
                    status="complete",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan.id,
                    item_kind="match_retry",
                    relative_path="new-match.jpg",
                    file_path=str(file_path),
                    status="complete",
                    created_at=retry_created_at,
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        photo_id = photo.id
        retry_task_id = db.scalar(
            select(ScanItem.id).where(
                ScanItem.scan_id == scan.id,
                ScanItem.item_kind == "match_retry",
            )
        )
        inbox_item_id = db.scalar(
            select(InboxItem.id).where(InboxItem.relative_path == "new-match.jpg")
        )

    response = client.post(f"/api/inbox/items/{inbox_item_id}/retry-match")

    assert response.status_code == 202
    assert response.json()["queued"] is True
    with test_session() as db:
        inbox_item = db.get(InboxItem, inbox_item_id)
        assert inbox_item.status == "exact_duplicate"
        assert db.scalar(
            select(InboxMatch).where(
                InboxMatch.inbox_item_id == inbox_item_id,
                InboxMatch.photo_id == photo_id,
            )
        )
        scan = db.get(InboxScan, scan_id)
        assert scan.items_total == 2
        assert scan.items_finished == 2
        assert db.get(ScanItem, retry_task_id).created_at > retry_created_at

    duplicate_response = client.post(f"/api/inbox/items/{inbox_item_id}/retry-match")
    assert duplicate_response.status_code == 409


@pytest.mark.parametrize("new_candidate_found", [False, True])
def test_possible_inbox_item_can_be_rematched(
    inbox_client, monkeypatch: pytest.MonkeyPatch, new_candidate_found: bool
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        db.add_all([source, scan])
        db.flush()
        item, _original_task = _add_unmatched_match_retry_candidate(
            db, inbox_root, scan.id, "possible-rematch.jpg"
        )
        item.status = "possible_match"
        item.visual_hash = "0" * 16
        item.visual_color_hash = "11" * 24
        previous_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "previous.mov"),
            file_name="previous.mov",
            availability="available",
        )
        replacement_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "replacement.mov"),
            file_name="replacement.mov",
            availability="available",
        )
        db.add_all([previous_photo, replacement_photo])
        db.flush()
        db.add(
            InboxMatch(
                inbox_item_id=item.id,
                photo_id=previous_photo.id,
                match_type="visual",
                distance=3,
            )
        )
        db.commit()
        item_id = item.id
        previous_photo_id = previous_photo.id
        replacement_photo_id = replacement_photo.id

    candidates = (
        [(replacement_photo, 1)] if new_candidate_found else []
    )
    monkeypatch.setattr(tasks, "_visual_candidates", lambda *_args, **_kwargs: candidates)

    response = client.post(f"/api/inbox/items/{item_id}/retry-match")

    assert response.status_code == 202
    with test_session() as db:
        item = db.get(InboxItem, item_id)
        assert item.status == ("possible_match" if new_candidate_found else "unmatched")
        scan = db.get(InboxScan, item.scan_id)
        assert scan.possible_matches == int(new_candidate_found)
        assert scan.unmatched == int(not new_candidate_found)
        match_rows = db.scalars(
            select(InboxMatch).where(InboxMatch.inbox_item_id == item_id)
        ).all()
        if new_candidate_found:
            assert [(match.photo_id, match.distance) for match in match_rows] == [
                (replacement_photo_id, 1)
            ]
        else:
            assert match_rows == []
        assert all(match.photo_id != previous_photo_id for match in match_rows)


def test_failed_possible_inbox_rematch_preserves_suggestions_and_can_retry(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    queued = []
    monkeypatch.setattr(
        tasks.process_inbox_match,
        "apply_async",
        lambda args, **_kwargs: queued.append(args),
    )
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        db.add_all([source, scan])
        db.flush()
        item, _original_task = _add_unmatched_match_retry_candidate(
            db, inbox_root, scan.id, "failed-rematch.jpg"
        )
        item.status = "possible_match"
        item.visual_hash = "0" * 16
        item.visual_color_hash = "11" * 24
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "existing.mov"),
            file_name="existing.mov",
            availability="available",
        )
        db.add(photo)
        db.flush()
        db.add(
            InboxMatch(
                inbox_item_id=item.id,
                photo_id=photo.id,
                match_type="visual",
                distance=2,
            )
        )
        db.commit()
        item_id = item.id
        photo_id = photo.id

    response = client.post(f"/api/inbox/items/{item_id}/retry-match")
    assert response.status_code == 202
    duplicate_response = client.post(f"/api/inbox/items/{item_id}/retry-match")
    assert duplicate_response.status_code == 409

    def fail_matching(*_args, **_kwargs):
        raise RuntimeError("candidate lookup failed")

    monkeypatch.setattr(tasks, "_visual_candidates", fail_matching)
    with pytest.raises(RuntimeError, match="candidate lookup failed"):
        tasks.process_inbox_match.run(*queued.pop())

    with test_session() as db:
        item = db.get(InboxItem, item_id)
        assert item.status == "possible_match"
        assert "candidate lookup failed" in item.error
        assert db.scalar(
            select(InboxMatch).where(
                InboxMatch.inbox_item_id == item_id,
                InboxMatch.photo_id == photo_id,
            )
        )
        retry_task = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == item.scan_id,
                ScanItem.item_kind == "match_retry",
            )
        )
        assert retry_task.status == "failed"
        scan = db.get(InboxScan, item.scan_id)
        assert scan.possible_matches == 1
        assert scan.unmatched == 0

    retry_response = client.post(f"/api/inbox/items/{item_id}/retry-match")
    assert retry_response.status_code == 202
    monkeypatch.setattr(tasks, "_visual_candidates", lambda *_args, **_kwargs: [])
    tasks.process_inbox_match.run(*queued.pop())
    with test_session() as db:
        item = db.get(InboxItem, item_id)
        assert item.status == "unmatched"
        assert item.error is None
        retry_task = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == item.scan_id,
                ScanItem.item_kind == "match_retry",
            )
        )
        assert retry_task.status == "complete"
        scan = db.get(InboxScan, item.scan_id)
        assert scan.possible_matches == 0
        assert scan.unmatched == 1


def test_bulk_unmatched_retry_is_scoped_and_rejects_changed_files(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, _photo_root, inbox_root = inbox_client
    queued = []
    monkeypatch.setattr(
        tasks.process_inbox_match,
        "apply_async",
        lambda args, task_id=None, **kwargs: queued.append((args, task_id, kwargs)),
    )
    with test_session() as db:
        first_scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        other_scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        db.add_all([first_scan, other_scan])
        db.flush()
        first_item, first_task = _add_unmatched_match_retry_candidate(
            db, inbox_root, first_scan.id, "retry.jpg"
        )
        changed_item, changed_task = _add_unmatched_match_retry_candidate(
            db, inbox_root, first_scan.id, "changed.jpg"
        )
        other_item, other_task = _add_unmatched_match_retry_candidate(
            db, inbox_root, other_scan.id, "other.jpg"
        )
        changed_path = inbox_root / "changed.jpg"
        changed_path.write_bytes(b"changed after analysis")
        db.commit()
        scan_id = first_scan.id
        first_item_id = first_item.id
        other_item_id = other_item.id

    response = client.post(f"/api/inbox/scans/{scan_id}/retry-unmatched")

    assert response.status_code == 202
    result = response.json()
    assert result["queued"] == 1
    assert result["skipped"] == 0
    assert len(result["errors"]) == 1
    assert "changed.jpg" in result["errors"][0]
    assert len(queued) == 1
    assert queued[0][0][1] == str(scan_id)
    with test_session() as db:
        assert db.get(InboxItem, first_item_id).status == "matching"
        assert db.get(InboxItem, changed_item.id).status == "unmatched"
        assert db.get(InboxItem, other_item_id).status == "unmatched"
        retry_task = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == scan_id,
                ScanItem.item_kind == "match_retry",
                ScanItem.relative_path == "retry.jpg",
            )
        )
        assert retry_task is not None
        assert queued[0][0][0] == str(retry_task.id)
        assert retry_task.status == "queued"
        assert db.get(ScanItem, first_task.id).status == "complete"
        assert db.get(ScanItem, changed_task.id).status == "complete"
        assert db.get(ScanItem, other_task.id).status == "complete"


@pytest.mark.parametrize("previous_status", ["unmatched", "possible_match"])
def test_inbox_match_retry_enqueue_failure_is_visible(
    inbox_client, monkeypatch, previous_status: str
) -> None:
    client, test_session, photo_root, inbox_root = inbox_client

    def fail_enqueue(*_args, **_kwargs):
        raise RuntimeError("broker unavailable")

    monkeypatch.setattr(tasks.process_inbox_match, "apply_async", fail_enqueue)
    with test_session() as db:
        source = (
            Source(root_path=str(photo_root))
            if previous_status == "possible_match"
            else None
        )
        scan = InboxScan(
            status="completed",
            traversal_complete=True,
            items_total=1,
            items_finished=1,
        )
        db.add(scan)
        if source is not None:
            db.add(source)
        db.flush()
        item, scan_item = _add_unmatched_match_retry_candidate(
            db, inbox_root, scan.id, "retry-failure.jpg"
        )
        item.status = previous_status
        if source is not None:
            photo = Photo(
                source_id=source.id,
                file_path=str(photo_root / "saved-suggestion.mov"),
                file_name="saved-suggestion.mov",
                availability="available",
            )
            db.add(photo)
            db.flush()
            db.add(
                InboxMatch(
                    inbox_item_id=item.id,
                    photo_id=photo.id,
                    match_type="visual",
                    distance=2,
                )
            )
        db.commit()
        item_id = item.id
        scan_item_id = scan_item.id

    response = client.post(f"/api/inbox/items/{item_id}/retry-match")

    assert response.status_code == 503
    assert "broker unavailable" in response.json()["detail"]
    with test_session() as db:
        item = db.get(InboxItem, item_id)
        assert item.status == previous_status
        assert "broker unavailable" in item.error
        matches = db.scalars(
            select(InboxMatch).where(InboxMatch.inbox_item_id == item_id)
        ).all()
        assert bool(matches) is (previous_status == "possible_match")
        assert db.get(ScanItem, scan_item_id).status == "complete"
        retry_task = db.scalar(
            select(ScanItem).where(
                ScanItem.scan_id == db.get(ScanItem, scan_item_id).scan_id,
                ScanItem.item_kind == "match_retry",
            )
        )
        assert retry_task is not None
        assert retry_task.status == "failed"
        scan = db.get(InboxScan, retry_task.scan_id)
        assert scan.items_total == 2
        assert scan.items_finished == 2
        assert scan.items_failed == 1


def test_inbox_api_reports_photos_awaiting_match(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    for file_name in (
        "waiting-0.jpg",
        "waiting-1.jpg",
        "waiting-2.jpg",
        "processing.jpg",
        "exact.jpg",
    ):
        (inbox_root / file_name).write_bytes(b"test image")
    with test_session() as db:
        scan = InboxScan(status="scanning")
        db.add(scan)
        db.flush()
        waiting_items = [
            InboxItem(
                scan_id=scan.id,
                relative_path=f"waiting-{index}.jpg",
                file_name=f"waiting-{index}.jpg",
                status="matching",
            )
            for index in range(3)
        ]
        processing_item = InboxItem(
            scan_id=scan.id,
            relative_path="processing.jpg",
            file_name="processing.jpg",
            status="processing",
        )
        exact_item = InboxItem(
            scan_id=scan.id,
            relative_path="exact.jpg",
            file_name="exact.jpg",
            status="exact_duplicate",
        )
        db.add_all([*waiting_items, processing_item, exact_item])
        db.flush()
        db.add_all(
            [
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan.id,
                    item_kind="match",
                    relative_path="waiting-1.jpg",
                    file_path="/inbox/waiting-1.jpg",
                    status="queued",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan.id,
                    item_kind="match",
                    relative_path="waiting-2.jpg",
                    file_path="/inbox/waiting-2.jpg",
                    status="processing",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=scan.id,
                    item_kind="file",
                    relative_path="processing.jpg",
                    file_path="/inbox/processing.jpg",
                    status="processing",
                ),
            ]
        )
        db.commit()
        scan_id = scan.id

    response = client.get(f"/api/inbox?scan_id={scan_id}")

    assert response.status_code == 200
    assert response.json()["scan"]["matching_items"] == 3

    with test_session() as db:
        db.query(InboxScan).filter_by(id=scan_id).update(
            {InboxScan.status: "completed"}
        )
        db.commit()

    completed_with_pending_matches = client.get(f"/api/inbox?scan_id={scan_id}")
    assert completed_with_pending_matches.status_code == 200
    assert completed_with_pending_matches.json()["scan"]["matching_items"] == 3

    with test_session() as db:
        for index, status in enumerate(
            ("exact_duplicate", "possible_match", "unmatched")
        ):
            item = db.query(InboxItem).filter_by(
                scan_id=scan_id, relative_path=f"waiting-{index}.jpg"
            ).one()
            item.status = status
        db.commit()

    completed_response = client.get(f"/api/inbox?scan_id={scan_id}")
    assert completed_response.status_code == 200
    assert completed_response.json()["scan"]["matching_items"] == 0


def test_worker_queues_reserve_matching_and_prioritize_traversal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class QueueRedis:
        values = {
            "workers:queues:processing@worker": json.dumps(
                [tasks.MATCHING_QUEUE]
            ),
            tasks._worker_role_key("video@worker"): "video",
            tasks._worker_role_key("traversal@worker"): "traversal",
            tasks._worker_role_key("matching@worker"): "matching",
        }

        def get(self, key):
            return self.values.get(key)

    monkeypatch.setattr(tasks, "control_redis", QueueRedis())
    routes = tasks.celery_app.conf.task_routes
    assert routes["app.scan_library"] == {
        "queue": tasks.TRAVERSAL_QUEUE,
        "priority": 1,
    }
    assert routes["app.scan_inbox"] == {
        "queue": tasks.TRAVERSAL_QUEUE,
        "priority": 1,
    }
    assert routes["app.process_inbox_match"] == {
        "queue": tasks.MATCHING_QUEUE,
        "priority": tasks.INBOX_MATCH_PRIORITY,
    }
    assert {
        queue.name: queue.routing_key
        for queue in tasks.celery_app.conf.task_queues
    } == {
        tasks.TRAVERSAL_QUEUE: tasks.TRAVERSAL_QUEUE,
        tasks.WORKER_QUEUE: tasks.WORKER_QUEUE,
        tasks.MATCHING_QUEUE: tasks.MATCHING_QUEUE,
        tasks.VIDEO_QUEUE: tasks.VIDEO_QUEUE,
    }
    assert tasks.worker_queues_for_hostname("processing@worker") == (
        tasks.MATCHING_QUEUE,
    )
    assert tasks.worker_queues_for_hostname("video@worker") == (
        tasks.VIDEO_QUEUE,
    )
    assert tasks.worker_queues_for_hostname("traversal@worker") == (
        tasks.TRAVERSAL_QUEUE,
    )
    assert tasks.worker_queues_for_hostname("matching@worker") == (
        tasks.MATCHING_QUEUE,
    )
    assert tasks.celery_app.conf.broker_transport_options == {
        "priority_steps": [0, 1, 5, 9],
        "queue_order_strategy": "priority",
    }


def test_removing_legacy_queue_binding_stops_processing_message_duplication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    migration_app = Celery("binding-test", broker="memory://")
    migration_app.conf.task_queues = (
        Queue(tasks.WORKER_QUEUE, routing_key=tasks.WORKER_QUEUE),
        Queue(tasks.MATCHING_QUEUE, routing_key=tasks.MATCHING_QUEUE),
    )
    with migration_app.connection_for_write() as connection:
        channel = connection.channel()
        channel.exchange_declare(
            exchange=tasks.WORKER_QUEUE,
            type="direct",
            durable=True,
        )
        channel.queue_declare(tasks.WORKER_QUEUE)
        channel.queue_declare(tasks.MATCHING_QUEUE)
        channel.queue_bind(
            queue=tasks.MATCHING_QUEUE,
            exchange=tasks.WORKER_QUEUE,
            routing_key=tasks.WORKER_QUEUE,
        )
        channel.queue_bind(
            queue=tasks.MATCHING_QUEUE,
            exchange=tasks.WORKER_QUEUE,
            routing_key=tasks.MATCHING_QUEUE,
        )
    monkeypatch.setattr(tasks, "celery_app", migration_app)

    class BindingRedis:
        calls = []

        def srem(self, key, value):
            self.calls.append((key, value))

    redis = BindingRedis()
    monkeypatch.setattr(tasks, "broker_redis", redis)

    tasks.remove_legacy_matching_queue_binding()
    migration_app.send_task(
        "app.process_inbox_item",
        args=["file-item", "scan"],
        queue=tasks.WORKER_QUEUE,
    )

    with migration_app.connection_for_read() as connection:
        channel = connection.channel()
        assert (tasks.WORKER_QUEUE, None, tasks.MATCHING_QUEUE) not in channel.get_table(
            tasks.WORKER_QUEUE
        )
        assert channel.basic_get(tasks.WORKER_QUEUE) is not None
        assert channel.basic_get(tasks.MATCHING_QUEUE) is None
    assert redis.calls == [
        (
            "_kombu.binding.celery",
            f"celery\x06\x16\x06\x16{tasks.MATCHING_QUEUE}",
        )
    ]


def test_worker_allocator_splits_matching_and_processing_slots() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3", "worker-4"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
    )

    assert assignments == {
        "worker-1": tasks.MATCHING_QUEUE,
        "worker-2": tasks.WORKER_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
        "worker-4": tasks.WORKER_QUEUE,
    }


def test_worker_allocator_uses_idle_slots_for_traversal_and_matching() -> None:
    traversal_assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=True,
        traversal_active=False,
        matching_pending=False,
        processing_pending=True,
        busy_workers={"worker-1", "worker-2"},
    )
    assert traversal_assignments == {"worker-3": tasks.TRAVERSAL_QUEUE}

    matching_assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
        busy_workers={"worker-1"},
    )
    assert matching_assignments == {
        "worker-2": tasks.MATCHING_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
    }


def test_rebalancer_assigns_traversal_to_idle_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class SchedulerRedis:
        values = {
            tasks._worker_assignment_key("worker-1"): json.dumps(
                [tasks.WORKER_QUEUE]
            ),
            tasks._worker_assignment_key("worker-2"): json.dumps(
                [tasks.WORKER_QUEUE]
            ),
            tasks._worker_assignment_key("worker-3"): json.dumps(
                [tasks.WORKER_QUEUE]
            ),
            tasks._worker_role_key("video@worker"): "video",
        }
        hashes = {
            tasks._active_task_key("worker-1", "active-photo"): {
                "task_name": "app.process_photo"
            },
            tasks._reserved_task_key("worker-2", "reserved-item"): {
                "task_name": "app.process_library_item"
            },
        }

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, nx=False, ex=None):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def scan_iter(self, match):
            prefix = match.removesuffix("*")
            return [key for key in self.hashes if key.startswith(prefix)]

        def hgetall(self, key):
            return self.hashes.get(key, {})

        def eval(self, _script, _key_count, key, _token):
            self.values.pop(key, None)

    redis = SchedulerRedis()
    assignments = {}
    monkeypatch.setattr(tasks, "control_redis", redis)
    monkeypatch.setattr(
        tasks,
        "_live_worker_hostnames",
        lambda: ["worker-1", "worker-2", "worker-3", "video@worker"],
    )
    monkeypatch.setattr(
        tasks, "_pending_work_counts", lambda: (True, False, True)
    )
    monkeypatch.setattr(
        tasks,
        "_set_worker_queues",
        lambda hostname, queues: assignments.__setitem__(hostname, queues),
    )

    tasks.rebalance_worker_queues()

    assert assignments == {"worker-3": (tasks.TRAVERSAL_QUEUE,)}


def test_pending_work_counts_ignore_queued_items_from_failed_scans(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, test_session, _photo_root, _inbox_root = inbox_client
    with test_session() as db:
        failed_scan = InboxScan(status="failed")
        active_scan = InboxScan(status="scanning")
        db.add_all([failed_scan, active_scan])
        db.flush()
        db.add_all(
            [
                ScanItem(
                    scan_type="inbox",
                    scan_id=failed_scan.id,
                    item_kind="file",
                    relative_path="failed.jpg",
                    file_path="/inbox/failed.jpg",
                    status="queued",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=active_scan.id,
                    item_kind="match",
                    relative_path="active.jpg",
                    file_path="/inbox/active.jpg",
                    status="queued",
                ),
                ScanItem(
                    scan_type="inbox",
                    scan_id=active_scan.id,
                    item_kind="match_retry",
                    relative_path="retry.jpg",
                    file_path="/inbox/retry.jpg",
                    status="queued",
                ),
            ]
        )
        db.commit()
        failed_scan_id = failed_scan.id

    class EmptyBroker:
        def llen(self, _key):
            return 0

        def scan_iter(self, match):
            return []

    monkeypatch.setattr(tasks, "broker_redis", EmptyBroker())

    assert tasks._pending_work_counts() == (False, True, False)

    with test_session() as db:
        db.get(InboxScan, failed_scan_id).status = "scanning"
        db.commit()

    assert tasks._pending_work_counts() == (False, True, True)

    with test_session() as db:
        db.get(InboxScan, failed_scan_id).status = "failed"
        active_scan = db.scalar(
            select(InboxScan).where(InboxScan.status == "scanning")
        )
        active_scan.status = "completed"
        db.commit()

    assert tasks._pending_work_counts() == (False, True, False)


def test_library_directory_work_uses_the_traversal_queue(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, test_session, _photo_root, _inbox_root = inbox_client

    class EmptyBroker:
        def llen(self, _key):
            return 0

        def scan_iter(self, match):
            return []

    monkeypatch.setattr(tasks, "broker_redis", EmptyBroker())

    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="scanning")
        db.add(scan)
        db.flush()
        directory_item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="directory",
            relative_path="nested",
            file_path="/photos/nested",
            status="queued",
        )
        db.add(directory_item)
        db.commit()
        item_id = directory_item.id

    assert tasks._pending_work_counts() == (True, False, False)

    with test_session() as db:
        db.get(ScanItem, item_id).item_kind = "file"
        db.commit()

    assert tasks._pending_work_counts() == (False, False, True)


def test_worker_allocator_prefers_matching_for_one_slot() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
    )

    assert assignments == {"worker-1": tasks.MATCHING_QUEUE}


def test_worker_allocator_does_not_add_match_slot_when_one_is_active() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
        matching_in_progress=True,
    )

    assert assignments == {
        "worker-1": tasks.WORKER_QUEUE,
        "worker-2": tasks.WORKER_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
    }


def test_worker_allocator_preserves_only_one_existing_idle_match_slot() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
        already_matching_workers={"worker-2", "worker-3"},
    )

    assert assignments == {
        "worker-1": tasks.WORKER_QUEUE,
        "worker-2": tasks.MATCHING_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
    }


def test_broker_queue_depth_includes_priority_lists(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class BrokerRedis:
        queues = {
            "celery": 3,
            f"celery\x06\x161": 3,
            f"celery\x06\x165": 2,
            f"celery\x06\x169": 4,
            "matching": 4,
        }

        def llen(self, key):
            return self.queues.get(key, 0)

        def scan_iter(self, **_kwargs):
            raise AssertionError("Queue depth must not scan the Redis keyspace")

    monkeypatch.setattr(tasks, "broker_redis", BrokerRedis())

    assert tasks._broker_queue_depth(tasks.WORKER_QUEUE) == 12


def test_legacy_match_migration_leaves_processing_tasks_in_default_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    migration_app = Celery("migration-test", broker="memory://")
    migration_app.conf.update(
        task_default_queue=tasks.WORKER_QUEUE,
        task_default_exchange=tasks.WORKER_QUEUE,
        task_default_routing_key=tasks.WORKER_QUEUE,
        task_queues=(
            Queue(tasks.WORKER_QUEUE, routing_key=tasks.WORKER_QUEUE),
            Queue(tasks.MATCHING_QUEUE, routing_key=tasks.MATCHING_QUEUE),
        ),
    )
    migration_app.send_task(
        "app.process_inbox_match",
        args=["match-item", "scan"],
        queue=tasks.WORKER_QUEUE,
    )
    migration_app.send_task(
        "app.process_inbox_item",
        args=["file-item", "scan"],
        queue=tasks.WORKER_QUEUE,
    )

    class ControlRedis:
        values = {}

        def set(self, key, value, nx=False, ex=None):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def get(self, key):
            return self.values.get(key)

        def eval(self, _script, _key_count, key, token):
            if self.values.get(key) == token:
                self.values.pop(key)

    class BrokerRedis:
        def llen(self, key):
            if key == tasks.WORKER_QUEUE:
                return 2
            if key == tasks.LEGACY_PROCESSING_QUEUE:
                return 1
            return 0

        def scan_iter(self, match):
            return []

    monkeypatch.setattr(tasks, "celery_app", migration_app)
    monkeypatch.setattr(tasks, "control_redis", ControlRedis())
    monkeypatch.setattr(tasks, "broker_redis", BrokerRedis())

    assert tasks.migrate_legacy_matching_tasks() == 1
    assert tasks.control_redis.get("workers:migrate:legacy-matches:complete") == "1"
    assert tasks.migrate_legacy_matching_tasks() == 0

    with migration_app.connection_for_read() as connection:
        channel = connection.channel()
        remaining = channel.basic_get(tasks.WORKER_QUEUE)
        migrated = channel.basic_get(tasks.MATCHING_QUEUE)
        assert remaining.headers["task"] == "app.process_inbox_item"
        assert migrated.headers["task"] == "app.process_inbox_match"
        remaining.ack()
        migrated.ack()


def test_misrouted_matching_messages_keep_only_pending_item_tasks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    migration_app = Celery("duplicate-migration-test", broker="memory://")
    migration_app.conf.update(
        task_default_queue=tasks.WORKER_QUEUE,
        task_default_exchange="celery",
        task_default_routing_key=tasks.WORKER_QUEUE,
        task_queues=tuple(
            Queue(queue, routing_key=queue)
            for queue in (
                tasks.WORKER_QUEUE,
                tasks.MATCHING_QUEUE,
                tasks.TRAVERSAL_QUEUE,
            )
        ),
    )
    queued_item_id = str(uuid4())
    completed_item_id = str(uuid4())
    migration_app.send_task(
        "app.process_inbox_match",
        args=["match-item", "scan"],
        queue=tasks.MATCHING_QUEUE,
    )
    migration_app.send_task(
        "app.process_inbox_item",
        args=[queued_item_id, "scan"],
        queue=tasks.WORKER_QUEUE,
    )
    for item_id in (queued_item_id, queued_item_id, completed_item_id):
        migration_app.send_task(
            "app.process_inbox_item",
            args=[item_id, "scan"],
            queue=tasks.MATCHING_QUEUE,
        )

    class ControlRedis:
        values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, nx=False, ex=None):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def eval(self, _script, _key_count, key, token):
            if self.values.get(key) == token:
                self.values.pop(key)

    class BrokerRedis:
        existing_processing_message = json.dumps(
            {
                "headers": {"task": "app.process_inbox_item"},
                "body": base64.b64encode(
                    json.dumps(
                        [[queued_item_id, "scan"], {}, {"callbacks": None}]
                    ).encode()
                ).decode(),
            }
        )

        def llen(self, key):
            return {
                tasks.MATCHING_QUEUE: 4,
                tasks.LEGACY_MATCHING_ITEMS_HOLD_QUEUE: 3,
                tasks.LEGACY_MATCHING_HOLD_QUEUE: 1,
            }.get(key, 0)

        def scan_iter(self, match):
            return []

        def lrange(self, key, _start, _end):
            return (
                [self.existing_processing_message]
                if key == tasks.WORKER_QUEUE
                else []
            )

    class Database:
        class Result:
            def all(self):
                return [
                    (UUID(queued_item_id), "queued"),
                    (UUID(completed_item_id), "complete"),
                ]

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def execute(self, _statement):
            return self.Result()

    monkeypatch.setattr(tasks, "celery_app", migration_app)
    monkeypatch.setattr(tasks, "control_redis", ControlRedis())
    monkeypatch.setattr(tasks, "broker_redis", BrokerRedis())
    monkeypatch.setattr(tasks, "SessionLocal", Database)

    assert tasks.migrate_misrouted_matching_tasks() == 0

    with migration_app.connection_for_read() as connection:
        channel = connection.channel()
        migrated_item = channel.basic_get(tasks.WORKER_QUEUE)
        preserved_match = channel.basic_get(tasks.MATCHING_QUEUE)
        assert migrated_item.headers["task"] == "app.process_inbox_item"
        assert migrated_item.payload[0][0] == queued_item_id
        assert preserved_match.headers["task"] == "app.process_inbox_match"
        assert channel.basic_get(tasks.WORKER_QUEUE) is None
        assert channel.basic_get(tasks.MATCHING_QUEUE) is None
        migrated_item.ack()
        preserved_match.ack()


def test_worker_queue_assignment_moves_idle_worker_between_queues(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class QueueRedis:
        values = {"workers:queues:worker-1": json.dumps([tasks.WORKER_QUEUE])}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value):
            self.values[key] = value

    class WorkerControl:
        def __init__(self):
            self.calls = []

        def cancel_consumer(self, queue, destination=None):
            self.calls.append(("cancel", queue, destination))

        def add_consumer(self, queue, destination=None):
            self.calls.append(("add", queue, destination))

    class Celery:
        def __init__(self):
            self.control = WorkerControl()

    redis = QueueRedis()
    celery = Celery()
    monkeypatch.setattr(tasks, "control_redis", redis)
    monkeypatch.setattr(tasks, "celery_app", celery)

    tasks._set_worker_queues("worker-1", (tasks.MATCHING_QUEUE,))

    assert celery.control.calls == [
        ("cancel", tasks.WORKER_QUEUE, ["worker-1"]),
        ("add", tasks.MATCHING_QUEUE, ["worker-1"]),
    ]
    assert json.loads(redis.values["workers:queues:worker-1"]) == [
        tasks.MATCHING_QUEUE
    ]


def test_worker_allocator_drains_matching_pool_when_processing_is_empty() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=True,
        processing_pending=False,
    )

    assert assignments == {
        "worker-1": tasks.MATCHING_QUEUE,
        "worker-2": tasks.MATCHING_QUEUE,
    }


def test_worker_allocator_uses_all_slots_for_processing_when_matching_is_empty() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2"],
        traversal_pending=False,
        traversal_active=False,
        matching_pending=False,
        processing_pending=True,
    )

    assert assignments == {
        "worker-1": tasks.WORKER_QUEUE,
        "worker-2": tasks.WORKER_QUEUE,
    }


def test_worker_allocator_prioritizes_one_queued_traversal() -> None:
    assignments = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=True,
        traversal_active=False,
        matching_pending=True,
        processing_pending=True,
    )

    assert assignments == {
        "worker-1": tasks.TRAVERSAL_QUEUE,
        "worker-2": tasks.MATCHING_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
    }

    active_traversal = tasks._allocate_worker_queues(
        ["worker-1", "worker-2", "worker-3"],
        traversal_pending=True,
        traversal_active=True,
        matching_pending=False,
        processing_pending=True,
    )
    assert active_traversal == {
        "worker-1": tasks.WORKER_QUEUE,
        "worker-2": tasks.WORKER_QUEUE,
        "worker-3": tasks.WORKER_QUEUE,
    }


def test_global_traversal_lock_serializes_library_and_inbox(monkeypatch) -> None:
    monkeypatch.setattr(
        tasks,
        "engine",
        type("SQLiteEngine", (), {"dialect": type("Dialect", (), {"name": "sqlite"})()})(),
    )
    library_task_id = str(uuid4())
    inbox_task_id = str(uuid4())

    assert tasks._acquire_traversal_lock(library_task_id)
    assert not tasks._acquire_traversal_lock(inbox_task_id)

    tasks._release_traversal_lock(library_task_id)
    assert tasks._acquire_traversal_lock(inbox_task_id)
    tasks._release_traversal_lock(inbox_task_id)


def test_inbox_scan_applies_saved_file_and_directory_exclusions(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    hidden_dir = inbox_root / "exports" / "nested"
    hidden_dir.mkdir(parents=True)
    Image.new("RGB", (80, 60), "red").save(hidden_dir / "hidden.jpg")
    keep_image = Image.new("RGB", (80, 60), "blue")
    keep_image.save(inbox_root / "keep.jpg")
    keep_image.save(inbox_root / "ignored-copy.jpg")
    (inbox_root / "notes.tmp").write_text("excluded")
    external_inbox = inbox_root.parent / "external-inbox"
    external_inbox.mkdir()
    keep_image.save(external_inbox / "must-not-follow.jpg")
    (inbox_root / "linked-inbox").symlink_to(external_inbox, target_is_directory=True)
    excluded_original_dir = inbox_root.parent / "photos" / "exports"
    excluded_original_dir.mkdir(parents=True)
    keep_image.save(excluded_original_dir / "original.jpg")

    response = client.put(
        "/api/settings/exclusions",
        json={"patterns": ["exports/", "ignored-*.jpg", "*.tmp", "# ignored"]},
    )
    assert response.status_code == 200
    assert response.json()["patterns"] == ["exports", "ignored-*.jpg", "*.tmp"]
    assert client.get("/api/settings/exclusions").json()["patterns"] == [
        "exports",
        "ignored-*.jpg",
        "*.tmp",
    ]

    with test_session() as db:
        source = Source(root_path=str(inbox_root.parent / "photos"))
        db.add(source)
        db.flush()
        db.add(
            Photo(
                source_id=source.id,
                file_path=str(excluded_original_dir / "original.jpg"),
                file_name="original.jpg",
                file_size=(excluded_original_dir / "original.jpg").stat().st_size,
                availability="available",
            )
        )
        scan = InboxScan(status="queued")
        db.add(scan)
        db.flush()
        db.add(
            ScanExclusion(
                scan_type="inbox",
                scan_id=scan.id,
                patterns="\n".join(response.json()["patterns"]),
            )
        )
        db.commit()
        scan_id = scan.id

    tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        items = db.scalars(select(InboxItem).where(InboxItem.scan_id == scan_id)).all()
        assert scan.status == "completed"
        assert scan.total_items == 1
        assert [item.relative_path for item in items] == ["keep.jpg"]
        assert items[0].status == "unmatched"


def test_inbox_matches_originals_found_through_library_symlink(inbox_client) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    external_root = photo_root.parent / "external-library"
    external_root.mkdir()
    original_path = external_root / "original.jpg"
    Image.new("RGB", (100, 80), "purple").save(original_path)
    link_path = photo_root / "linked"
    link_path.symlink_to(external_root, target_is_directory=True)
    incoming = inbox_root / "copy.jpg"
    incoming.write_bytes(original_path.read_bytes())
    tasks.settings.photo_library_symlink_root_2 = str(external_root)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(link_path / original_path.name),
            file_name=original_path.name,
            file_size=original_path.stat().st_size,
            availability="available",
        )
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=original_path.stat().st_size,
                modified_ns=original_path.stat().st_mtime_ns,
                sha256=tasks._sha256_file(original_path),
            )
        )
        db.commit()
        photo_id = photo.id
        scan_id = scan.id

    tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        item = db.query(InboxItem).filter_by(scan_id=scan_id).one()
        match = db.query(InboxMatch).filter_by(inbox_item_id=item.id).one()
        assert item.status == "exact_duplicate"
        assert match.photo_id == photo_id

    assert client.get("/api/inbox").status_code == 200


def test_visual_candidates_are_ranked_by_hash_distance(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: True)
    base_hash = "1122334455667788"
    nearby_hash = "1122334455667789"
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(photo_root / name),
                file_name=name,
                availability="available",
            )
            for name in ("nearest.jpg", "nearer.jpg")
        ]
        db.add_all(photos)
        db.flush()
        for photo, fingerprint in zip(photos, (nearby_hash, base_hash), strict=True):
            preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
            preview_path.parent.mkdir(parents=True, exist_ok=True)
            preview_path.write_bytes(b"preview")
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=":".join([fingerprint] * 8),
                    visual_color_hash="ff" * 24,
                )
            )
            tasks._index_visual_fingerprint(db, photo.id, ":".join([fingerprint] * 8))
        db.flush()

        candidates = tasks._visual_candidates(
            db,
            ":".join([base_hash] * 8),
            "ff" * 24,
            [],
            tmp_path / "query.jpg",
        )

    assert [photo.file_name for photo, _ in candidates] == ["nearer.jpg", "nearest.jpg"]
    assert [distance for _, distance in candidates] == [0, 1]


def test_full_frame_candidates_are_verified_before_regional_candidates(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    query_hash = ":".join(["0000000000000000"] * 8)
    color_hash = "ff" * 24

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        regional_photos = [
            Photo(
                source_id=source.id,
                file_path=str(photo_root / f"a-regional-{index:02}.jpg"),
                file_name=f"a-regional-{index:02}.jpg",
                availability="available",
            )
            for index in range(tasks._MAX_VISUAL_CANDIDATES_TO_VERIFY + 1)
        ]
        target = Photo(
            source_id=source.id,
            file_path=str(photo_root / "z-full-frame.jpg"),
            file_name="z-full-frame.jpg",
            availability="available",
        )
        db.add_all([*regional_photos, target])
        db.flush()
        target_preview = library_preview_path(tasks.settings.preview_root, target.id)
        for photo in [*regional_photos, target]:
            preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
            preview_path.parent.mkdir(parents=True, exist_ok=True)
            preview_path.write_bytes(b"preview")
        for photo in regional_photos:
            fingerprint = ":".join(["ffffffffffffffff"] * 8)
            regions = ["0000000000000000", "0000000000000001"]
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=fingerprint,
                    visual_color_hash=color_hash,
                    visual_region_hashes=json.dumps(regions),
                )
            )
            tasks._index_visual_fingerprint(db, photo.id, fingerprint, regions)
        db.add(
            PhotoFingerprint(
                photo_id=target.id,
                file_size=1,
                modified_ns=1,
                sha256="1" * 64,
                visual_hash=query_hash,
                visual_color_hash=color_hash,
                visual_region_hashes=json.dumps([]),
            )
        )
        tasks._index_visual_fingerprint(db, target.id, query_hash, [])
        db.flush()

        verified_paths: list[Path] = []

        def verify(_query_path: Path, catalog_path: Path) -> bool:
            verified_paths.append(catalog_path)
            return catalog_path == target_preview

        monkeypatch.setattr(tasks, "images_are_geometric_matches", verify)
        metrics = {}
        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            [],
            tmp_path / "query.jpg",
            metrics,
        )

    assert [photo.file_name for photo, _ in candidates] == ["z-full-frame.jpg"]
    assert verified_paths[0] == target_preview
    assert metrics["visual_ranked_candidates"] == (
        tasks._MAX_VISUAL_CANDIDATES_TO_VERIFY + 2
    )
    assert metrics["geometric_verification_count"] == (
        tasks._MAX_VISUAL_CANDIDATES_TO_VERIFY
    )
    assert metrics["verified_candidates"] == 1


def test_visual_candidate_lookup_selects_corroborated_regional_matches(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: True)
    query_hash = ":".join(["0000000000000000"] * 8)
    catalog_hash = ":".join(["ffffffffffffffff"] * 8)
    distractor_hash = ":".join(["0100010001000101"] * 8)
    color_hash = "ff" * 24
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        matching_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "regional-match.jpg"),
            file_name="regional-match.jpg",
            availability="available",
        )
        distractor_photos = [
            Photo(
                source_id=source.id,
                file_path=str(photo_root / f"sparse-bucket-hit-{index:02}.jpg"),
                file_name=f"sparse-bucket-hit-{index:02}.jpg",
                availability="available",
            )
            for index in range(20)
        ]
        db.add_all([matching_photo, *distractor_photos])
        db.flush()
        for photo, fingerprint in [
            (matching_photo, catalog_hash),
            *((photo, distractor_hash) for photo in distractor_photos),
        ]:
            preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
            preview_path.parent.mkdir(parents=True, exist_ok=True)
            preview_path.write_bytes(b"preview")
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=fingerprint,
                    visual_color_hash=color_hash,
                )
            )
            tasks._index_visual_fingerprint(db, photo.id, fingerprint)
        full_scan_metrics = {}
        full_scan_candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            ["ffffffffffffffff", "fffffffffffffff0"],
            tmp_path / "query.jpg",
            full_scan_metrics,
        )
        db.add(
            AppSetting(
                key="photo_visual_bucket_index_version",
                value="3",
            )
        )
        db.flush()

        metrics = {}
        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            ["ffffffffffffffff", "fffffffffffffff0"],
            tmp_path / "query.jpg",
            metrics,
        )

    assert [photo.file_name for photo, _ in candidates] == ["regional-match.jpg"]
    assert [photo.file_name for photo, _ in candidates] == [
        photo.file_name for photo, _ in full_scan_candidates
    ]
    assert metrics["visual_fingerprint_rows"] == 1
    assert full_scan_metrics["visual_fingerprint_rows"] == 21
    assert metrics["visual_ranked_candidates"] == 1
    assert metrics["geometric_verification_count"] == 1
    assert metrics["verified_candidates"] == 1


def test_visual_fingerprint_scan_preserves_regional_match_results(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: True)
    zero_hash = "0000000000000000"
    white_hash = "ffffffffffffffff"
    full_frame_regional_match = "0101010100000000"
    reverse_regional_hashes = [zero_hash, "0000000000000001"]
    aggregate_only_hashes = [
        "eeeeeeeeeeee1111",
        "eeeeeeee2222eeee",
    ]
    query_hash = ":".join([zero_hash] * 8)
    query_regions = [zero_hash, full_frame_regional_match]
    color_hash = "ff" * 24

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(photo_root / name),
                file_name=name,
                availability="available",
            )
            for name in (
                "full-frame-regional.jpg",
                "reverse-regional.jpg",
                "aggregate-only-collision.jpg",
            )
        ]
        db.add_all(photos)
        db.flush()
        fingerprints = [
            (":".join([full_frame_regional_match] * 8), []),
            (":".join([white_hash] * 8), reverse_regional_hashes),
            (":".join([white_hash] * 8), aggregate_only_hashes),
        ]
        for photo, (visual_hash, regions) in zip(photos, fingerprints, strict=True):
            preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
            preview_path.parent.mkdir(parents=True, exist_ok=True)
            preview_path.write_bytes(b"preview")
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=visual_hash,
                    visual_color_hash=color_hash,
                    visual_region_hashes=json.dumps(regions),
                )
            )
            tasks._index_visual_fingerprint(db, photo.id, visual_hash, regions)
        db.flush()

        full_scan_candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            query_regions,
            tmp_path / "query.jpg",
        )
        db.add(
            AppSetting(
                key="photo_visual_bucket_index_version",
                value="3",
            )
        )
        db.flush()
        metrics = {}
        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            query_regions,
            tmp_path / "query.jpg",
            metrics,
        )

    assert [(photo.file_name, distance) for photo, distance in candidates] == [
        (photo.file_name, distance) for photo, distance in full_scan_candidates
    ]
    assert {photo.file_name for photo, _ in candidates} == {
        "full-frame-regional.jpg",
        "reverse-regional.jpg",
    }
    assert metrics["visual_fingerprint_rows"] < 3


def test_visual_candidate_lookup_uses_buckets_and_preserves_unindexed_rows(
    tmp_path: Path,
) -> None:
    statements = []

    class EmptyRows:
        def all(self):
            return []

    class CandidateDatabase:
        def get(self, model, key):
            return AppSetting(key=key, value="3")

        def execute(self, statement):
            statements.append(statement)
            return EmptyRows()

    metrics = {}
    candidates = tasks._visual_candidates(
        CandidateDatabase(),
        "1122334455667788",
        "ff" * 24,
        [],
        tmp_path / "query.jpg",
        metrics,
    )

    assert candidates == []
    assert len(statements) == 1
    sql = str(statements[0].compile(dialect=postgresql.dialect()))
    assert "photo_fingerprints" in sql
    assert "photo_visual_buckets" in sql
    assert metrics["visual_fingerprint_rows"] == 0


def test_visual_candidate_lookup_reports_batched_scoring_progress(
    tmp_path: Path,
) -> None:
    class Rows:
        def all(self):
            return [
                (
                    uuid4(),
                    f"/photos/{index}.jpg",
                    ":".join(["ffffffffffffffff"] * 8),
                    "ff" * 24,
                    None,
                )
                for index in range(1001)
            ]

    class CandidateDatabase:
        def get(self, model, key):
            return AppSetting(key=key, value="3")

        def execute(self, _statement):
            return Rows()

    progress = []
    candidates = tasks._visual_candidates(
        CandidateDatabase(),
        ":".join(["0000000000000000"] * 8),
        "ff" * 24,
        [],
        tmp_path / "query.jpg",
        progress_callback=lambda checked, total: progress.append((checked, total)),
    )

    assert candidates == []
    assert progress == [(0, 1001), (1000, 1001), (1001, 1001)]


def test_visual_candidate_lookup_scans_fingerprints_during_bucket_rebuild(
    tmp_path: Path,
) -> None:
    statements = []

    class EmptyRows:
        def all(self):
            return []

    class CandidateDatabase:
        def get(self, _model, _key):
            return None

        def execute(self, statement):
            statements.append(statement)
            return EmptyRows()

    candidates = tasks._visual_candidates(
        CandidateDatabase(),
        "1122334455667788",
        "ff" * 24,
        [],
        tmp_path / "query.jpg",
    )

    sql = str(statements[0].compile(dialect=postgresql.dialect()))
    assert candidates == []
    assert "photo_fingerprints" in sql
    assert "photo_visual_buckets" not in sql


def test_visual_candidate_lookup_reads_only_bucket_candidates(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: True)
    query_hash = ":".join(["1122334455667788"] * 8)
    color_hash = "ff" * 24
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        matching_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "matching.jpg"),
            file_name="matching.jpg",
            availability="available",
        )
        unrelated_photos = [
            Photo(
                source_id=source.id,
                file_path=str(photo_root / f"unrelated-{index:02}.jpg"),
                file_name=f"unrelated-{index:02}.jpg",
                availability="available",
            )
            for index in range(20)
        ]
        db.add_all([matching_photo, *unrelated_photos])
        db.flush()
        for photo, fingerprint in [
            (matching_photo, query_hash),
            *(
                (photo, ":".join(["ffffffffffffffff"] * 8))
                for photo in unrelated_photos
            ),
        ]:
            preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
            preview_path.parent.mkdir(parents=True, exist_ok=True)
            preview_path.write_bytes(b"preview")
            db.add(
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=fingerprint,
                    visual_color_hash=color_hash,
                )
            )
            tasks._index_visual_fingerprint(db, photo.id, fingerprint)
        db.add(
            AppSetting(
                key="photo_visual_bucket_index_version",
                value="3",
            )
        )
        db.flush()

        metrics = {}
        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            [],
            tmp_path / "query.jpg",
            metrics,
        )

    assert [photo.file_name for photo, _ in candidates] == ["matching.jpg"]
    assert metrics["visual_fingerprint_rows"] == 1


def test_visual_candidate_lookup_keeps_fingerprints_without_buckets(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: True)
    query_hash = ":".join(["1122334455667788"] * 8)
    color_hash = "ff" * 24
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "unindexed.jpg"),
            file_name="unindexed.jpg",
            availability="available",
        )
        db.add(photo)
        db.flush()
        preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
        preview_path.parent.mkdir(parents=True, exist_ok=True)
        preview_path.write_bytes(b"preview")
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=1,
                modified_ns=1,
                sha256="0" * 64,
                visual_hash=query_hash,
                visual_color_hash=color_hash,
            )
        )
        db.flush()

        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            [],
            tmp_path / "query.jpg",
        )

    assert [candidate.file_name for candidate, _ in candidates] == ["unindexed.jpg"]


def test_visual_candidate_verification_uses_library_preview_not_original(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    original = photo_root / "missing-original.jpg"
    _visual_fixture().save(original, quality=95)
    visual_hash, color_hash, region_hashes = visual_analysis_fingerprints(original)
    preview_path: Path
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            availability="available",
        )
        db.add(photo)
        db.flush()
        preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
        create_thumbnail(original, preview_path)
        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=original.stat().st_size,
            modified_ns=original.stat().st_mtime_ns,
            sha256="a" * 64,
            visual_hash=visual_hash,
            visual_color_hash=color_hash,
            visual_region_hashes=json.dumps(region_hashes),
        )
        db.add(fingerprint)
        tasks._index_visual_fingerprint(db, photo.id, visual_hash, region_hashes)
        db.commit()
        photo_id = photo.id

    verification_paths = []

    def verify(_query: Path, catalog_path: Path) -> bool:
        verification_paths.append(catalog_path)
        return catalog_path == preview_path

    monkeypatch.setattr(tasks, "images_are_geometric_matches", verify)
    with test_session() as db:
        candidates = tasks._visual_candidates(
            db,
            visual_hash,
            color_hash,
            region_hashes,
            tmp_path / "query.jpg",
        )

    assert [photo.id for photo, _ in candidates] == [photo_id]
    assert verification_paths == [preview_path]


def test_missing_catalog_photo_without_original_fingerprint_is_not_suggested(
    inbox_client, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "missing-original.jpg"),
            file_name="missing-original.jpg",
            availability="missing",
        )
        db.add(photo)
        db.commit()

        candidates = tasks._visual_candidates(
            db,
            ":".join(["1122334455667788"] * 8),
            "ff" * 24,
            [],
            tmp_path / "query.jpg",
        )

    assert candidates == []


def test_regional_visual_matches_need_two_distinct_close_regions() -> None:
    catalog_hash = "0000000000000000"
    query_hash = "ffffffffffffffff"

    assert (
        tasks._corroborated_regional_distance(
            query_hash,
            [catalog_hash],
            catalog_hash,
            [],
        )
        is None
    )
    assert (
        tasks._corroborated_regional_distance(
            query_hash,
            [catalog_hash, "0000000000000001"],
            catalog_hash,
            [],
        )
        == 0
    )
    assert (
        tasks._corroborated_regional_distance(
            query_hash,
            [catalog_hash, catalog_hash],
            catalog_hash,
            [],
        )
        is None
    )


def test_single_regional_visual_match_does_not_suggest_a_candidate(
    inbox_client, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root, _ = inbox_client
    monkeypatch.setattr(tasks, "images_are_geometric_matches", lambda *_paths: False)
    query_hash = ":".join(["0000000000000000"] * 8)
    catalog_hash = ":".join(["ffffffffffffffff"] * 8)
    color_hash = "ff" * 24
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "unrelated.jpg"),
            file_name="unrelated.jpg",
            availability="available",
        )
        db.add(photo)
        db.flush()
        preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
        preview_path.parent.mkdir(parents=True, exist_ok=True)
        preview_path.write_bytes(b"preview")
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=1,
                modified_ns=1,
                sha256="0" * 64,
                visual_hash=catalog_hash,
                visual_color_hash=color_hash,
            )
        )
        tasks._index_visual_fingerprint(db, photo.id, catalog_hash)
        db.flush()

        candidates = tasks._visual_candidates(
            db,
            query_hash,
            color_hash,
            ["ffffffffffffffff"],
            tmp_path / "query.jpg",
        )

    assert candidates == []


def test_reviewed_inbox_duplicate_can_be_trashed_and_restored(inbox_client) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    trash_root = main.settings.trash_root
    original = photo_root / "original.jpg"
    _visual_fixture().save(original, quality=95)
    original_bytes = original.read_bytes()
    incoming = inbox_root / "trip" / "copy.jpg"
    incoming.parent.mkdir()
    incoming.write_bytes(original_bytes)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            file_size=original.stat().st_size,
            availability="available",
        )
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.flush()
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=original.stat().st_size,
                modified_ns=original.stat().st_mtime_ns,
                sha256=tasks._sha256_file(original),
            )
        )
        db.commit()
        scan_id = scan.id

    tasks.scan_inbox.run(str(scan_id))
    item = client.get("/api/inbox").json()["items"][0]
    assert item["status"] == "exact_duplicate"

    trashed_path = trash_root / "trip" / "copy.jpg"
    trashed_path.parent.mkdir(parents=True)
    trashed_path.write_bytes(b"do not overwrite")
    collision_response = client.post(f"/api/inbox/items/{item['id']}/trash")
    assert collision_response.status_code == 409
    assert incoming.read_bytes() == original_bytes
    assert trashed_path.read_bytes() == b"do not overwrite"
    trashed_path.unlink()

    response = client.post(f"/api/inbox/items/{item['id']}/trash")

    assert response.status_code == 201
    assert response.json()["relative_path"] == "trip/copy.jpg"
    assert not incoming.exists()
    assert trashed_path.read_bytes() == original_bytes
    assert original.read_bytes() == original_bytes
    assert client.get("/api/inbox").json()["items"] == []
    assert client.get("/api/inbox").json()["scan"]["total_items"] == 0
    assert client.get("/api/trash").json()["total"] == 1

    incoming.write_bytes(b"do not overwrite")
    restore_response = client.post(f"/api/trash/{response.json()['action_id']}/restore")
    assert restore_response.status_code == 409
    assert trashed_path.read_bytes() == original_bytes
    assert incoming.read_bytes() == b"do not overwrite"

    incoming.unlink()
    restore_response = client.post(f"/api/trash/{response.json()['action_id']}/restore")
    assert restore_response.status_code == 200
    assert incoming.read_bytes() == original_bytes
    assert not trashed_path.exists()
    assert client.get("/api/trash").json()["items"] == []

    with test_session() as db:
        action = db.scalar(select(InboxFileAction))
        assert action.status == "restored"
        assert action.restored_at is not None


def test_bulk_damaged_inbox_trash_preserves_paths_and_continues_after_failures(
    inbox_client,
) -> None:
    client, test_session, _, inbox_root = inbox_client
    damaged_paths = (
        "a/collision.jpg",
        "b/nested/broken.jpg",
        "c/missing.jpg",
    )
    files = {}
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        for relative_path in damaged_paths:
            file_path = inbox_root / relative_path
            if relative_path != "c/missing.jpg":
                file_path.parent.mkdir(parents=True, exist_ok=True)
                file_path.write_bytes(f"unreadable:{relative_path}".encode())
                files[relative_path] = file_path
            file_stat = file_path.stat() if file_path.exists() else None
            db.add(
                InboxItem(
                    scan_id=scan.id,
                    relative_path=relative_path,
                    file_name=file_path.name,
                    file_size=file_stat.st_size if file_stat else 0,
                    modified_ns=file_stat.st_mtime_ns if file_stat else 0,
                    status="damaged",
                    error="Image could not be analyzed",
                )
            )
        unmatched_path = inbox_root / "leave.jpg"
        unmatched_path.write_bytes(b"unmatched")
        unmatched_stat = unmatched_path.stat()
        db.add(
            InboxItem(
                scan_id=scan.id,
                relative_path="leave.jpg",
                file_name="leave.jpg",
                file_size=unmatched_stat.st_size,
                modified_ns=unmatched_stat.st_mtime_ns,
                status="unmatched",
            )
        )
        db.commit()

    collision = main.settings.trash_root / "damaged" / "a" / "collision.jpg"
    collision.parent.mkdir(parents=True)
    collision.write_bytes(b"do not overwrite")

    response = client.post("/api/inbox/damaged/trash")

    assert response.status_code == 200
    results = response.json()["results"]
    assert [(result["relative_path"], result["status"]) for result in results] == [
        ("a/collision.jpg", "failed"),
        ("b/nested/broken.jpg", "trashed"),
        ("c/missing.jpg", "failed"),
    ]
    assert "already exists" in results[0]["error"]
    assert "parent folder" in results[2]["error"]
    assert collision.read_bytes() == b"do not overwrite"
    assert not files["b/nested/broken.jpg"].exists()
    assert (
        main.settings.trash_root / "damaged" / "b" / "nested" / "broken.jpg"
    ).read_bytes() == b"unreadable:b/nested/broken.jpg"
    assert files["a/collision.jpg"].read_bytes() == b"unreadable:a/collision.jpg"
    assert unmatched_path.read_bytes() == b"unmatched"

    trash_item = client.get("/api/trash").json()["items"][0]
    assert trash_item["relative_path"] == "b/nested/broken.jpg"
    assert trash_item["trash_relative_path"] == "damaged/b/nested/broken.jpg"
    inbox_item_id = UUID(trash_item["inbox_item_id"])
    restore = client.post(f"/api/trash/{trash_item['action_id']}/restore")
    assert restore.status_code == 200
    assert files["b/nested/broken.jpg"].read_bytes() == b"unreadable:b/nested/broken.jpg"
    assert not (
        main.settings.trash_root / "damaged" / "b" / "nested" / "broken.jpg"
    ).exists()
    assert client.get("/api/trash").json()["items"] == []

    second_move = client.post("/api/inbox/damaged/trash").json()["results"]
    assert next(
        result
        for result in second_move
        if result["relative_path"] == "b/nested/broken.jpg"
    )["status"] == "trashed"
    damaged_trash_file = (
        main.settings.trash_root / "damaged" / "b" / "nested" / "broken.jpg"
    )
    damaged_trash_file.unlink()
    stale_trash_item = client.get("/api/trash").json()["items"][0]
    assert stale_trash_item["relative_path"] == "b/nested/broken.jpg"
    missing_restore = client.post(
        f"/api/trash/{stale_trash_item['action_id']}/restore"
    )
    assert missing_restore.status_code == 409
    assert "no longer available" in missing_restore.json()["detail"]
    with test_session() as db:
        assert db.get(InboxItem, inbox_item_id) is not None
        assert db.scalar(
            select(InboxFileAction).where(
                InboxFileAction.inbox_item_id == inbox_item_id,
                InboxFileAction.status == "trashed",
            )
        ) is None
    client.get("/api/inbox")
    with test_session() as db:
        assert db.get(InboxItem, inbox_item_id) is None


def test_bulk_exact_inbox_trash_moves_all_session_items(inbox_client) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    library_original = photo_root / "library-original.jpg"
    library_original.write_bytes(b"library original")
    moved_files = {
        "first/copy.jpg": b"first exact copy",
        "second/copy.jpg": b"second exact copy",
    }
    item_ids = []
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        for relative_path, contents in moved_files.items():
            path = inbox_root / relative_path
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(contents)
            file_stat = path.stat()
            item = InboxItem(
                scan_id=scan.id,
                relative_path=relative_path,
                file_name=path.name,
                file_size=file_stat.st_size,
                modified_ns=file_stat.st_mtime_ns,
                status="exact_duplicate",
            )
            db.add(item)
            db.flush()
            item_ids.append(str(item.id))
        scan_id = scan.id
        db.commit()

    response = client.post(
        f"/api/inbox/scans/{scan_id}/exact/trash",
        json={"item_ids": item_ids},
    )

    assert response.status_code == 200
    assert response.json() == {"moved": 2, "failed": []}
    for relative_path, contents in moved_files.items():
        assert not (inbox_root / relative_path).exists()
        assert (main.settings.trash_root / relative_path).read_bytes() == contents
    assert library_original.read_bytes() == b"library original"
    assert client.get("/api/trash").json()["total"] == 2


def test_bulk_exact_inbox_trash_scopes_items_and_reports_partial_failures(
    inbox_client,
) -> None:
    client, test_session, _, inbox_root = inbox_client
    contents_by_path = {
        "move.jpg": b"exact copy",
        "collision.jpg": b"unchanged collision source",
        "changed.jpg": b"scanned contents",
        "possible.jpg": b"possible match",
        "other-scan.jpg": b"other scan",
    }
    with test_session() as db:
        scan = InboxScan(status="completed")
        other_scan = InboxScan(status="completed")
        db.add_all([scan, other_scan])
        db.flush()
        items = {}
        for relative_path, contents in contents_by_path.items():
            path = inbox_root / relative_path
            path.write_bytes(contents)
            file_stat = path.stat()
            item = InboxItem(
                scan_id=other_scan.id if relative_path == "other-scan.jpg" else scan.id,
                relative_path=relative_path,
                file_name=path.name,
                file_size=file_stat.st_size,
                modified_ns=file_stat.st_mtime_ns,
                status=(
                    "possible_match"
                    if relative_path == "possible.jpg"
                    else "exact_duplicate"
                ),
            )
            db.add(item)
            db.flush()
            items[relative_path] = item.id
        scan_id = scan.id
        db.commit()

    collision = main.settings.trash_root / "collision.jpg"
    collision.parent.mkdir(parents=True, exist_ok=True)
    collision.write_bytes(b"preserve existing trash file")
    (inbox_root / "changed.jpg").write_bytes(b"changed after scan")
    item_ids = [
        str(items[path])
        for path in (
            "move.jpg",
            "collision.jpg",
            "changed.jpg",
            "possible.jpg",
            "other-scan.jpg",
        )
    ]

    response = client.post(
        f"/api/inbox/scans/{scan_id}/exact/trash",
        json={"item_ids": item_ids + [item_ids[0]]},
    )

    assert response.status_code == 200
    result = response.json()
    assert result["moved"] == 1
    assert {failure["relative_path"] for failure in result["failed"]} == {
        "collision.jpg",
        "changed.jpg",
        "possible.jpg",
        "other-scan.jpg",
    }
    assert "already exists" in next(
        failure["error"]
        for failure in result["failed"]
        if failure["relative_path"] == "collision.jpg"
    )
    assert "changed after it was scanned" in next(
        failure["error"]
        for failure in result["failed"]
        if failure["relative_path"] == "changed.jpg"
    )
    assert not (inbox_root / "move.jpg").exists()
    assert (inbox_root / "collision.jpg").read_bytes() == contents_by_path["collision.jpg"]
    assert (inbox_root / "changed.jpg").read_bytes() == b"changed after scan"
    assert (inbox_root / "possible.jpg").read_bytes() == contents_by_path["possible.jpg"]
    assert (inbox_root / "other-scan.jpg").read_bytes() == contents_by_path["other-scan.jpg"]
    assert collision.read_bytes() == b"preserve existing trash file"
    assert (main.settings.trash_root / "move.jpg").read_bytes() == contents_by_path["move.jpg"]


def test_trash_rejects_unmatched_inbox_files_and_path_traversal(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    outside = inbox_root.parent / "outside.jpg"
    outside.write_bytes(b"leave this file alone")
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        unmatched = InboxItem(
            scan_id=scan.id,
            relative_path="outside.jpg",
            file_name="outside.jpg",
            status="unmatched",
        )
        unsafe = InboxItem(
            scan_id=scan.id,
            relative_path="../outside.jpg",
            file_name="outside.jpg",
            status="possible_match",
        )
        db.add_all([unmatched, unsafe])
        db.commit()
        unmatched_id = unmatched.id
        unsafe_id = unsafe.id

    assert client.post(f"/api/inbox/items/{unmatched_id}/trash").status_code == 409
    assert client.post(f"/api/inbox/items/{unsafe_id}/trash").status_code == 400
    assert outside.read_bytes() == b"leave this file alone"
    assert not main.settings.trash_root.exists() or list(main.settings.trash_root.iterdir()) == []


def test_trash_refresh_removes_manually_removed_files_and_inbox_history(inbox_client) -> None:
    client, test_session, photo_root, _ = inbox_client
    trashed_file = main.settings.trash_root / "trip" / "removed.jpg"
    trashed_file.parent.mkdir(parents=True)
    trashed_file.write_bytes(b"moved file")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "original.jpg"),
            file_name="original.jpg",
        )
        scan = InboxScan(status="completed")
        db.add_all([photo, scan])
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="trip/removed.jpg",
            file_name="removed.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path="trip/removed.jpg",
            status="trashed",
        )
        match = InboxMatch(inbox_item_id=item.id, photo_id=photo.id)
        db.add_all([action, match])
        db.commit()
        action_id = action.id
        item_id = item.id
    preview_paths = [
        inbox_storyboard_preview_path(
            tasks.settings.preview_root, item_id, frame_index
        )
        for frame_index in range(3)
    ]
    for preview_path in preview_paths:
        preview_path.parent.mkdir(parents=True, exist_ok=True)
        preview_path.write_bytes(b"preview")

    visible_trash = client.get("/api/trash")
    assert visible_trash.status_code == 200
    assert [
        entry["action_id"] for entry in visible_trash.json()["items"]
    ] == [str(action_id)]

    trashed_file.unlink()
    refreshed_trash = client.get("/api/trash")

    assert refreshed_trash.status_code == 200
    assert refreshed_trash.json()["items"] == []
    with test_session() as db:
        assert db.get(InboxFileAction, action_id) is None
        assert db.get(InboxItem, item_id) is None
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == item_id)
        ) is None
    assert all(not preview_path.exists() for preview_path in preview_paths)
    assert client.post(f"/api/trash/{action_id}/restore").status_code == 404

    refreshed_inbox = client.get("/api/inbox")
    assert refreshed_inbox.status_code == 200
    assert refreshed_inbox.json()["items"] == []


@pytest.mark.parametrize("active_status", ["moving", "restoring"])
def test_trash_refresh_preserves_records_during_active_file_action(
    inbox_client, active_status
) -> None:
    client, test_session, _, _ = inbox_client
    main.settings.trash_root.mkdir()
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        trashed_item = InboxItem(
            scan_id=scan.id,
            relative_path="already-trashed.jpg",
            file_name="already-trashed.jpg",
            status="exact_duplicate",
        )
        active_item = InboxItem(
            scan_id=scan.id,
            relative_path="in-progress.jpg",
            file_name="in-progress.jpg",
            status="possible_match",
        )
        db.add_all([trashed_item, active_item])
        db.flush()
        trashed_action = InboxFileAction(
            inbox_item_id=trashed_item.id,
            relative_path=trashed_item.relative_path,
            status="trashed",
        )
        active_action = InboxFileAction(
            inbox_item_id=active_item.id,
            relative_path=active_item.relative_path,
            status=active_status,
        )
        db.add_all([trashed_action, active_action])
        db.commit()
        trashed_item_id = trashed_item.id
        active_item_id = active_item.id
        trashed_action_id = trashed_action.id
        active_action_id = active_action.id

    response = client.get("/api/trash?check_files=true")

    assert response.status_code == 200
    assert [
        item["action_id"] for item in response.json()["items"]
    ] == [str(trashed_action_id)]
    with test_session() as db:
        assert db.get(InboxItem, trashed_item_id) is not None
        assert db.get(InboxItem, active_item_id) is not None
        assert db.get(InboxFileAction, trashed_action_id) is not None
        assert db.get(InboxFileAction, active_action_id).status == active_status


def test_inbox_refresh_deletes_missing_items_and_dependent_history(inbox_client) -> None:
    client, test_session, photo_root, _ = inbox_client
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "original.jpg"),
            file_name="original.jpg",
        )
        scan = InboxScan(status="completed", total_items=1)
        db.add_all([photo, scan])
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="missing.jpg",
            file_name="missing.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        match = InboxMatch(inbox_item_id=item.id, photo_id=photo.id)
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path="missing.jpg",
            status="failed",
        )
        db.add_all([match, action])
        db.commit()
        item_id = item.id
        match_key = (item.id, photo.id)
        action_id = action.id

    response = client.get("/api/inbox")

    assert response.status_code == 200
    assert response.json()["items"] == []
    assert response.json()["scan"]["total_items"] == 0
    with test_session() as db:
        assert db.get(InboxItem, item_id) is None
        assert db.get(InboxMatch, match_key) is None
        assert db.get(InboxFileAction, action_id) is None


def test_inbox_refresh_removes_items_with_non_directory_parent(inbox_client) -> None:
    client, test_session, _, inbox_root = inbox_client
    (inbox_root / "not-a-directory").write_text("not a directory")
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="not-a-directory/missing.jpg",
            file_name="missing.jpg",
            status="unmatched",
        )
        db.add(item)
        db.commit()
        item_id = item.id

    response = client.get("/api/inbox")

    assert response.status_code == 200
    assert response.json()["items"] == []
    with test_session() as db:
        assert db.get(InboxItem, item_id) is None


@pytest.mark.parametrize("status", ["moving", "trashed", "restoring"])
def test_inbox_refresh_preserves_items_with_active_file_actions(inbox_client, status) -> None:
    client, test_session, _, _ = inbox_client
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="in-progress.jpg",
            file_name="in-progress.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path=item.relative_path,
            status=status,
        )
        db.add(action)
        db.commit()
        item_id = item.id
        action_id = action.id

    response = client.get("/api/inbox")

    assert response.status_code == 200
    assert response.json()["items"] == []
    with test_session() as db:
        assert db.get(InboxItem, item_id) is not None
        assert db.get(InboxFileAction, action_id).status == status


@pytest.mark.parametrize(
    ("folder_name", "endpoint"),
    [("inbox_root", "/api/inbox"), ("trash_root", "/api/trash")],
)
def test_refresh_does_not_reconcile_when_folder_is_unavailable(
    inbox_client, monkeypatch, folder_name, endpoint
) -> None:
    client, test_session, photo_root, _ = inbox_client
    missing_folder = photo_root.parent / f"missing-{folder_name}"
    monkeypatch.setattr(main.settings, folder_name, missing_folder)
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="retained.jpg",
            file_name="retained.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path="retained.jpg",
            status="trashed",
        )
        db.add(action)
        db.commit()
        item_id = item.id
        action_id = action.id

    response = client.get(endpoint)

    assert response.status_code == 503
    with test_session() as db:
        assert db.get(InboxItem, item_id) is not None
        assert db.get(InboxFileAction, action_id) is not None


def test_trash_listing_does_not_follow_symlinked_trash_paths(inbox_client) -> None:
    client, test_session, _, _ = inbox_client
    trash_root = main.settings.trash_root
    trash_root.mkdir()
    external_directory = trash_root.parent / "external-trash"
    external_directory.mkdir()
    external_file = external_directory / "kept.jpg"
    external_file.write_bytes(b"outside trash")
    (trash_root / "linked").symlink_to(external_directory, target_is_directory=True)
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="linked/kept.jpg",
            file_name="kept.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path="linked/kept.jpg",
            status="trashed",
        )
        db.add(action)
        db.commit()
        action_id = action.id

    response = client.get("/api/trash")

    assert response.status_code == 200
    assert [entry["action_id"] for entry in response.json()["items"]] == [
        str(action_id)
    ]
    with test_session() as db:
        assert db.get(InboxFileAction, action_id).status == "trashed"
    assert external_file.read_bytes() == b"outside trash"


def test_trash_listing_is_paginated_and_does_not_stat_each_record(
    inbox_client, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, _, _ = inbox_client
    trash_root = main.settings.trash_root
    trash_root.mkdir()
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        for index in range(205):
            relative_path = f"item-{index:03}.jpg"
            file_path = trash_root / relative_path
            file_path.write_bytes(relative_path.encode())
            item = InboxItem(
                scan_id=scan.id,
                relative_path=relative_path,
                file_name=relative_path,
                file_size=file_path.stat().st_size,
                status="exact_duplicate",
            )
            db.add(item)
            db.flush()
            db.add(
                InboxFileAction(
                    inbox_item_id=item.id,
                    relative_path=relative_path,
                    status="trashed",
                    created_at=datetime(2024, 1, 1) + timedelta(seconds=index),
                )
            )
        db.commit()

    def fail_if_file_is_statted(*_args, **_kwargs):
        raise AssertionError("listing must not validate individual Trash paths")

    monkeypatch.setattr(main, "_regular_file_exists", fail_if_file_is_statted)
    pages = [
        client.get(f"/api/trash?limit=100&offset={offset}").json()
        for offset in (0, 100, 200)
    ]

    assert [page["total"] for page in pages] == [205, 205, 205]
    assert [page["offset"] for page in pages] == [0, 100, 200]
    assert [page["limit"] for page in pages] == [100, 100, 100]
    assert [len(page["items"]) for page in pages] == [100, 100, 5]
    all_paths = [
        item["relative_path"]
        for page in pages
        for item in page["items"]
    ]
    assert len(set(all_paths)) == 205
    assert all_paths[0] == "item-204.jpg"
    assert all_paths[-1] == "item-000.jpg"


def test_restore_removes_only_the_requested_stale_action_when_trash_has_files(
    inbox_client,
) -> None:
    client, test_session, _, _ = inbox_client
    trash_root = main.settings.trash_root
    existing_file = trash_root / "still-here.jpg"
    existing_file.parent.mkdir(parents=True)
    existing_file.write_bytes(b"still in Trash")
    missing_relative_path = "missing.jpg"
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        missing_item = InboxItem(
            scan_id=scan.id,
            relative_path=missing_relative_path,
            file_name=missing_relative_path,
            status="exact_duplicate",
        )
        existing_item = InboxItem(
            scan_id=scan.id,
            relative_path="still-here.jpg",
            file_name="still-here.jpg",
            status="exact_duplicate",
        )
        db.add_all([missing_item, existing_item])
        db.flush()
        missing_action = InboxFileAction(
            inbox_item_id=missing_item.id,
            relative_path=missing_relative_path,
            status="trashed",
        )
        existing_action = InboxFileAction(
            inbox_item_id=existing_item.id,
            relative_path="still-here.jpg",
            status="trashed",
        )
        db.add_all([missing_action, existing_action])
        db.commit()
        missing_item_id = missing_item.id
        missing_action_id = missing_action.id
        existing_action_id = existing_action.id

    listed = client.get("/api/trash")
    assert listed.status_code == 200
    assert listed.json()["total"] == 2
    assert {item["action_id"] for item in listed.json()["items"]} == {
        str(missing_action_id),
        str(existing_action_id),
    }

    restore = client.post(f"/api/trash/{missing_action_id}/restore")

    assert restore.status_code == 409
    assert "no longer available" in restore.json()["detail"]
    with test_session() as db:
        assert db.get(InboxFileAction, missing_action_id) is None
        assert db.get(InboxItem, missing_item_id) is not None
        assert db.get(InboxFileAction, existing_action_id) is not None
    assert existing_file.read_bytes() == b"still in Trash"


def test_trash_check_on_open_removes_only_missing_file_records(inbox_client) -> None:
    client, test_session, _, _ = inbox_client
    trash_root = main.settings.trash_root
    existing_file = trash_root / "still-here.jpg"
    existing_file.parent.mkdir(parents=True)
    existing_file.write_bytes(b"still in Trash")
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        missing_item = InboxItem(
            scan_id=scan.id,
            relative_path="missing.jpg",
            file_name="missing.jpg",
            status="exact_duplicate",
        )
        existing_item = InboxItem(
            scan_id=scan.id,
            relative_path="still-here.jpg",
            file_name="still-here.jpg",
            status="exact_duplicate",
        )
        db.add_all([missing_item, existing_item])
        db.flush()
        missing_action = InboxFileAction(
            inbox_item_id=missing_item.id,
            relative_path="missing.jpg",
            status="trashed",
        )
        existing_action = InboxFileAction(
            inbox_item_id=existing_item.id,
            relative_path="still-here.jpg",
            status="trashed",
        )
        db.add_all([missing_action, existing_action])
        db.commit()
        missing_item_id = missing_item.id
        missing_action_id = missing_action.id
        existing_item_id = existing_item.id
        existing_action_id = existing_action.id

    unchecked = client.get("/api/trash")
    assert unchecked.status_code == 200
    assert unchecked.json()["total"] == 2

    checked = client.get("/api/trash?check_files=true")

    assert checked.status_code == 200
    assert checked.json()["total"] == 1
    assert [item["action_id"] for item in checked.json()["items"]] == [
        str(existing_action_id)
    ]
    with test_session() as db:
        assert db.get(InboxFileAction, missing_action_id) is None
        assert db.get(InboxItem, missing_item_id) is not None
        assert db.get(InboxFileAction, existing_action_id) is not None
        assert db.get(InboxItem, existing_item_id) is not None
    assert existing_file.read_bytes() == b"still in Trash"


def test_trash_refresh_removes_actions_for_non_file_paths(inbox_client) -> None:
    client, test_session, _, _ = inbox_client
    non_file = main.settings.trash_root / "trip" / "not-a-file.jpg"
    non_file.mkdir(parents=True)
    with test_session() as db:
        scan = InboxScan(status="completed")
        db.add(scan)
        db.flush()
        item = InboxItem(
            scan_id=scan.id,
            relative_path="trip/not-a-file.jpg",
            file_name="not-a-file.jpg",
            status="possible_match",
        )
        db.add(item)
        db.flush()
        action = InboxFileAction(
            inbox_item_id=item.id,
            relative_path=item.relative_path,
            status="trashed",
        )
        db.add(action)
        db.commit()
        item_id = item.id
        action_id = action.id

    response = client.get("/api/trash")

    assert response.status_code == 200
    assert response.json()["items"] == []
    with test_session() as db:
        assert db.get(InboxFileAction, action_id) is None
    assert client.get("/api/inbox").json()["items"] == []
    with test_session() as db:
        assert db.get(InboxItem, item_id) is None
