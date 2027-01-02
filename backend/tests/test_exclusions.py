from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from celery.exceptions import Retry
from fastapi import BackgroundTasks
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.db import Base
from app.exclusions import is_excluded
from app.models import (
    AppSetting,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    Scan,
    ScanExclusion,
    ScanExternalPath,
    ScanItem,
    ScanSourceCount,
    Source,
    UnsupportedFile,
)
from app.previews import library_preview_path, storyboard_preview_path


@pytest.fixture
def exclusion_app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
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
        tasks.process_library_item,
        "apply_async",
        lambda args, task_id=None: tasks.process_library_item.run(*args),
    )
    pending_library_directories = []
    draining_library_directories = False
    release_traversal_lock = tasks._release_traversal_lock

    def enqueue_library_directory(args, task_id=None, **_kwargs):
        pending_library_directories.append(args)
        return SimpleNamespace(id=task_id)

    def release_and_drain_library_directories(task_id):
        nonlocal draining_library_directories
        release_traversal_lock(task_id)
        if draining_library_directories:
            return
        draining_library_directories = True
        try:
            while pending_library_directories:
                tasks.scan_library.run(*pending_library_directories.pop(0))
        finally:
            draining_library_directories = False

    monkeypatch.setattr(tasks.scan_library, "apply_async", enqueue_library_directory)
    monkeypatch.setattr(
        tasks, "_release_traversal_lock", release_and_drain_library_directories
    )
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda args, task_id=None, **kwargs: None,
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    class FakeRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None, nx=False):
            if nx and key in self.values:
                return False
            self.values[key] = value
            return True

        def delete(self, key):
            self.values.pop(key, None)

        def incr(self, key):
            value = int(self.values.get(key, "0")) + 1
            self.values[key] = str(value)
            return value

        def scan_iter(self, _pattern):
            prefix = _pattern.removesuffix("*")
            return [key for key in self.values if key.startswith(prefix)]

        def hgetall(self, _key):
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    monkeypatch.setattr(tasks, "control_redis", main.control_redis)
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", "")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root_2", "")
    with TestClient(main.app) as client:
        yield client, test_session, photo_root
    engine.dispose()


def calculate_source_counts(client, folder: str = ""):
    response = client.post(
        "/api/library/source/counts", params={"folder": folder}
    )
    assert response.status_code == 202
    return response


def run_queued_library_scan_tasks(queued_tasks) -> None:
    while queued_tasks:
        tasks.scan_library.run(*queued_tasks.pop(0))


def test_scan_start_snapshots_shared_exclusions(exclusion_app, monkeypatch) -> None:
    client, test_session, _ = exclusion_app
    monkeypatch.setattr(main.scan_library, "apply_async", lambda args, **kwargs: None)
    monkeypatch.setattr(main.scan_inbox, "apply_async", lambda args: None)
    patterns = ["*.tmp", "archive/"]
    assert client.put(
        "/api/settings/exclusions", json={"patterns": patterns}
    ).status_code == 200
    assert client.put(
        "/api/settings/exclusions", json={"patterns": ["../outside.jpg"]}
    ).status_code == 422
    assert client.put(
        "/api/settings/exclusions", json={"patterns": ["C:/outside.jpg"]}
    ).status_code == 422

    library_response = client.post("/api/scans")
    inbox_response = client.post("/api/inbox/scans")

    assert library_response.status_code == 202
    assert inbox_response.status_code == 202
    with test_session() as db:
        snapshots = db.query(ScanExclusion).all()
        assert {(row.scan_type, row.patterns) for row in snapshots} == {
            ("library", "*.tmp\narchive"),
            ("inbox", "*.tmp\narchive"),
        }


def test_git_is_excluded_by_default_from_library_and_inbox(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    monkeypatch.setattr(main.scan_library, "apply_async", lambda args, **kwargs: None)
    monkeypatch.setattr(main.scan_inbox, "apply_async", lambda args: None)
    assert client.get("/api/settings/exclusions").json()["patterns"] == [".git"]

    library_response = client.post("/api/scans")
    inbox_response = client.post("/api/inbox/scans")
    assert library_response.status_code == 202
    assert inbox_response.status_code == 202
    with test_session() as db:
        snapshots = db.query(ScanExclusion).all()
        assert {(row.scan_type, row.patterns) for row in snapshots} == {
            ("library", ".git"),
            ("inbox", ".git"),
        }

    from PIL import Image

    git_dir = photo_root / ".git"
    git_dir.mkdir()
    Image.new("RGB", (80, 60), "black").save(git_dir / "hidden.jpg")
    visible_dir = photo_root / "photos"
    visible_dir.mkdir()
    Image.new("RGB", (80, 60), "white").save(visible_dir / "visible.jpg")
    (visible_dir / "raw-photo.CR2").write_bytes(b"cataloged raw photo")
    (visible_dir / "raw-photo.NEF").write_bytes(b"cataloged NEF photo")
    monkeypatch.setattr(tasks.process_photo, "apply_async", lambda *args, **kwargs: None)
    progress_updates = []
    monkeypatch.setattr(
        tasks,
        "_update_active_task",
        lambda _task_id, _task, **updates: progress_updates.append(updates),
    )
    pending_directories = []

    def enqueue_directory(args, task_id=None, **_kwargs):
        if len(args) == 3:
            pending_directories.append(args)

    monkeypatch.setattr(tasks.scan_library, "apply_async", enqueue_directory)

    with test_session() as db:
        scan = db.get(Scan, UUID(library_response.json()["id"]))
        source_id = scan.source_id
        scan_id = scan.id

    tasks.scan_library.run(str(scan_id), str(source_id))
    run_queued_library_scan_tasks(pending_directories)

    with test_session() as db:
        assert {photo.file_name for photo in db.query(Photo).all()} == {
            "visible.jpg",
            "raw-photo.CR2",
            "raw-photo.NEF",
        }
        assert db.query(UnsupportedFile).count() == 0
    assert any(
        update.get("current_path") == str(visible_dir / "raw-photo.CR2")
        and update.get("library_files_discovered", 0) >= 1
        for update in progress_updates
    )
    assert any(
        update.get("current_path") == str(visible_dir / "raw-photo.NEF")
        for update in progress_updates
    )
    item_updates = [
        update
        for update in progress_updates
        if update.get("current_path") == str(visible_dir / "visible.jpg")
        and "scan_id" in update
    ]
    assert item_updates
    assert item_updates[0]["scan_id"] == str(scan_id)
    assert isinstance(item_updates[0]["scan_id"], str)
    assert progress_updates[-1]["library_jobs_queued"] == 3
    assert progress_updates[-1]["library_files_discovered"] == 3


def test_library_scan_queues_only_one_directory_level_at_a_time(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    (photo_root / "nested" / "deep").mkdir(parents=True)
    for path in (
        photo_root / "root.jpg",
        photo_root / "nested" / "nested.jpg",
        photo_root / "nested" / "deep" / "deep.jpg",
    ):
        path.write_bytes(b"photo bytes")
    queued_directories = []
    queued_files = []
    monkeypatch.setattr(
        tasks.scan_library,
        "apply_async",
        lambda args, **kwargs: queued_directories.append(args),
    )
    monkeypatch.setattr(
        tasks.process_library_item,
        "apply_async",
        lambda args, **kwargs: queued_files.append(args),
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued")
        db.add(scan)
        db.commit()
        scan_id = scan.id
        source_id = source.id

    tasks.scan_library.run(str(scan_id), str(source_id))
    assert len(queued_directories) == 1
    assert queued_files == []
    tasks.scan_library.run(*queued_directories.pop(0))
    assert len(queued_directories) == 1
    assert len(queued_files) == 1
    with test_session() as db:
        assert {
            item.relative_path
            for item in db.query(ScanItem).filter_by(scan_id=scan_id).all()
        } == {"", "root.jpg", "nested"}
        assert db.get(Scan, scan_id).discovered_files == 1

    tasks.scan_library.run(*queued_directories.pop(0))
    assert len(queued_directories) == 1
    assert len(queued_files) == 2
    with test_session() as db:
        assert db.get(Scan, scan_id).discovered_files == 2
        assert {
            item.relative_path
            for item in db.query(ScanItem).filter_by(scan_id=scan_id).all()
        } == {"", "root.jpg", "nested", "nested/nested.jpg", "nested/deep"}


def test_active_folder_scan_updates_source_and_ancestor_counts(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    album = photo_root / "album"
    album.mkdir()
    empty_folder = album / "empty"
    empty_folder.mkdir()
    photo_path = album / "new.jpg"
    Image.new("RGB", (20, 20), color="red").save(photo_path)
    monkeypatch.setattr(
        tasks.settings, "preview_root", photo_root.parent / "previews"
    )
    queued_directories = []
    queued_files = []
    queued_photo_jobs = []
    monkeypatch.setattr(
        tasks.scan_library,
        "apply_async",
        lambda args, **kwargs: queued_directories.append(args),
    )
    monkeypatch.setattr(
        tasks.process_library_item,
        "apply_async",
        lambda args, **kwargs: queued_files.append(args),
    )
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda args, **kwargs: queued_photo_jobs.append(args),
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued", scope_path="album")
        db.add(scan)
        db.commit()
        source_id = source.id
        scan_id = scan.id

    from app.source_inventory_cache import set_source_inventory_summary

    source_counts = {
        "cataloged_photos": 3,
        "processing_incomplete": 2,
        "preview_unavailable": 2,
        "exact_fingerprint_missing": 2,
        "visual_fingerprint_missing": 2,
    }
    album_counts = {
        "cataloged_photos": 2,
        "processing_incomplete": 1,
        "preview_unavailable": 1,
        "exact_fingerprint_missing": 1,
        "visual_fingerprint_missing": 1,
    }
    assert set_source_inventory_summary(
        tasks.control_redis,
        str(source_id),
        {
            "library_counts_known": True,
            "source_counts": source_counts,
            "folder_counts": {"album": album_counts},
            "folders": {"album": "album"},
        },
    )

    tasks.scan_library.run(str(scan_id), str(source_id))
    live_folder = client.get("/api/library/source?folder=album").json()
    assert live_folder["scan_active"] is True
    assert live_folder["counts"]["cataloged_photos"] == 0
    assert (
        client.post("/api/library/source/counts?folder=album").status_code == 409
    )
    live_root = client.get("/api/library/source").json()
    assert live_root["counts"]["cataloged_photos"] == 1

    tasks.scan_library.run(*queued_directories.pop(0))
    assert len(queued_files) == 1
    assert len(queued_directories) == 1
    tasks.scan_library.run(*queued_directories.pop(0))
    empty_folder_counts = client.get(
        "/api/library/source?folder=album/empty"
    ).json()
    assert empty_folder_counts["counts_known"] is True
    assert empty_folder_counts["counts"]["cataloged_photos"] == 0

    file_task_args = queued_files.pop(0)
    tasks.process_library_item.run(*file_task_args)
    tasks.process_library_item.run(*file_task_args)

    live_folder = client.get("/api/library/source?folder=album").json()
    assert live_folder["counts"]["cataloged_photos"] == 1
    assert live_folder["counts"]["processing_incomplete"] == 1
    live_root = client.get("/api/library/source").json()
    assert live_root["counts"]["cataloged_photos"] == 2
    assert live_root["counts"]["processing_incomplete"] == 2
    assert len(queued_photo_jobs) == 1
    with test_session() as db:
        assert db.get(Scan, scan_id).traversal_complete is True
        album_count = db.query(ScanSourceCount).filter_by(
            scan_id=scan_id, folder_path="album"
        ).one()
        assert json.loads(album_count.counts)["cataloged_photos"] == 1
    tasks.process_photo.run(*queued_photo_jobs.pop(0))

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "completed"
        assert db.query(ScanSourceCount).filter_by(scan_id=scan_id).count() == 0
    client.get("/api/library/source?folder=album")
    completed_counts = client.get("/api/library/source?folder=album").json()
    assert completed_counts["scan_active"] is False
    assert completed_counts["counts"]["cataloged_photos"] == 1
    assert completed_counts["counts"]["processing_incomplete"] == 0
    assert completed_counts["counts"]["preview_unavailable"] == 0
    assert completed_counts["counts"]["exact_fingerprint_missing"] == 0
    assert completed_counts["counts"]["visual_fingerprint_missing"] == 0


def test_source_counts_use_running_scan_before_a_newer_queued_scan(exclusion_app) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "first").mkdir()
    now = datetime.now(timezone.utc)
    live_counts = {
        "cataloged_photos": 7,
        "processing_incomplete": 0,
        "preview_unavailable": 0,
        "exact_fingerprint_missing": 0,
        "visual_fingerprint_missing": 0,
    }

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        running_scan = Scan(
            source_id=source.id,
            status="scanning",
            scope_path="first",
            created_at=now,
        )
        queued_scan = Scan(
            source_id=source.id,
            status="queued",
            scope_path="second",
            created_at=now + timedelta(seconds=1),
        )
        db.add_all([running_scan, queued_scan])
        db.flush()
        db.add(
            ScanSourceCount(
                scan_id=running_scan.id,
                folder_path="",
                counts=json.dumps(live_counts),
                counts_known=True,
            )
        )
        db.commit()

    result = client.get("/api/library/source").json()
    assert result["scan_active"] is True
    assert result["scan_scope_path"] == "first"
    assert result["counts"]["cataloged_photos"] == 7


def test_library_excluded_photo_is_not_marked_missing(exclusion_app) -> None:
    client, test_session, photo_root = exclusion_app
    excluded_directory = photo_root / "archive"
    excluded_directory.mkdir()
    (excluded_directory / "old.jpg").write_bytes(b"kept outside scan")

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(excluded_directory / "old.jpg"),
            file_name="old.jpg",
            availability="available",
            last_seen_scan_id=uuid4(),
        )
        missing_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "missing.jpg"),
            file_name="missing.jpg",
            availability="available",
            last_seen_scan_id=uuid4(),
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all([photo, missing_photo, scan])
        db.flush()
        db.add(
            ScanExclusion(
                scan_type="library",
                scan_id=scan.id,
                patterns="archive",
            )
        )
        db.commit()
        photo_id = photo.id
        missing_photo_id = missing_photo.id
        scan_id = scan.id
        source_id = source.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        photo = db.get(Photo, photo_id)
        scan = db.get(Scan, scan_id)
        assert photo.availability == "available"
        assert photo.last_seen_scan_id == scan.id
        assert scan.status == "failed"
        assert "catalog entries were left unchanged" in scan.error

    response = client.post(f"/api/scans/{scan_id}/confirm-empty")
    assert response.status_code == 409
    with test_session() as db:
        assert db.get(Photo, photo_id).availability == "available"
        assert db.get(Photo, missing_photo_id).availability == "available"


def test_library_scan_tracks_unsupported_files_and_reconciles_complete_scan(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "clip.XYZ").write_bytes(b"unsupported bytes")
    (photo_root / "second.xyz").write_bytes(b"second unsupported")
    (photo_root / "README").write_bytes(b"extensionless bytes")
    excluded_directory = photo_root / "archive"
    excluded_directory.mkdir()
    (excluded_directory / "kept.mkv").write_bytes(b"excluded file")
    monkeypatch.setattr(tasks.process_photo, "apply_async", lambda *args, **kwargs: None)
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued")
        db.add(scan)
        db.flush()
        db.add(
            ScanExclusion(
                scan_type="library",
                scan_id=scan.id,
                patterns="archive",
            )
        )
        db.add_all(
            [
                UnsupportedFile(
                    location="library",
                    relative_path="gone.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/kept.mkv",
                    extension=".mkv",
                    file_size=14,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        source_id = source.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        records = {
            record.relative_path: record
            for record in db.query(UnsupportedFile).all()
        }
        assert set(records) == {
            "clip.XYZ",
            "second.xyz",
            "README",
            "archive/kept.mkv",
        }
        assert records["clip.XYZ"].extension == ".xyz"
        assert records["clip.XYZ"].file_size == len(b"unsupported bytes")
        assert records["README"].extension is None
        assert records["README"].file_size == len(b"extensionless bytes")
        assert records["archive/kept.mkv"].last_seen_scan_id == scan_id

    response = client.get("/api/unsupported-files")
    assert response.status_code == 200
    buckets = {
        (bucket["location"], bucket["extension"]): bucket
        for bucket in response.json()["buckets"]
    }
    assert buckets[("library", ".xyz")]["files"] == 2
    assert buckets[("library", ".xyz")]["bytes"] == len(b"unsupported bytessecond unsupported")
    assert buckets[("library", None)]["files"] == 1
    paths = client.get(
        "/api/unsupported-files?location=library&extension=.xyz"
    ).json()
    assert paths["total"] == 2
    assert paths["items"][0]["relative_path"] == "clip.XYZ"
    assert paths["items"][0]["file_size"] == len(b"unsupported bytes")
    next_page = client.get(
        "/api/unsupported-files?location=library&extension=.xyz&limit=1&offset=1"
    ).json()
    assert next_page["total"] == 2
    assert next_page["items"][0]["relative_path"] == "second.xyz"


def test_incomplete_library_scan_does_not_reconcile_unsupported_files(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued")
        db.add(scan)
        db.flush()
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="unseen.mov",
                extension=".mov",
                file_size=12,
                modified_ns=0,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()
        scan_id = scan.id
        source_id = source.id

    original_scandir = tasks.os.scandir

    def incomplete_scandir(path):
        if Path(path) == photo_root:
            raise PermissionError("scan traversal blocked")
        return original_scandir(path)

    monkeypatch.setattr(tasks.os, "scandir", incomplete_scandir)
    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "failed"
        assert db.query(UnsupportedFile).filter_by(relative_path="unseen.mov").one()


def test_failed_library_item_skips_missing_and_unsupported_reconciliation(
    exclusion_app,
) -> None:
    _, test_session, photo_root = exclusion_app
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "old.jpg"),
            file_name="old.jpg",
            availability="available",
        )
        scan = Scan(
            source_id=source.id,
            status="scanning",
            discovered_files=1,
            items_total=1,
            traversal_complete=True,
        )
        db.add_all(
            [
                photo,
                scan,
                UnsupportedFile(
                    location="library",
                    relative_path="old.mov",
                    extension=".mov",
                    file_size=12,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path="unreadable.jpg",
            file_path=str(photo_root / "unreadable.jpg"),
            status="processing",
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        photo_id = photo.id
        item_id = item.id

    tasks._finish_scan_item(item_id, OSError("file became unreadable"))

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "failed"
        assert db.get(Photo, photo_id).availability == "available"
        assert db.query(UnsupportedFile).filter_by(relative_path="old.mov").one()


def test_library_source_inventory_lists_folders_and_saved_file_details(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    photo_path = photo_root / "album" / "photo.jpg"
    photo_path.parent.mkdir()
    Image.new("RGB", (32, 24), "#74839a").save(photo_path)
    nested_photo = photo_root / "album" / "nested" / "other.jpg"
    nested_photo.parent.mkdir()
    Image.new("RGB", (24, 32), "#947483").save(nested_photo)
    unsupported_path = photo_root / "album" / "clip.mov"
    unsupported_path.write_bytes(b"unsupported")
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            file_size=photo_path.stat().st_size,
            availability="available",
            processing_status="complete",
            camera_make="Example",
            camera_model="Model",
            lens_model="Lens",
            width=32,
            height=24,
            latitude=45.2,
            longitude=-73.5,
        )
        nested = Photo(
            source_id=source.id,
            file_path=str(nested_photo),
            file_name=nested_photo.name,
            file_size=nested_photo.stat().st_size,
        )
        db.add_all([photo, nested])
        db.flush()
        photo.thumbnail_path = str(library_preview_path(tasks.settings.preview_root, photo.id))
        library_preview_path(tasks.settings.preview_root, photo.id).parent.mkdir(
            parents=True
        )
        library_preview_path(tasks.settings.preview_root, photo.id).write_bytes(b"preview")
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=photo_path.stat().st_size,
                modified_ns=photo_path.stat().st_mtime_ns,
                sha256="a" * 64,
                visual_hash="0" * 16,
                visual_color_hash="b" * 48,
            )
        )
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="album/clip.mov",
                extension=".mov",
                file_size=unsupported_path.stat().st_size,
                modified_ns=unsupported_path.stat().st_mtime_ns,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()

    calculate_source_counts(client)
    root_response = client.get("/api/library/source")
    assert root_response.status_code == 200
    assert root_response.json()["source_status"] == "online"
    assert root_response.json()["folders"] == [
        {
            "name": "album",
            "relative_path": "album",
            "available": None,
            "is_new": False,
            "counts_known": True,
            "counts_stale": False,
            "counts": {
                "cataloged_photos": 2,
                "processing_incomplete": 1,
                "preview_unavailable": 1,
                "exact_fingerprint_missing": 1,
                "visual_fingerprint_missing": 1,
            },
        }
    ]

    response = client.get("/api/library/source?folder=album&limit=1")
    assert response.status_code == 200
    result = response.json()
    assert result["total"] == 2
    assert result["offset"] == 0
    assert result["limit"] == 1
    assert result["folder_available"] is True
    assert result["folder_is_new"] is False
    assert result["counts_known"] is True
    assert result["counts"] == {
        "cataloged_photos": 2,
        "processing_incomplete": 1,
        "preview_unavailable": 1,
        "exact_fingerprint_missing": 1,
        "visual_fingerprint_missing": 1,
    }
    assert result["folders"] == [
        {
            "name": "nested",
            "relative_path": "album/nested",
            "available": None,
            "is_new": False,
            "counts_known": True,
            "counts_stale": False,
            "counts": {
                "cataloged_photos": 1,
                "processing_incomplete": 1,
                "preview_unavailable": 1,
                "exact_fingerprint_missing": 1,
                "visual_fingerprint_missing": 1,
            },
        }
    ]
    assert result["files"][0]["kind"] == "unsupported"
    assert result["files"][0]["extension"] == ".mov"
    next_page = client.get("/api/library/source?folder=album&limit=1&offset=1")
    photo_result = next_page.json()["files"][0]
    assert photo_result["kind"] == "photo"
    assert photo_result["camera_make"] == "Example"
    assert photo_result["camera_model"] == "Model"
    assert photo_result["lens_model"] == "Lens"
    assert photo_result["width"] == 32
    assert photo_result["height"] == 24
    assert photo_result["latitude"] == pytest.approx(45.2)
    assert photo_result["preview_available"] is True
    assert photo_result["exact_fingerprint_available"] is True
    assert photo_result["visual_fingerprint_available"] is True


def test_source_shows_synced_catalog_entries_without_local_original(
    exclusion_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, photo_root = exclusion_app
    monkeypatch.setattr(
        main.settings,
        "sync_peers",
        [SimpleNamespace(id="peer", name="Remote instance")],
    )
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        db.add(
            Photo(
                source_id=source.id,
                file_path=str(photo_root / "remote-folder" / "photo.jpg"),
                file_name="photo.jpg",
                file_size=1024,
                availability="available",
                processing_status="complete",
                sync_verification_pending=True,
                sync_verification_peer_id="peer",
            )
        )
        db.commit()

    calculate_source_counts(client)
    folders = client.get("/api/library/source").json()["folders"]
    assert any(folder["relative_path"] == "remote-folder" for folder in folders)

    response = client.get("/api/library/source?folder=remote-folder")
    assert response.status_code == 200
    result = response.json()
    assert result["folder_available"] is False
    assert result["total"] == 1
    photo = result["files"][0]
    assert photo["relative_path"] == "remote-folder/photo.jpg"
    assert photo["sync_verification_pending"] is True
    assert photo["sync_verification_peer"] == "Remote instance"


def test_source_browsing_does_not_schedule_automatic_count_refresh(
    exclusion_app, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, test_session, photo_root = exclusion_app
    saved_path = photo_root / "saved.jpg"
    saved_path.write_bytes(b"saved catalog file")
    new_path = photo_root / "new.jpg"
    new_path.write_bytes(b"not cataloged yet")
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        db.add(
            Photo(
                source_id=source.id,
                file_path=str(saved_path),
                file_name=saved_path.name,
                file_size=saved_path.stat().st_size,
                processing_status="complete",
            )
        )
        db.commit()

    scheduled = []

    def capture_background_task(self, func, *args, **kwargs):
        scheduled.append((func, args, kwargs))

    def fail_if_summary_is_built(*_args, **_kwargs):
        raise AssertionError("Browsing must not calculate Source counts")

    with monkeypatch.context() as patch:
        patch.setattr(main, "_build_library_source_summary", fail_if_summary_is_built)
        patch.setattr(BackgroundTasks, "add_task", capture_background_task)
        result = client.get("/api/library/source")

    assert result.status_code == 200
    result = result.json()
    assert scheduled == []
    assert result["refresh_pending"] is False
    assert result["counts_known"] is False
    assert result["total"] == 2
    assert {file["relative_path"] for file in result["files"]} == {
        "new.jpg",
        "saved.jpg",
    }
    assert saved_path.read_bytes() == b"saved catalog file"
    assert new_path.read_bytes() == b"not cataloged yet"
    with test_session() as db:
        assert db.query(Photo).count() == 1
        assert db.query(UnsupportedFile).count() == 0

    with monkeypatch.context() as patch:
        patch.setattr(main, "_build_library_source_summary", fail_if_summary_is_built)
        patch.setattr(BackgroundTasks, "add_task", capture_background_task)
        refresh_response = client.post("/api/library/source/counts")
        assert refresh_response.status_code == 202
        assert len(scheduled) == 1
        func, args, kwargs = scheduled[0]
        func(*args, **kwargs)
        assert "must not calculate Source counts" in (
            client.get("/api/library/source").json()["refresh_error"]
        )



def test_source_inventory_marks_reported_nested_folder_counts_known(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    photo_path = photo_root / "2005" / "2005.08.27" / "photo.jpg"
    photo_path.parent.mkdir(parents=True)
    Image.new("RGB", (32, 24), "#74839a").save(photo_path)
    video_path = photo_path.parent / "clip.mp4"
    video_path.write_bytes(b"video")
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            file_size=photo_path.stat().st_size,
            availability="available",
            processing_status="complete",
        )
        db.add(photo)
        db.flush()
        preview_path = library_preview_path(tasks.settings.preview_root, photo.id)
        preview_path.parent.mkdir(parents=True, exist_ok=True)
        preview_path.write_bytes(b"preview")
        photo.thumbnail_path = str(preview_path)
        db.add(
            PhotoFingerprint(
                photo_id=photo.id,
                file_size=photo_path.stat().st_size,
                modified_ns=photo_path.stat().st_mtime_ns,
                sha256="a" * 64,
                visual_hash="0" * 16,
                visual_color_hash="b" * 48,
            )
        )
        video = Photo(
            source_id=source.id,
            file_path=str(video_path),
            file_name=video_path.name,
            file_size=video_path.stat().st_size,
            availability="available",
            processing_status="complete",
            is_video=True,
        )
        db.add(video)
        db.flush()
        video_preview_path = library_preview_path(
            tasks.settings.preview_root, video.id
        )
        video_preview_path.parent.mkdir(parents=True, exist_ok=True)
        video_preview_path.write_bytes(b"preview")
        video.thumbnail_path = str(video_preview_path)
        db.add(
            PhotoFingerprint(
                photo_id=video.id,
                file_size=video_path.stat().st_size,
                modified_ns=video_path.stat().st_mtime_ns,
                sha256="c" * 64,
            )
        )
        db.commit()

    calculate_source_counts(client)
    result = client.get(
        "/api/library/source?folder=2005/2005.08.27"
    ).json()
    assert result["folder_is_new"] is False
    assert result["counts_known"] is True
    assert result["counts"] == {
        "cataloged_photos": 2,
        "processing_incomplete": 0,
        "preview_unavailable": 0,
        "exact_fingerprint_missing": 0,
        "visual_fingerprint_missing": 0,
    }
    video_filter_missing = client.get(
        "/api/library/source?folder=2005/2005.08.27"
        "&visual_fingerprint_missing_filter=missing"
    ).json()
    assert video_filter_missing["total"] == 0
    video_filter_present = client.get(
        "/api/library/source?folder=2005/2005.08.27"
        "&visual_fingerprint_missing_filter=present"
    ).json()
    video_file = next(
        file for file in video_filter_present["files"]
        if file["file_name"] == "clip.mp4"
    )
    assert video_file["is_video"] is True
    assert video_file["visual_fingerprint_available"] is False


def test_source_counts_recalculate_for_selected_scope_and_preserve_stale_markers(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    photo_paths = [
        photo_root / "album" / "nested" / "photo.jpg",
        photo_root / "album" / "other" / "photo.jpg",
        photo_root / "archive" / "photo.jpg",
    ]
    for path in photo_paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        Image.new("RGB", (20, 20), "#74839a").save(path)

    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(path),
                file_name=path.name,
                processing_status="complete",
            )
            for path in photo_paths
        ]
        db.add_all(photos)
        db.commit()
        nested_photo_id = photos[0].id

    calculate_source_counts(client)
    with test_session() as db:
        db.get(Photo, nested_photo_id).processing_status = "failed"
        db.commit()
    main.mark_source_inventory_stale(
        main.control_redis, ["album/nested/photo.jpg"]
    )

    stale_root = client.get("/api/library/source").json()
    assert stale_root["counts_stale"] is True
    root_folders = {folder["relative_path"]: folder for folder in stale_root["folders"]}
    assert root_folders["album"]["counts_stale"] is True
    assert root_folders["archive"]["counts_stale"] is False
    assert root_folders["album"]["counts"]["processing_incomplete"] == 0

    calculate_source_counts(client, "album/nested")
    nested = client.get(
        "/api/library/source?folder=album/nested"
    ).json()
    assert nested["counts"]["processing_incomplete"] == 1
    assert nested["counts_stale"] is False
    album_after_nested_refresh = client.get(
        "/api/library/source?folder=album"
    ).json()
    assert album_after_nested_refresh["counts"]["cataloged_photos"] == 2
    nested_folder = next(
        folder
        for folder in album_after_nested_refresh["folders"]
        if folder["relative_path"] == "album/nested"
    )
    assert nested_folder["counts"]["cataloged_photos"] == 1

    calculate_source_counts(client, "album")
    album = client.get("/api/library/source?folder=album").json()
    assert album["counts"]["cataloged_photos"] == 2
    assert album["counts"]["processing_incomplete"] == 1
    assert album["counts_stale"] is False
    assert {
        folder["relative_path"]: folder["counts_stale"]
        for folder in album["folders"]
    } == {
        "album/nested": False,
        "album/other": False,
    }
    assert client.get("/api/library/source").json()["counts_stale"] is False

    calculate_source_counts(client)
    assert client.get("/api/library/source").json()["counts_stale"] is False


def test_source_inventory_filters_catalog_photos_before_pagination(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    folder = photo_root / "album"
    folder.mkdir()
    ready_path = folder / "ready.jpg"
    missing_path = folder / "missing.jpg"
    ready_path.write_bytes(b"ready")
    missing_path.write_bytes(b"missing")
    (folder / "00-new.jpg").write_bytes(b"new")
    unsupported_path = folder / "zzz-clip.mov"
    unsupported_path.write_bytes(b"unsupported")

    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        ready = Photo(
            source_id=source.id,
            file_path=str(ready_path),
            file_name=ready_path.name,
            processing_status="complete",
        )
        missing = Photo(
            source_id=source.id,
            file_path=str(missing_path),
            file_name=missing_path.name,
            processing_status="failed",
        )
        db.add_all([ready, missing])
        db.flush()
        ready_preview = library_preview_path(tasks.settings.preview_root, ready.id)
        ready_preview.parent.mkdir(parents=True, exist_ok=True)
        ready_preview.write_bytes(b"preview")
        ready.thumbnail_path = str(ready_preview)
        db.add(
            PhotoFingerprint(
                photo_id=ready.id,
                file_size=ready_path.stat().st_size,
                modified_ns=ready_path.stat().st_mtime_ns,
                sha256="a" * 64,
                visual_hash="0" * 16,
                visual_color_hash="b" * 48,
            )
        )
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="album/zzz-clip.mov",
                extension=".mov",
                file_size=unsupported_path.stat().st_size,
                modified_ns=unsupported_path.stat().st_mtime_ns,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()

    params = (
        "folder=album&limit=1&processing_incomplete_filter=missing"
        "&preview_unavailable_filter=missing"
        "&exact_fingerprint_missing_filter=missing"
        "&visual_fingerprint_missing_filter=missing"
    )
    pages = [
        client.get(f"/api/library/source?{params}&offset={offset}").json()
        for offset in (0, 1, 2)
    ]
    assert [page["total"] for page in pages] == [3, 3, 3]
    assert [page["files"][0]["kind"] for page in pages] == [
        "new",
        "photo",
        "unsupported",
    ]
    assert pages[1]["files"][0]["file_name"] == "missing.jpg"
    assert pages[2]["files"][0]["file_name"] == "zzz-clip.mov"

    no_matching_photos = client.get(
        "/api/library/source?folder=album&processing_incomplete_filter=present"
        "&preview_unavailable_filter=missing"
    ).json()
    assert no_matching_photos["total"] == 2
    assert [file["kind"] for file in no_matching_photos["files"]] == [
        "new",
        "unsupported",
    ]
    assert client.get(
        "/api/library/source?folder=album&preview_unavailable_filter=none"
    ).status_code == 422


def test_source_inventory_discovers_new_files_and_paginates_without_catalog_changes(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    album = photo_root / "album"
    album.mkdir()
    nested = album / "nested"
    nested.mkdir()
    saved_photo_paths = [album / "a.jpg", album / "d.jpg"]
    for path in saved_photo_paths:
        path.write_bytes(b"saved")
    (album / "b.png").write_bytes(b"new supported image")
    (album / "c.mov").write_bytes(b"saved unsupported")
    (album / "e.bin").write_bytes(b"new unsupported file")
    (album / "skip.tmp").write_bytes(b"excluded")
    (nested / "nested.jpg").write_bytes(b"not immediate")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photos = [
            Photo(
                source_id=source.id,
                file_path=str(path),
                file_name=path.name,
                file_size=path.stat().st_size,
                availability="available",
            )
            for path in saved_photo_paths
        ]
        db.add_all(photos)
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="album/c.mov",
                extension=".mov",
                file_size=(album / "c.mov").stat().st_size,
                modified_ns=(album / "c.mov").stat().st_mtime_ns,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()
        photo_ids = [photo.id for photo in photos]

    assert client.put(
        "/api/settings/exclusions", json={"patterns": ["*.tmp"]}
    ).status_code == 200

    pages = [
        client.get(
            f"/api/library/source?folder=album&limit=2&offset={offset}"
        ).json()
        for offset in (0, 2, 4)
    ]
    files = [file for page in pages for file in page["files"]]

    assert [file["relative_path"] for file in files] == [
        "album/b.png",
        "album/e.bin",
        "album/a.jpg",
        "album/c.mov",
        "album/d.jpg",
    ]
    assert [file["kind"] for file in files] == [
        "new",
        "new",
        "photo",
        "unsupported",
        "photo",
    ]
    assert pages[0]["total"] == pages[1]["total"] == pages[2]["total"] == 5
    assert files[0]["file_size"] == len(b"new supported image")
    assert files[0]["extension"] == ".png"
    assert files[1]["file_size"] == len(b"new unsupported file")
    assert files[1]["extension"] == ".bin"
    with test_session() as db:
        assert db.query(Photo).count() == 2
        assert {
            photo.id: photo.availability for photo in db.query(Photo).all()
        } == {photo_id: "available" for photo_id in photo_ids}
        assert {
            item.relative_path for item in db.query(UnsupportedFile).all()
        } == {"album/c.mov"}
        assert db.query(Scan).count() == 0


def test_source_inventory_discovers_only_in_root_file_symlinks(
    exclusion_app, monkeypatch
) -> None:
    client, _, photo_root = exclusion_app
    allowed_external_root = photo_root.parent / "allowed-external"
    blocked_external_root = photo_root.parent / "blocked-external"
    allowed_external_root.mkdir()
    blocked_external_root.mkdir()
    (allowed_external_root / "allowed.jpg").write_bytes(b"allowed")
    (blocked_external_root / "blocked.jpg").write_bytes(b"blocked")
    (photo_root / "allowed-link.jpg").symlink_to(
        allowed_external_root / "allowed.jpg"
    )
    (photo_root / "blocked-link.jpg").symlink_to(
        blocked_external_root / "blocked.jpg"
    )
    monkeypatch.setattr(
        main.settings, "photo_library_symlink_root", str(allowed_external_root)
    )

    result = client.get("/api/library/source").json()

    assert [file["relative_path"] for file in result["files"]] == [
        "allowed-link.jpg"
    ]
    assert result["files"][0]["kind"] == "new"


def test_source_inventory_discovers_files_before_first_library_scan(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "unscanned.jpg").write_bytes(b"not cataloged")

    result = client.get("/api/library/source").json()

    assert result["total"] == 1
    assert result["files"][0]["kind"] == "new"
    assert result["files"][0]["relative_path"] == "unscanned.jpg"
    with test_session() as db:
        assert db.query(Source).count() == 0
        assert db.query(Photo).count() == 0
        assert db.query(UnsupportedFile).count() == 0


def test_source_summary_cache_skips_repeated_catalog_and_preview_checks(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    photo_path = photo_root / "album" / "photo.jpg"
    photo_path.parent.mkdir()
    photo_path.write_bytes(b"cataloged")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            processing_status="failed",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    checked_photo_ids = []
    original_preview_path = main.library_preview_path

    def track_preview_check(preview_root, checked_photo_id):
        checked_photo_ids.append(checked_photo_id)
        return original_preview_path(preview_root, checked_photo_id)

    monkeypatch.setattr(main, "library_preview_path", track_preview_check)

    calculate_source_counts(client)
    first_result = client.get("/api/library/source").json()
    second_result = client.get("/api/library/source").json()
    assert first_result["counts"] == second_result["counts"]
    assert first_result["folders"] == second_result["folders"]
    assert checked_photo_ids == [photo_id]

    main.mark_source_inventory_stale(
        main.control_redis, ["album/photo.jpg"]
    )
    stale_result = client.get("/api/library/source").json()
    assert stale_result["counts"] == second_result["counts"]
    assert stale_result["counts_stale"] is True
    assert checked_photo_ids == [photo_id, photo_id]

    refreshed_result = client.get("/api/library/source").json()
    assert refreshed_result["counts"] == second_result["counts"]
    assert refreshed_result["counts_stale"] is False
    assert checked_photo_ids == [photo_id, photo_id]


def test_stale_source_counts_auto_refresh_once_and_keep_failure_visible(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    photo_path = photo_root / "album" / "nested" / "photo.jpg"
    photo_path.parent.mkdir(parents=True)
    photo_path.write_bytes(b"cataloged")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_path),
            file_name=photo_path.name,
            processing_status="complete",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    calculate_source_counts(client)
    with test_session() as db:
        db.get(Photo, photo_id).processing_status = "failed"
        db.commit()
    main.mark_source_inventory_stale(
        main.control_redis, ["album/nested/photo.jpg"]
    )

    scheduled = []

    def capture_background_task(self, func, *args, **kwargs):
        scheduled.append((func, args, kwargs))

    monkeypatch.setattr(BackgroundTasks, "add_task", capture_background_task)
    first = client.get("/api/library/source?folder=album/nested").json()
    second = client.get("/api/library/source?folder=album/nested").json()
    assert first["counts_stale"] is True
    assert first["refresh_pending"] is True
    assert second["refresh_pending"] is True
    assert len(scheduled) == 1
    assert scheduled[0][1][-1] == "album"

    original_build_summary = main._build_library_source_summary

    def fail_summary(*_args, **_kwargs):
        raise OSError("summary unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(main, "_build_library_source_summary", fail_summary)
        func, args, kwargs = scheduled[0]
        func(*args, **kwargs)

    failed = client.get("/api/library/source?folder=album/nested").json()
    assert failed["counts_stale"] is True
    assert failed["refresh_pending"] is False
    assert "summary unavailable" in failed["refresh_error"]
    assert len(scheduled) == 1

    retry = client.post(
        "/api/library/source/counts", params={"folder": "album"}
    )
    assert retry.status_code == 202
    assert len(scheduled) == 2
    func, args, kwargs = scheduled[1]
    with monkeypatch.context() as patch:
        patch.setattr(main, "_build_library_source_summary", original_build_summary)
        func(*args, **kwargs)

    refreshed = client.get("/api/library/source?folder=album/nested").json()
    assert refreshed["counts_stale"] is False
    assert refreshed["refresh_pending"] is False
    assert refreshed["counts"]["processing_incomplete"] == 1


def test_finalized_library_scan_invalidates_source_summary(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="scanning",
            traversal_complete=True,
        )
        db.add(scan)
        db.commit()
        scan_id = scan.id

    invalidations = []
    monkeypatch.setattr(
        tasks,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append((redis, paths)),
    )

    tasks._finalize_library_scan(scan_id)

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "completed"
    assert invalidations == [(tasks.control_redis, None)]


def test_completed_photo_job_invalidates_source_summary(
    exclusion_app, monkeypatch, tmp_path
) -> None:
    _, test_session, photo_root = exclusion_app
    preview_root = tmp_path / "previews"
    preview_root.mkdir()
    monkeypatch.setattr(tasks.settings, "preview_root", preview_root)
    monkeypatch.setattr(tasks, "_set_active_task_stage", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(tasks, "_update_active_task", lambda *_args, **_kwargs: None)
    original = photo_root / "photo.jpg"
    Image.new("RGB", (32, 24), "#74839a").save(original)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="queued",
            jobs_total=1,
            traversal_complete=True,
            discovered_files=1,
        )
        db.add(scan)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            processing_status="queued",
        )
        db.add(photo)
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.commit()
        job_id = job.id
        photo_id = photo.id

    invalidations = []
    monkeypatch.setattr(
        tasks,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append((redis, paths)),
    )

    tasks.process_photo.run(str(job_id))

    with test_session() as db:
        assert db.get(Photo, photo_id).processing_status == "complete"
        assert db.get(PhotoJob, job_id).status == "complete"
    assert invalidations == [(tasks.control_redis, ["photo.jpg"])]


@pytest.mark.parametrize("traversal_complete", [True, False])
def test_failed_photo_job_marks_scan_partial_after_traversal_and_invalidates_summary(
    exclusion_app, monkeypatch, traversal_complete
) -> None:
    _, test_session, photo_root = exclusion_app
    monkeypatch.setattr(tasks, "_set_active_task_stage", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(tasks, "_update_active_task", lambda *_args, **_kwargs: None)

    def fail_analysis(*_args, **_kwargs):
        raise OSError("image file is truncated")

    monkeypatch.setattr(tasks, "analyze_photo", fail_analysis)
    original = photo_root / "broken.jpg"
    original.write_bytes(b"broken image bytes")
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="queued" if traversal_complete else "scanning",
            items_total=1,
            items_finished=1 if traversal_complete else 0,
            jobs_total=1,
            traversal_complete=traversal_complete,
            discovered_files=1,
        )
        db.add(scan)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            processing_status="queued",
            last_seen_scan_id=scan.id,
        )
        db.add(photo)
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        db.commit()
        scan_id = scan.id
        photo_id = photo.id
        job_id = job.id

    invalidations = []
    monkeypatch.setattr(
        tasks,
        "mark_source_inventory_stale",
        lambda redis, paths=None: invalidations.append((redis, paths)),
    )

    with pytest.raises(OSError, match="image file is truncated"):
        tasks.process_photo.run(str(job_id))

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == ("partial" if traversal_complete else "scanning")
        assert scan.error is None
        assert "image file is truncated" in scan.warning
        assert (scan.finished_at is not None) is traversal_complete
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "failed"
        assert photo.processing_error == "image file is truncated"
        assert db.get(PhotoJob, job_id).status == "failed"

    if not traversal_complete:
        with test_session() as db:
            scan = db.get(Scan, scan_id)
            scan.traversal_complete = True
            scan.items_finished = scan.items_total
            db.commit()
        tasks._finalize_library_scan(scan_id)
        with test_session() as db:
            scan = db.get(Scan, scan_id)
            assert scan.status == "partial"
            assert scan.finished_at is not None
    expected_invalidations = [(tasks.control_redis, ["broken.jpg"])]
    if not traversal_complete:
        expected_invalidations.append((tasks.control_redis, None))
    assert invalidations == expected_invalidations


def test_source_inventory_discovers_empty_folders_and_starts_scoped_scan(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    empty_folder = photo_root / "empty-folder"
    empty_folder.mkdir()
    parent_folder = photo_root / "new-parent"
    (parent_folder / "nested-empty").mkdir(parents=True)
    excluded_folder = photo_root / "excluded-folder"
    excluded_folder.mkdir()
    external_root = photo_root.parent / "external"
    external_root.mkdir()
    (photo_root / "unconfigured-link").symlink_to(
        external_root, target_is_directory=True
    )
    known_empty_folder = photo_root / "known-empty"
    known_empty_folder.mkdir()
    unsupported_path = known_empty_folder / "clip.mov"
    unsupported_path.write_bytes(b"unsupported")
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="known-empty/clip.mov",
                extension=".mov",
                file_size=unsupported_path.stat().st_size,
                modified_ns=unsupported_path.stat().st_mtime_ns,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()
    assert client.put(
        "/api/settings/exclusions", json={"patterns": ["excluded-folder"]}
    ).status_code == 200

    calculate_source_counts(client)
    root_result = client.get("/api/library/source").json()
    folders = {folder["relative_path"]: folder for folder in root_result["folders"]}
    assert set(folders) == {"empty-folder", "known-empty", "new-parent"}
    assert folders["empty-folder"]["is_new"] is True
    assert folders["empty-folder"]["available"] is None
    assert folders["empty-folder"]["counts_known"] is False
    assert folders["empty-folder"]["counts"] == {
        "cataloged_photos": 0,
        "processing_incomplete": 0,
        "preview_unavailable": 0,
        "exact_fingerprint_missing": 0,
        "visual_fingerprint_missing": 0,
    }
    assert folders["new-parent"]["is_new"] is True
    assert folders["known-empty"]["is_new"] is False
    assert folders["known-empty"]["counts_known"] is True
    assert folders["known-empty"]["counts"]["cataloged_photos"] == 0

    nested_result = client.get(
        "/api/library/source?folder=new-parent"
    ).json()
    assert nested_result["folder_is_new"] is True
    assert nested_result["counts_known"] is False
    assert nested_result["folders"] == [
        {
            "name": "nested-empty",
            "relative_path": "new-parent/nested-empty",
            "available": None,
            "is_new": True,
            "counts_known": False,
            "counts_stale": False,
            "counts": {
                "cataloged_photos": 0,
                "processing_incomplete": 0,
                "preview_unavailable": 0,
                "exact_fingerprint_missing": 0,
                "visual_fingerprint_missing": 0,
            },
        }
    ]

    queued = []
    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, **_kwargs: queued.append(args),
    )
    scan_response = client.post(
        "/api/scans/folder", json={"folder": "empty-folder"}
    )
    assert scan_response.status_code == 202
    assert scan_response.json()["scope_path"] == "empty-folder"
    assert len(queued) == 1


def test_folder_scans_queue_as_independent_records_while_another_is_active(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "first").mkdir()
    (photo_root / "second").mkdir()
    queued = []
    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, **kwargs: queued.append((args, kwargs)),
    )
    with test_session() as db:
        source = Source(root_path=str(photo_root.resolve()), status="online")
        db.add(source)
        db.flush()
        db.add(
            Scan(
                source_id=source.id,
                status="scanning",
                scope_path="first",
                traversal_complete=False,
            )
        )
        db.commit()

    first_response = client.post(
        "/api/scans/folder", json={"folder": "first"}
    )
    second_response = client.post(
        "/api/scans/folder", json={"folder": "second"}
    )

    assert first_response.status_code == 202
    assert second_response.status_code == 202
    assert first_response.json()["scope_path"] == "first"
    assert second_response.json()["scope_path"] == "second"
    assert first_response.json()["id"] != second_response.json()["id"]
    assert len(queued) == 2


@pytest.mark.parametrize(
    ("older_scope", "newer_scope"),
    [(None, "nested"), ("folder", "folder/nested"), ("folder/one", "folder/two")],
)
def test_library_scan_queue_waits_for_older_scan_item_reconciliation(
    exclusion_app, older_scope, newer_scope
) -> None:
    _, test_session, photo_root = exclusion_app
    with test_session() as db:
        source = Source(root_path=str(photo_root.resolve()), status="online")
        db.add(source)
        db.flush()
        created_at = datetime.now(timezone.utc)
        older_scan = Scan(
            source_id=source.id,
            status="scanning",
            scope_path=older_scope,
            traversal_complete=True,
            items_total=2,
            items_finished=1,
            created_at=created_at,
        )
        newer_scan = Scan(
            source_id=source.id,
            status="queued",
            scope_path=newer_scope,
            created_at=created_at + timedelta(seconds=1),
        )
        db.add_all([older_scan, newer_scan])
        db.flush()

        assert tasks._older_library_scan_is_unfinished(db, newer_scan)

        older_scan.items_finished = 2
        db.flush()
        assert not tasks._older_library_scan_is_unfinished(db, newer_scan)

        older_scan.status = "confirm_empty"
        assert not tasks._older_library_scan_is_unfinished(db, newer_scan)


def test_library_scan_retry_restores_queue_marker_when_waiting_for_older_scan(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app

    class FakeRedis:
        values = {}

        def set(self, key, value, ex=None):
            self.values[key] = (value, ex)

    class RetryRequested(Exception):
        pass

    with test_session() as db:
        source = Source(root_path=str(photo_root.resolve()))
        db.add(source)
        db.flush()
        older_scan = Scan(source_id=source.id, status="queued")
        newer_scan = Scan(
            source_id=source.id,
            status="queued",
            created_at=datetime.now(timezone.utc) + timedelta(seconds=1),
        )
        db.add_all([older_scan, newer_scan])
        db.commit()
        newer_scan_id = str(newer_scan.id)
        source_id = str(source.id)

    fake_redis = FakeRedis()
    monkeypatch.setattr(tasks, "control_redis", fake_redis)
    monkeypatch.setattr(tasks, "SessionLocal", test_session)
    monkeypatch.setattr(tasks, "_acquire_traversal_lock", lambda _task_id: True)
    monkeypatch.setattr(tasks, "_release_traversal_lock", lambda _task_id: None)

    def scan_library(_self, _scan_id, _source_id):
        raise AssertionError("A newer scan must wait for the older scan")

    def retry(*, countdown):
        assert countdown == 5
        raise RetryRequested

    wrapped = tasks._serialize_traversal(scan_library)
    task = SimpleNamespace(
        request=SimpleNamespace(id=newer_scan_id),
        retry=retry,
    )
    with pytest.raises(RetryRequested):
        wrapped(task, newer_scan_id, source_id)

    marker = f"scans:queued:library:{newer_scan_id}"
    assert marker in fake_redis.values
    assert fake_redis.values[marker][1] == 24 * 60 * 60


def test_unavailable_library_folder_shows_saved_folders_and_file_details(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    direct_photo_path = photo_root / "album" / "saved.jpg"
    direct_photo_path.parent.mkdir(parents=True)
    Image.new("RGB", (36, 28), "#778899").save(direct_photo_path)
    nested_photo_path = photo_root / "album" / "nested" / "photo.jpg"
    nested_photo_path.parent.mkdir(parents=True)
    Image.new("RGB", (20, 24), "#889977").save(nested_photo_path)
    unsupported_path = photo_root / "album" / "saved.mov"
    unsupported_path.write_bytes(b"saved unsupported file")
    with test_session() as db:
        source = Source(root_path=str(photo_root), status="online")
        db.add(source)
        db.flush()
        direct_photo = Photo(
            source_id=source.id,
            file_path=str(direct_photo_path),
            file_name=direct_photo_path.name,
            file_size=direct_photo_path.stat().st_size,
            availability="missing",
            processing_status="complete",
            camera_make="Example",
            camera_model="Saved Camera",
            width=36,
            height=28,
        )
        nested_photo = Photo(
            source_id=source.id,
            file_path=str(nested_photo_path),
            file_name=nested_photo_path.name,
            processing_status="failed",
        )
        db.add_all([direct_photo, nested_photo])
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="album/saved.mov",
                extension=".mov",
                file_size=unsupported_path.stat().st_size,
                modified_ns=unsupported_path.stat().st_mtime_ns,
                last_seen_scan_id=uuid4(),
            )
        )
        db.commit()

    is_accessible = main._library_folder_is_accessible
    checked_folders = []

    def check_folder(root, folder):
        checked_folders.append(folder)
        return False if folder == "album" else is_accessible(root, folder)

    monkeypatch.setattr(main, "_library_folder_is_accessible", check_folder)

    root_result = client.get("/api/library/source").json()
    assert "album" not in checked_folders
    calculate_source_counts(client)
    root_result = client.get("/api/library/source").json()
    assert root_result["folders"] == [
        {
            "name": "album",
            "relative_path": "album",
            "available": None,
            "is_new": False,
            "counts_known": True,
            "counts_stale": False,
            "counts": {
                "cataloged_photos": 2,
                "processing_incomplete": 1,
                "preview_unavailable": 2,
                "exact_fingerprint_missing": 2,
                "visual_fingerprint_missing": 2,
            },
        }
    ]
    unavailable_result = client.get("/api/library/source?folder=album").json()
    assert "album" in checked_folders
    assert unavailable_result["folder_available"] is False
    assert [folder["relative_path"] for folder in unavailable_result["folders"]] == [
        "album/nested"
    ]
    assert {
        file["relative_path"] for file in unavailable_result["files"]
    } == {"album/saved.jpg", "album/saved.mov"}
    saved_photo = next(
        file
        for file in unavailable_result["files"]
        if file["relative_path"] == "album/saved.jpg"
    )
    assert saved_photo["kind"] == "photo"
    assert saved_photo["availability"] == "missing"
    assert saved_photo["camera_make"] == "Example"
    assert saved_photo["camera_model"] == "Saved Camera"
    assert saved_photo["width"] == 36
    assert saved_photo["height"] == 28
    assert unavailable_result["counts"]["cataloged_photos"] == 2


def test_folder_scan_only_reconciles_entries_inside_scanned_folder(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    target = photo_root / "target"
    target.mkdir()
    Image.new("RGB", (24, 24), "#889977").save(target / "new.jpg")
    outside = photo_root / "outside"
    outside.mkdir()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        removed_target_photo = Photo(
            source_id=source.id,
            file_path=str(target / "removed.jpg"),
            file_name="removed.jpg",
            availability="available",
        )
        outside_photo = Photo(
            source_id=source.id,
            file_path=str(outside / "not-scanned.jpg"),
            file_name="not-scanned.jpg",
            availability="available",
        )
        db.add_all([removed_target_photo, outside_photo])
        db.add_all(
            [
                UnsupportedFile(
                    location="library",
                    relative_path="target/removed.mov",
                    extension=".mov",
                    file_size=7,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="outside/keep.mov",
                    extension=".mov",
                    file_size=8,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        removed_id = removed_target_photo.id
        outside_id = outside_photo.id
    enqueued = []
    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, task_id: enqueued.append(args),
    )

    response = client.post("/api/scans/folder", json={"folder": "target"})
    assert response.status_code == 202, response.text
    assert response.json()["scope_path"] == "target"
    run_queued_library_scan_tasks(enqueued)

    with test_session() as db:
        assert db.get(Photo, removed_id).availability == "missing"
        assert db.get(Photo, outside_id).availability == "available"
        assert db.query(Photo).filter_by(file_name="new.jpg").one().availability == "available"
        assert db.query(UnsupportedFile).filter_by(relative_path="target/removed.mov").count() == 0
        assert db.query(UnsupportedFile).filter_by(relative_path="outside/keep.mov").count() == 1
        assert db.get(Scan, UUID(response.json()["id"])).status == "queued"


def test_incomplete_folder_scan_preserves_unseen_catalog_photos(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    target = photo_root / "target"
    target.mkdir()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(target / "unseen.jpg"),
            file_name="unseen.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued", scope_path="target")
        db.add_all([photo, scan])
        db.flush()
        db.add(ScanExclusion(scan_type="library", scan_id=scan.id, patterns=".git"))
        db.commit()
        photo_id = photo.id
        scan_id = scan.id
        source_id = source.id

    original_scandir = tasks.os.scandir

    def incomplete_scandir(path):
        if Path(path) == target:
            raise OSError("cannot read folder")
        return original_scandir(path)

    monkeypatch.setattr(tasks.os, "scandir", incomplete_scandir)
    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "failed"
        assert db.get(Photo, photo_id).availability == "available"


def test_empty_folder_scan_preserves_catalog_without_confirmation(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "empty-target").mkdir()
    (photo_root / "outside").mkdir()
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        target_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "empty-target" / "removed.jpg"),
            file_name="removed.jpg",
            availability="available",
        )
        outside_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "outside" / "kept.jpg"),
            file_name="kept.jpg",
            availability="available",
        )
        db.add_all([target_photo, outside_photo])
        db.commit()
        target_id = target_photo.id
        outside_id = outside_photo.id
    enqueued = []
    monkeypatch.setattr(
        main.scan_library,
        "apply_async",
        lambda args, task_id: enqueued.append(args),
    )
    response = client.post("/api/scans/folder", json={"folder": "empty-target"})
    run_queued_library_scan_tasks(enqueued)
    scan_id = UUID(response.json()["id"])

    with test_session() as db:
        assert db.get(Scan, scan_id).status == "failed"
        assert db.get(Photo, target_id).availability == "available"
        assert db.get(Photo, outside_id).availability == "available"

    confirmation = client.post(f"/api/scans/{scan_id}/confirm-empty")
    assert confirmation.status_code == 409
    with test_session() as db:
        assert db.get(Photo, target_id).availability == "available"
        assert db.get(Photo, outside_id).availability == "available"


def test_per_file_rescan_reprocesses_original_and_updates_saved_details(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    original = photo_root / "file.jpg"
    Image.new("RGB", (48, 36), "#758492").save(original)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(original),
            file_name=original.name,
            processing_status="failed",
            processing_error="old failure",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id
    monkeypatch.setattr(
        main.process_photo,
        "apply_async",
        lambda args, task_id: tasks.process_photo.run(*args),
    )
    monkeypatch.setattr(tasks.control_redis, "get", lambda *args, **kwargs: None)

    response = client.post(f"/api/photos/{photo_id}/rescan")

    assert response.status_code == 202, response.text
    with test_session() as db:
        assert db.get(Scan, UUID(response.json()["id"])).status == "completed"
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "complete"
        assert photo.processing_error is None
        assert photo.width == 48
        assert photo.height == 36
        assert photo.file_size == original.stat().st_size
        assert photo.thumbnail_path is not None
        fingerprint = db.get(PhotoFingerprint, photo_id)
        assert fingerprint is not None
        assert fingerprint.sha256 == tasks._sha256_file(original)


def test_bulk_video_fingerprint_reprocess_defers_unavailable_originals(
    exclusion_app,
) -> None:
    client, test_session, photo_root = exclusion_app
    available_path = photo_root / "available.mov"
    available_path.write_bytes(b"video-original")
    unavailable_path = photo_root / "unavailable.mov"
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        available = Photo(
            source_id=source.id,
            file_path=str(available_path),
            file_name=available_path.name,
            is_video=True,
            processing_status="complete",
        )
        unavailable = Photo(
            source_id=source.id,
            file_path=str(unavailable_path),
            file_name=unavailable_path.name,
            is_video=True,
            processing_status="complete",
        )
        db.add_all([available, unavailable])
        db.flush()
        db.add_all(
            [
                PhotoFingerprint(
                    photo_id=available.id,
                    file_size=available_path.stat().st_size,
                    modified_ns=available_path.stat().st_mtime_ns,
                    sha256="available",
                    storyboard_fingerprints='[{"hash":"old"}]',
                ),
                PhotoFingerprint(
                    photo_id=unavailable.id,
                    file_size=10,
                    modified_ns=1,
                    sha256="unavailable",
                    storyboard_fingerprints='[{"hash":"old"}]',
                ),
            ]
        )
        db.commit()
        available_id = available.id
        unavailable_id = unavailable.id
    original_bytes = available_path.read_bytes()

    response = client.post("/api/library/videos/reprocess-fingerprints")

    assert response.status_code == 200, response.text
    assert response.json()["queued"] == 1, response.json()
    assert response.json()["deferred_unavailable"] == 1
    assert response.json()["skipped_active"] == 0
    with test_session() as db:
        assert db.get(Photo, available_id).processing_status == "queued"
        assert db.get(Photo, unavailable_id).processing_status == "complete"
        assert db.get(PhotoFingerprint, available_id).storyboard_fingerprints is None
        assert db.get(PhotoFingerprint, unavailable_id).storyboard_fingerprints is None
        assert db.query(PhotoJob).filter_by(photo_id=available_id).count() == 1
        assert db.query(PhotoJob).filter_by(photo_id=unavailable_id).count() == 0
        assert db.get(AppSetting, main.VIDEO_FINGERPRINT_REPROCESS_SETTING) is not None
    assert available_path.read_bytes() == original_bytes

    repeated = client.post("/api/library/videos/reprocess-fingerprints")
    assert repeated.status_code == 200, repeated.text
    assert repeated.json()["queued"] == 0
    assert repeated.json()["deferred_unavailable"] == 1
    assert repeated.json()["skipped_active"] == 1
    with test_session() as db:
        assert db.query(PhotoJob).filter_by(photo_id=available_id).count() == 1
        job = db.query(PhotoJob).filter_by(photo_id=available_id).one()
        job.status = "complete"
        db.get(Photo, available_id).processing_status = "complete"
        db.get(PhotoFingerprint, available_id).storyboard_fingerprints = json.dumps(
            [
                {
                    "hash": "0000000000000000",
                    "color": "11" * 24,
                    "informative": True,
                }
            ]
            * tasks.VIDEO_MATCH_SAMPLE_COUNT
        )
        db.commit()

    completed_repeat = client.post("/api/library/videos/reprocess-fingerprints")
    assert completed_repeat.status_code == 200, completed_repeat.text
    assert completed_repeat.json()["queued"] == 0
    assert completed_repeat.json()["deferred_unavailable"] == 1
    assert completed_repeat.json()["skipped_active"] == 0


def test_folder_scan_reprocesses_video_with_stale_storyboard_format(
    exclusion_app, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _, test_session, photo_root = exclusion_app
    preview_root = tmp_path / "previews"
    monkeypatch.setattr(tasks.settings, "preview_root", preview_root)
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    class NaiveDateTime(datetime):
        @classmethod
        def fromtimestamp(cls, timestamp, tz=None):
            return datetime.fromtimestamp(timestamp)

    monkeypatch.setattr(tasks, "datetime", NaiveDateTime)
    source_path = photo_root / "deferred.mov"
    source_path.write_bytes(b"video-original")
    stat = source_path.stat()
    photo_id = uuid4()
    thumbnail = library_preview_path(preview_root, photo_id)
    thumbnail.parent.mkdir(parents=True, exist_ok=True)
    thumbnail.write_bytes(b"thumbnail")
    for frame_index in range(3):
        frame_path = storyboard_preview_path(preview_root, photo_id, frame_index)
        frame_path.parent.mkdir(parents=True, exist_ok=True)
        frame_path.write_bytes(b"frame")
    enqueued: list[UUID] = []
    monkeypatch.setattr(
        tasks,
        "enqueue_photo_job",
        lambda job, _photo: enqueued.append(job.id),
    )
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            id=photo_id,
            source_id=source.id,
            file_path=str(source_path),
            file_name=source_path.name,
            file_size=stat.st_size,
            modified_at=datetime.fromtimestamp(stat.st_mtime),
            availability="available",
            processing_status="complete",
            thumbnail_path=str(thumbnail),
            is_video=True,
            video_frame_count=3,
            sync_verification_pending=True,
            sync_verification_peer_id="peer",
        )
        scan = Scan(source_id=source.id, status="scanning", items_total=1)
        db.add_all([photo, scan])
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path=source_path.name,
            file_path=str(source_path),
            status="queued",
        )
        db.add_all(
            [
                item,
                PhotoFingerprint(
                    photo_id=photo_id,
                    file_size=stat.st_size,
                    modified_ns=stat.st_mtime_ns,
                    sha256="video-hash",
                    storyboard_fingerprints=json.dumps(
                        [
                            {"hash": "0000000000000000", "color": "11" * 24}
                        ]
                        * 3
                    ),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        item_id = item.id

    tasks.process_library_item.run(str(item_id), str(scan_id))

    with test_session() as db:
        assert db.query(PhotoJob).filter_by(photo_id=photo_id).count() == 1
        photo = db.get(Photo, photo_id)
        assert photo.processing_status == "queued"
        assert photo.sync_verification_pending is False
        assert photo.sync_verification_peer_id is None
        assert db.get(ScanItem, item_id).status == "complete"
    assert len(enqueued) == 1


def test_paused_workers_leave_photo_jobs_pending(exclusion_app, monkeypatch) -> None:
    _, test_session, photo_root = exclusion_app

    class PausedRedis:
        def get(self, key):
            return "1" if key == "workers:paused" else None

    def retry_paused(**_kwargs):
        raise Retry("workers are paused")

    monkeypatch.setattr(tasks, "control_redis", PausedRedis())
    monkeypatch.setattr(tasks.process_photo, "retry", retry_paused)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "photo.jpg"),
            file_name="photo.jpg",
            processing_status="processing",
        )
        scan = Scan(source_id=source.id, status="queued", jobs_total=1)
        db.add_all([photo, scan])
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="processing")
        db.add(job)
        db.commit()
        job_id = job.id
        photo_id = photo.id
        scan_id = scan.id

    with pytest.raises(Retry):
        tasks.process_photo.run(str(job_id))

    with test_session() as db:
        assert db.get(PhotoJob, job_id).status == "queued"
        assert db.get(Photo, photo_id).processing_status == "queued"
        assert db.get(Scan, scan_id).jobs_finished == 0


def test_paused_workers_leave_library_items_queued(exclusion_app, monkeypatch) -> None:
    _, test_session, photo_root = exclusion_app

    class PausedRedis:
        def get(self, key):
            return "1" if key == "workers:paused" else None

    def retry_paused(**_kwargs):
        raise Retry("workers are paused")

    monkeypatch.setattr(tasks, "control_redis", PausedRedis())
    monkeypatch.setattr(tasks.process_library_item, "retry", retry_paused)
    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="scanning", items_total=1)
        db.add(scan)
        db.flush()
        item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="file",
            relative_path="photo.jpg",
            file_path=str(photo_root / "photo.jpg"),
            status="processing",
        )
        db.add(item)
        db.commit()
        scan_id = scan.id
        item_id = item.id

    with pytest.raises(Retry):
        tasks.process_library_item.run(str(item_id), str(scan_id))

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        item = db.get(ScanItem, item_id)
        assert item.status == "queued"
        assert scan.items_finished == 0
        assert scan.items_failed == 0
        assert scan.status == "scanning"
    assert tasks.process_library_item.max_retries is None


def test_worker_shutdown_clears_heartbeat_and_active_tasks(monkeypatch) -> None:
    hostname = "worker@stopped"

    class WorkerStatusRedis:
        def __init__(self):
            self.values = {
                "workers:heartbeat:worker@stopped": {"heartbeat_at": "recent"},
                "workers:active:worker@stopped": {"task_id": "legacy-task"},
                "workers:active:worker@stopped:task-1": {"task_id": "task-1"},
            }

        def delete(self, key):
            self.values.pop(key, None)

        def scan_iter(self, pattern):
            prefix = pattern.removesuffix("*")
            return [key for key in self.values if key.startswith(prefix)]

    redis = WorkerStatusRedis()
    monkeypatch.setattr(tasks, "control_redis", redis)
    sender = type("Worker", (), {"hostname": hostname})()

    tasks._stop_worker_heartbeat(sender)

    assert redis.values == {}


def test_pause_and_resume_control_all_worker_consumers(
    exclusion_app, monkeypatch
) -> None:
    client, _, _ = exclusion_app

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

    celery = Celery()
    monkeypatch.setattr(main, "celery_app", celery)
    migrations = []
    monkeypatch.setattr(
        main,
        "remove_legacy_matching_queue_binding",
        lambda: migrations.append("unbind"),
    )
    monkeypatch.setattr(
        main, "migrate_legacy_matching_tasks", lambda: migrations.append(True)
    )
    monkeypatch.setattr(
        main, "migrate_misrouted_matching_tasks", lambda: migrations.append(True)
    )
    redis = main.control_redis
    redis.values["workers:heartbeat:processing@host"] = "recent"
    redis.values["workers:heartbeat:processing@host-2"] = "recent"

    pause_response = client.post("/api/workers/pause")
    assert pause_response.status_code == 200, pause_response.text
    assert main.control_redis.get("workers:paused") == "1"
    assert celery.control.calls == [
        ("cancel", queue, None) for queue in tasks.WORKER_QUEUES
    ]

    resume_response = client.post("/api/workers/resume")
    assert resume_response.status_code == 200, resume_response.text
    assert main.control_redis.get("workers:paused") is None
    assert migrations == ["unbind", True, True]
    assert celery.control.calls == [
        *(("cancel", queue, None) for queue in tasks.WORKER_QUEUES),
        ("add", tasks.WORKER_QUEUE, ["processing@host"]),
        ("add", tasks.WORKER_QUEUE, ["processing@host-2"]),
    ]


def test_globs_match_relative_paths_and_root_globstar() -> None:
    assert is_excluded(".DS_Store", ["**/.DS_Store"])
    assert is_excluded("nested/.DS_Store", ["**/.DS_Store"])
    assert is_excluded("nested/image.tmp", ["*.tmp"])
    assert is_excluded("foo/bar.jpg", ["foo/**/bar.jpg"])
    assert is_excluded("foo/nested/bar.jpg", ["foo/**/bar.jpg"])
    assert is_excluded("archive/nested/image.jpg", ["archive"])
    assert is_excluded("archive/nested", ["archive/**"], is_directory=True)
    assert is_excluded("exports", ["exports"], is_directory=True)
    assert not is_excluded("nested/image.jpg", ["*.tmp"])


def test_library_scan_follows_configured_symlink_and_stops_cycles(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "external-library"
    nested = external_root / "nested"
    nested.mkdir(parents=True)
    second_external_root = photo_root.parent / "second-external-library"
    second_external_root.mkdir()
    from PIL import Image

    Image.new("RGB", (80, 60), "green").save(nested / "image.jpg")
    Image.new("RGB", (80, 60), "blue").save(second_external_root / "second.jpg")
    (nested / "back-link").symlink_to(external_root, target_is_directory=True)
    linked_path = photo_root / "2009"
    linked_path.symlink_to(external_root, target_is_directory=True)
    second_linked_path = photo_root / "2010"
    second_linked_path.symlink_to(second_external_root, target_is_directory=True)
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", str(external_root))
    monkeypatch.setattr(
        tasks.settings, "photo_library_symlink_root_2", str(second_external_root)
    )
    monkeypatch.setattr(tasks.process_photo, "apply_async", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="queued")
        db.add(scan)
        db.commit()
        source_id = source.id
        scan_id = scan.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        photos = db.query(Photo).order_by(Photo.file_path).all()
        scan = db.get(Scan, scan_id)
        assert [photo.file_path for photo in photos] == [
            str(linked_path / "nested" / "image.jpg"),
            str(second_linked_path / "second.jpg"),
        ]
        assert all(photo.availability == "available" for photo in photos)
        assert scan.jobs_total == 2
        assert scan.status == "queued"


def test_unconfigured_external_symlink_fails_without_missing_reconciliation(
    exclusion_app,
) -> None:
    _, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "unconfigured-library"
    external_root.mkdir()
    (external_root / "image.jpg").write_bytes(b"not opened")
    (photo_root / "linked").symlink_to(external_root, target_is_directory=True)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        existing = Photo(
            source_id=source.id,
            file_path=str(photo_root / "previous.jpg"),
            file_name="previous.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all([existing, scan])
        db.commit()
        existing_id = existing.id
        source_id = source.id
        scan_id = scan.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        assert db.get(Photo, existing_id).availability == "available"
        scan = db.get(Scan, scan_id)
        assert scan.status == "failed"
        assert "outside the configured library roots" in scan.error


def test_broken_library_symlink_fails_without_empty_scan_confirmation(
    exclusion_app,
) -> None:
    _, test_session, photo_root = exclusion_app
    (photo_root / "broken-link").symlink_to(
        photo_root.parent / "missing-library-target", target_is_directory=True
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        existing = Photo(
            source_id=source.id,
            file_path=str(photo_root / "previous.jpg"),
            file_name="previous.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all([existing, scan])
        db.commit()
        existing_id = existing.id
        source_id = source.id
        scan_id = scan.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        assert db.get(Photo, existing_id).availability == "available"
        scan = db.get(Scan, scan_id)
        assert scan.status == "failed"
        assert "Library symlink is unavailable" in scan.error


def test_empty_external_bind_path_is_partial_and_preserves_external_records(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    from PIL import Image

    external_root = photo_root.parent / "external-library"
    external_root.mkdir()
    linked_path = photo_root / "external"
    linked_path.symlink_to(external_root, target_is_directory=True)
    Image.new("RGB", (20, 20), color="red").save(photo_root / "reachable.jpg")
    (photo_root / "reachable.xyz").write_bytes(b"reachable unsupported")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", str(external_root))
    monkeypatch.setattr(
        tasks.settings, "preview_root", photo_root.parent / "previews"
    )
    queued_jobs = []
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda *args, **kwargs: queued_jobs.append(kwargs["args"][0]),
    )
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)
    monkeypatch.setattr(tasks, "_set_active_task_stage", lambda *args, **kwargs: None)
    monkeypatch.setattr(tasks.control_redis, "get", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        external_photo = Photo(
            source_id=source.id,
            file_path=str(linked_path / "old.jpg"),
            file_name="old.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all(
            [
                external_photo,
                scan,
                UnsupportedFile(
                    location="library",
                    relative_path="external/old.mov",
                    extension=".mov",
                    file_size=25,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="removed.avi",
                    extension=".avi",
                    file_size=15,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        source_id = source.id
        external_photo_id = external_photo.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == "queued"
        assert scan.error is None
        assert "external" in scan.warning
        assert db.get(Source, source_id).status == "error"
        external_photo = db.get(Photo, external_photo_id)
        assert external_photo.availability == "available"
        assert external_photo.last_seen_scan_id == scan_id
        inventory_paths = {
            record.relative_path
            for record in db.query(UnsupportedFile).all()
        }
        assert inventory_paths == {"external/old.mov", "reachable.xyz"}

    assert len(queued_jobs) == 1
    tasks.process_photo.run(queued_jobs[0])

    with test_session() as db:
        external_photo = db.query(Photo).filter_by(
            file_path=str(photo_root / "reachable.jpg")
        ).one()
        assert external_photo.availability == "available"
        assert external_photo.thumbnail_path == str(
            library_preview_path(tasks.settings.preview_root, external_photo.id)
        )
        assert library_preview_path(
            tasks.settings.preview_root, external_photo.id
        ).is_file()
        scan = db.get(Scan, scan_id)
        assert scan.status == "partial"
        assert scan.jobs_finished == scan.jobs_total == 1


def test_external_subtree_with_only_unsupported_files_is_verified(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "external-library"
    external_root.mkdir()
    (external_root / "notes.xyz").write_bytes(b"unsupported")
    (photo_root / "external").symlink_to(external_root, target_is_directory=True)
    monkeypatch.setattr(
        tasks.settings, "photo_library_symlink_root", str(external_root)
    )

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        scan = Scan(
            source_id=source.id,
            status="scanning",
            traversal_complete=True,
            discovered_files=1,
            items_total=1,
            items_finished=1,
        )
        db.add(scan)
        db.flush()
        db.add_all(
            [
                ScanExternalPath(scan_id=scan.id, relative_path="external"),
                ScanItem(
                    scan_type="library",
                    scan_id=scan.id,
                    item_kind="file",
                    relative_path="external/notes.xyz",
                    file_path=str(photo_root / "external" / "notes.xyz"),
                    status="complete",
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="external/notes.xyz",
                    file_size=10,
                    modified_ns=0,
                    last_seen_scan_id=scan.id,
                ),
            ]
        )
        db.commit()
        scan_id = scan.id

    tasks._finalize_library_scan(scan_id)

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == "completed"
        assert scan.warning is None


def test_permission_error_in_external_symlink_preserves_only_that_subtree(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "partially-readable-library"
    external_root.mkdir()
    linked_path = photo_root / "external"
    linked_path.symlink_to(external_root, target_is_directory=True)
    private_path = external_root / "private"
    private_path.mkdir()
    (photo_root / "reachable.jpg").write_bytes(b"reachable")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", str(external_root))
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        tasks.process_photo, "apply_async", lambda *args, **kwargs: None
    )

    original_scandir = tasks.os.scandir

    def scandir_with_external_permission_error(path):
        if Path(path) == linked_path / "private":
            raise PermissionError(13, "Permission denied", str(private_path))
        return original_scandir(path)

    monkeypatch.setattr(tasks.os, "scandir", scandir_with_external_permission_error)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        preserved_photo = Photo(
            source_id=source.id,
            file_path=str(linked_path / "old.jpg"),
            file_name="old.jpg",
            availability="available",
        )
        now_missing_photo = Photo(
            source_id=source.id,
            file_path=str(photo_root / "removed.jpg"),
            file_name="removed.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all(
            [
                preserved_photo,
                now_missing_photo,
                scan,
                UnsupportedFile(
                    location="library",
                    relative_path="external/old.mov",
                    extension=".mov",
                    file_size=25,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="removed.mov",
                    extension=".mov",
                    file_size=15,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        source_id = source.id
        preserved_photo_id = preserved_photo.id
        missing_photo_id = now_missing_photo.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == "queued"
        assert "external" in scan.warning
        assert db.get(Photo, preserved_photo_id).availability == "available"
        assert db.get(Photo, preserved_photo_id).last_seen_scan_id == scan_id
        assert db.get(Photo, missing_photo_id).availability == "missing"
        assert {
            record.relative_path for record in db.query(UnsupportedFile).all()
        } == {"external/old.mov"}


def test_unavailable_external_root_is_preserved_after_empty_scan(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "missing-external-library"
    linked_path = photo_root / "external"
    linked_path.symlink_to(external_root, target_is_directory=True)
    monkeypatch.setattr(
        tasks.settings, "photo_library_symlink_root_2", str(external_root)
    )
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)

    with test_session() as db:
        source = Source(root_path=str(photo_root))
        db.add(source)
        db.flush()
        external_photo = Photo(
            source_id=source.id,
            file_path=str(linked_path / "old.jpg"),
            file_name="old.jpg",
            availability="available",
        )
        scan = Scan(source_id=source.id, status="queued")
        db.add_all(
            [
                external_photo,
                scan,
                UnsupportedFile(
                    location="library",
                    relative_path="external/old.mov",
                    extension=".mov",
                    file_size=25,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        scan_id = scan.id
        source_id = source.id
        photo_id = external_photo.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        scan = db.get(Scan, scan_id)
        assert scan.status == "partial"
        assert scan.warning
        assert db.get(Photo, photo_id).last_seen_scan_id == scan_id

    confirmed = client.post(f"/api/scans/{scan_id}/confirm-empty")
    assert confirmed.status_code == 409
    with test_session() as db:
        assert db.get(Photo, photo_id).availability == "available"
        assert db.query(UnsupportedFile).filter_by(relative_path="external/old.mov").one()

    external_root.mkdir()
    (external_root / "old.jpg").write_bytes(b"returned photo")
    monkeypatch.setattr(
        tasks.process_photo, "apply_async", lambda *args, **kwargs: None
    )
    with test_session() as db:
        retry_scan = Scan(source_id=source_id, status="queued")
        db.add(retry_scan)
        db.commit()
        retry_scan_id = retry_scan.id

    tasks.scan_library.run(str(retry_scan_id), str(source_id))

    with test_session() as db:
        retry_scan = db.get(Scan, retry_scan_id)
        assert retry_scan.warning is None
        assert retry_scan.status == "queued"
        assert db.get(Source, source_id).status == "online"
        assert db.get(Photo, photo_id).last_seen_scan_id == retry_scan_id
        assert db.query(UnsupportedFile).filter_by(
            relative_path="external/old.mov"
        ).one_or_none() is None
