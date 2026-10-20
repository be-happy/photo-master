from pathlib import Path
from uuid import UUID, uuid4

import pytest
from celery.exceptions import Retry
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.db import Base
from app.exclusions import is_excluded
from app.models import (
    Photo,
    PhotoJob,
    Scan,
    ScanExclusion,
    ScanItem,
    Source,
    UnsupportedFile,
)
from app.previews import library_preview_path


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
    monkeypatch.setattr(
        tasks.process_photo,
        "apply_async",
        lambda args, task_id=None: None,
    )
    monkeypatch.setattr(main, "init_db", lambda: None)
    class FakeRedis:
        def __init__(self):
            self.values = {}

        def get(self, key):
            return self.values.get(key)

        def set(self, key, value, ex=None):
            self.values[key] = value
            return True

        def delete(self, key):
            self.values.pop(key, None)

        def scan_iter(self, _pattern):
            return []

        def hgetall(self, _key):
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", "")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root_2", "")
    with TestClient(main.app) as client:
        yield client, test_session, photo_root
    engine.dispose()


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
    monkeypatch.setattr(tasks.process_photo, "apply_async", lambda *args, **kwargs: None)
    progress_updates = []
    monkeypatch.setattr(
        tasks,
        "_update_active_task",
        lambda _task_id, _task, **updates: progress_updates.append(updates),
    )

    with test_session() as db:
        scan = db.get(Scan, UUID(library_response.json()["id"]))
        source_id = scan.source_id
        scan_id = scan.id

    tasks.scan_library.run(str(scan_id), str(source_id))

    with test_session() as db:
        assert {photo.file_name for photo in db.query(Photo).all()} == {
            "visible.jpg",
            "raw-photo.CR2",
        }
        assert db.query(UnsupportedFile).count() == 0
    assert any(
        update.get("current_path") == str(visible_dir / "raw-photo.CR2")
        and update.get("library_files_discovered", 0) >= 1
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
    assert progress_updates[-1]["library_jobs_queued"] == 2
    assert progress_updates[-1]["library_files_discovered"] == 2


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
        assert scan.status == "confirm_empty"

    response = client.post(f"/api/scans/{scan_id}/confirm-empty")
    assert response.status_code == 200
    with test_session() as db:
        assert db.get(Photo, photo_id).availability == "available"
        assert db.get(Photo, missing_photo_id).availability == "missing"


def test_library_scan_tracks_unsupported_files_and_reconciles_complete_scan(
    exclusion_app, monkeypatch
) -> None:
    client, test_session, photo_root = exclusion_app
    (photo_root / "clip.MOV").write_bytes(b"video bytes")
    (photo_root / "second.mov").write_bytes(b"second video")
    (photo_root / "README").write_bytes(b"extensionless bytes")
    excluded_directory = photo_root / "archive"
    excluded_directory.mkdir()
    (excluded_directory / "kept.avi").write_bytes(b"excluded video")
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
                    relative_path="gone.avi",
                    extension=".avi",
                    file_size=20,
                    modified_ns=0,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/kept.avi",
                    extension=".avi",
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
            "clip.MOV",
            "second.mov",
            "README",
            "archive/kept.avi",
        }
        assert records["clip.MOV"].extension == ".mov"
        assert records["clip.MOV"].file_size == len(b"video bytes")
        assert records["README"].extension is None
        assert records["README"].file_size == len(b"extensionless bytes")
        assert records["archive/kept.avi"].last_seen_scan_id == scan_id

    response = client.get("/api/unsupported-files")
    assert response.status_code == 200
    buckets = {
        (bucket["location"], bucket["extension"]): bucket
        for bucket in response.json()["buckets"]
    }
    assert buckets[("library", ".mov")]["files"] == 2
    assert buckets[("library", ".mov")]["bytes"] == len(b"video bytessecond video")
    assert buckets[("library", None)]["files"] == 1
    paths = client.get(
        "/api/unsupported-files?location=library&extension=.mov"
    ).json()
    assert paths["total"] == 2
    assert paths["items"][0]["relative_path"] == "clip.MOV"
    assert paths["items"][0]["file_size"] == len(b"video bytes")
    next_page = client.get(
        "/api/unsupported-files?location=library&extension=.mov&limit=1&offset=1"
    ).json()
    assert next_page["total"] == 2
    assert next_page["items"][0]["relative_path"] == "second.mov"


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

    def incomplete_walk(*_args, **kwargs):
        yield str(photo_root), [], []
        kwargs["onerror"](PermissionError("scan traversal blocked"))

    monkeypatch.setattr(tasks.os, "walk", incomplete_walk)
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
            processing_status="queued",
        )
        scan = Scan(source_id=source.id, status="queued", jobs_total=1)
        db.add_all([photo, scan])
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id)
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
    (photo_root / "reachable.mov").write_bytes(b"reachable video")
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
        assert inventory_paths == {"external/old.mov", "reachable.mov"}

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


def test_permission_error_in_external_symlink_preserves_only_that_subtree(
    exclusion_app, monkeypatch
) -> None:
    _, test_session, photo_root = exclusion_app
    external_root = photo_root.parent / "partially-readable-library"
    external_root.mkdir()
    linked_path = photo_root / "external"
    linked_path.symlink_to(external_root, target_is_directory=True)
    (photo_root / "reachable.jpg").write_bytes(b"reachable")
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", str(external_root))
    monkeypatch.setattr(tasks, "_update_active_task", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        tasks.process_photo, "apply_async", lambda *args, **kwargs: None
    )

    def walk_with_external_permission_error(
        root, *, topdown, onerror, followlinks
    ):
        yield str(photo_root), ["external"], ["reachable.jpg"]
        onerror(
            PermissionError(
                13, "Permission denied", str(linked_path / "private")
            )
        )

    monkeypatch.setattr(tasks.os, "walk", walk_with_external_permission_error)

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


def test_unavailable_external_root_is_preserved_after_empty_scan_confirmation(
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
        assert scan.status == "confirm_empty"
        assert scan.warning
        assert db.get(Photo, photo_id).last_seen_scan_id == scan_id

    confirmed = client.post(f"/api/scans/{scan_id}/confirm-empty")
    assert confirmed.status_code == 200
    assert confirmed.json()["status"] == "partial"
    assert confirmed.json()["warning"]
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
