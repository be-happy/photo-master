from pathlib import Path
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.db import Base
from app.exclusions import is_excluded
from app.models import Photo, Scan, ScanExclusion, Source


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
        assert [photo.file_name for photo in db.query(Photo).all()] == ["visible.jpg"]
    assert any(
        update.get("current_path") == str(visible_dir / "visible.jpg")
        and update.get("library_files_discovered") == 1
        for update in progress_updates
    )
    assert progress_updates[-1]["library_jobs_queued"] == 1
    assert progress_updates[-1]["library_files_discovered"] == 1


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
