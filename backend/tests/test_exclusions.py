from pathlib import Path
from uuid import uuid4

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
    photo_root = tmp_path / "photos"
    photo_root.mkdir()
    monkeypatch.setattr(main.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "photo_root", photo_root)
    with TestClient(main.app) as client:
        yield client, test_session, photo_root
    engine.dispose()


def test_scan_start_snapshots_shared_exclusions(exclusion_app, monkeypatch) -> None:
    client, test_session, _ = exclusion_app
    monkeypatch.setattr(main.scan_library, "apply_async", lambda args: None)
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
