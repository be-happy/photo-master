from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main
from app.db import Base
from app.models import Photo, PhotoJob, Scan, Source


@pytest.fixture
def test_client(monkeypatch: pytest.MonkeyPatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    test_session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", test_session)
    monkeypatch.setattr(main, "init_db", lambda: None)
    with TestClient(main.app) as client:
        yield client, test_session
    engine.dispose()


def test_confirm_empty_scan_marks_unseen_photo_missing(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="confirm_empty")
        db.add(scan)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/removed.jpg",
            file_name="removed.jpg",
            last_seen_scan_id=uuid4(),
        )
        db.add(photo)
        db.commit()
        scan_id = scan.id
        photo_id = photo.id

    response = client.post(f"/api/scans/{scan_id}/confirm-empty")

    assert response.status_code == 200
    assert response.json()["status"] == "completed"
    with test_session() as db:
        assert db.scalar(select(Photo).where(Photo.id == photo_id)).availability == "missing"


def test_older_empty_scan_cannot_override_a_newer_scan(test_client) -> None:
    client, test_session = test_client
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        empty_scan = Scan(
            source_id=source.id,
            status="confirm_empty",
            created_at=datetime(2025, 1, 1),
        )
        newer_scan = Scan(
            source_id=source.id,
            status="completed",
            created_at=datetime(2025, 1, 2),
        )
        db.add_all([empty_scan, newer_scan])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/returned.jpg",
            file_name="returned.jpg",
            availability="available",
            last_seen_scan_id=newer_scan.id,
        )
        db.add(photo)
        db.commit()
        empty_scan_id = empty_scan.id
        photo_id = photo.id

    response = client.post(f"/api/scans/{empty_scan_id}/confirm-empty")

    assert response.status_code == 409
    with test_session() as db:
        assert db.scalar(select(Photo).where(Photo.id == photo_id)).availability == "available"


def test_library_report_groups_photo_attributes(test_client, monkeypatch) -> None:
    client, test_session = test_client
    monkeypatch.setattr(main.settings, "photo_root", Path("/photos"))
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    source_id=source.id,
                    file_path="/photos/2020/a.jpg",
                    file_name="a.jpg",
                    file_size=100,
                    captured_at=datetime(2020, 5, 2),
                    camera_make="Acme",
                    camera_model="One",
                    latitude=1,
                    longitude=2,
                ),
                Photo(
                    source_id=source.id,
                    file_path="/photos/root.png",
                    file_name="root.png",
                    file_size=50,
                    camera_make=None,
                    camera_model=None,
                ),
                Photo(
                    source_id=source.id,
                    file_path="/outside/other.gif",
                    file_name="other.gif",
                    file_size=25,
                ),
            ]
        )
        db.commit()

    response = client.get("/api/reports/library")

    assert response.status_code == 200
    report = response.json()
    assert (report["total_photos"], report["total_bytes"]) == (3, 175)
    assert report["by_root_folder"] == [
        {"name": "(library root)", "photos": 1, "bytes": 50},
        {"name": "(outside library root)", "photos": 1, "bytes": 25},
        {"name": "2020", "photos": 1, "bytes": 100},
    ]
    assert report["by_year"] == [
        {"name": "Unknown", "photos": 2, "bytes": 75},
        {"name": "2020", "photos": 1, "bytes": 100},
    ]
    assert report["by_year_month"][1]["name"] == "2020-05"
    assert {bucket["name"]: bucket["photos"] for bucket in report["by_location"]} == {
        "GPS present": 1,
        "GPS missing": 2,
    }
    assert {bucket["name"]: bucket["photos"] for bucket in report["by_file_type"]} == {
        ".jpg": 1,
        ".png": 1,
        ".gif": 1,
    }


def test_worker_activity_includes_worker_heartbeat_and_recent_errors(test_client, monkeypatch) -> None:
    client, test_session = test_client

    class FakeRedis:
        def get(self, key):
            return None

        def scan_iter(self, pattern):
            return ["workers:heartbeat:worker-one"]

        def hgetall(self, key):
            if key == "workers:heartbeat:worker-one":
                return {"heartbeat_at": datetime.now(timezone.utc).isoformat()}
            if key == "workers:active:worker-one":
                return {"task_name": "app.process_photo", "task_id": str(job_id)}
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())
    with test_session() as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        scan = Scan(source_id=source.id, status="failed", jobs_total=1, jobs_finished=1)
        photo = Photo(
            source_id=source.id,
            file_path="/photos/broken.jpg",
            file_name="broken.jpg",
            file_size=12,
            processing_status="failed",
            processing_error="image file is truncated",
        )
        db.add_all([scan, photo])
        db.flush()
        job = PhotoJob(
            scan_id=scan.id,
            photo_id=photo.id,
            status="failed",
            error="image file is truncated",
        )
        db.add(job)
        db.commit()
        job_id = job.id
        photo_id = photo.id

    response = client.get("/api/workers")

    assert response.status_code == 200
    result = response.json()
    assert result["workers"][0]["name"] == "worker-one"
    assert result["workers"][0]["online"] is True
    assert result["workers"][0]["active_photo_path"] == "/photos/broken.jpg"
    assert result["recent_jobs"][0]["photo_id"] == str(photo_id)
    assert result["recent_jobs"][0]["error"] == "image file is truncated"
    photo_response = client.get("/api/photos")
    assert photo_response.json()[0]["processing_error"] == "image file is truncated"


def test_worker_activity_marks_stale_heartbeat_offline(test_client, monkeypatch) -> None:
    client, _ = test_client

    class FakeRedis:
        def get(self, key):
            return None

        def scan_iter(self, pattern):
            return ["workers:heartbeat:stale-worker"]

        def hgetall(self, key):
            if key == "workers:heartbeat:stale-worker":
                stale = datetime.now(timezone.utc).replace(year=2020)
                return {"heartbeat_at": stale.isoformat()}
            return {}

    monkeypatch.setattr(main, "control_redis", FakeRedis())

    response = client.get("/api/workers")

    assert response.status_code == 200
    assert response.json()["workers"][0]["online"] is False
