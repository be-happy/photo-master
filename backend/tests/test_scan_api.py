from datetime import datetime
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main
from app.db import Base
from app.models import Photo, Scan, Source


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
