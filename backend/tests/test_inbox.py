from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from PIL import Image
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app import main, tasks
from app.db import Base
from app.models import (
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    ScanExclusion,
    Source,
)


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
    monkeypatch.setattr(main, "init_db", lambda: None)
    photo_root = tmp_path / "photos"
    inbox_root = tmp_path / "inbox"
    preview_root = tmp_path / "cache" / "previews"
    photo_root.mkdir()
    inbox_root.mkdir()
    monkeypatch.setattr(tasks.settings, "photo_root", photo_root)
    monkeypatch.setattr(tasks.settings, "inbox_root", inbox_root)
    monkeypatch.setattr(tasks.settings, "preview_root", preview_root)
    monkeypatch.setattr(tasks.settings, "photo_library_symlink_root", "")
    monkeypatch.setattr(main.settings, "preview_root", preview_root)
    with TestClient(main.app) as client:
        yield client, test_session, photo_root, inbox_root
    engine.dispose()


def test_inbox_scan_classifies_exact_unmatched_and_damaged_files(inbox_client) -> None:
    client, test_session, photo_root, inbox_root = inbox_client
    original = photo_root / "original.jpg"
    Image.new("RGB", (900, 600), "navy").save(original)
    original_bytes = original.read_bytes()
    inbox_copy = inbox_root / "copy.jpg"
    inbox_copy.write_bytes(original_bytes)
    inbox_copy_bytes = inbox_copy.read_bytes()
    Image.new("RGB", (320, 240), "orange").save(inbox_root / "new.jpg")
    (inbox_root / "broken.jpg").write_bytes(b"not a valid image")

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
        scan = InboxScan(status="queued")
        db.add_all([photo, scan])
        db.commit()
        scan_id = scan.id

    tasks.scan_inbox.run(str(scan_id))

    with test_session() as db:
        scan = db.get(InboxScan, scan_id)
        items = {
            item.file_name: item
            for item in db.scalars(select(InboxItem).where(InboxItem.scan_id == scan_id)).all()
        }
        assert scan.status == "completed"
        assert (scan.total_items, scan.exact_matches, scan.unmatched, scan.damaged) == (3, 1, 1, 1)
        assert items["copy.jpg"].status == "exact_duplicate"
        assert items["new.jpg"].status == "unmatched"
        assert items["broken.jpg"].status == "damaged"
        assert db.scalar(select(PhotoFingerprint).where(PhotoFingerprint.photo_id == photo.id))
        assert db.scalar(
            select(InboxMatch).where(InboxMatch.inbox_item_id == items["copy.jpg"].id)
        ).photo_id == photo.id

    response = client.get("/api/inbox")
    assert response.status_code == 200
    result = {item["file_name"]: item for item in response.json()["items"]}
    assert result["copy.jpg"]["matches"][0]["file_path"] == str(original)
    assert result["copy.jpg"]["thumbnail_available"] is True
    thumbnail = client.get(f"/api/inbox/items/{result['copy.jpg']['id']}/thumbnail")
    assert thumbnail.status_code == 200
    assert original.read_bytes() == original_bytes
    assert inbox_copy.read_bytes() == inbox_copy_bytes


def test_inbox_scan_endpoint_prevents_parallel_scans(inbox_client, monkeypatch) -> None:
    client, _, _, _ = inbox_client
    monkeypatch.setattr(main.scan_inbox, "apply_async", lambda args: None)

    first = client.post("/api/inbox/scans")
    second = client.post("/api/inbox/scans")

    assert first.status_code == 202
    assert first.json()["status"] == "queued"
    assert second.status_code == 409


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
    tasks.settings.photo_library_symlink_root = str(external_root)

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
