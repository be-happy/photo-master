from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4
from zipfile import ZIP_STORED, ZipFile

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.models import (
    Base,
    Photo,
    PhotoFingerprint,
    Source,
    SyncChange,
    SyncNode,
    SyncEntityState,
    UnsupportedFile,
)
from app.schemas import SyncChangeBatch
from app import main
from app import synchronization


def _session_factory(tmp_path: Path, monkeypatch):
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    monkeypatch.setattr(
        synchronization,
        "get_settings",
        lambda: SimpleNamespace(photo_root=tmp_path, preview_root=tmp_path / "cache"),
    )
    synchronization.install_sync_tracking()
    return sessionmaker(bind=engine, expire_on_commit=False)


def test_journals_multiple_library_entities_with_unique_sequences(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        db.add_all(
            [
                Photo(
                    id=uuid4(),
                    source_id=source.id,
                    file_path=str(tmp_path / "photo.jpg"),
                    file_name="photo.jpg",
                    file_size=10,
                    availability="available",
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/video.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="inbox",
                    relative_path="incoming.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.flush()

        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()
        node = db.get(SyncNode, 1)

        assert [change.entity_type for change in changes] == ["photo", "unsupported"]
        assert [change.sequence for change in changes] == [1, 2]
        assert len({change.origin_node_id for change in changes}) == 1
        assert node is not None and node.sequence == 2


def test_journals_fingerprint_after_its_photo_is_persisted(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(tmp_path / "photo.jpg"),
            file_name="photo.jpg",
            file_size=10,
            availability="available",
        )
        db.add(photo)
        db.flush()

        fingerprint = PhotoFingerprint(
            photo_id=photo.id,
            file_size=10,
            modified_ns=30,
            sha256="a" * 64,
        )
        db.add(fingerprint)
        db.flush()
        db.commit()

        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()

        assert [change.entity_type for change in changes] == ["photo", "fingerprint"]
        assert [change.sequence for change in changes] == [1, 2]
        assert changes[1].entity_key == "fingerprint:photo.jpg"


def test_seed_catalog_bootstraps_existing_records_once(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        photo = Photo(
            id=uuid4(),
            source_id=source.id,
            file_path=str(tmp_path / "photo.jpg"),
            file_name="photo.jpg",
            file_size=10,
            availability="available",
        )
        db.info["catalog_sync_importing"] = True
        db.add_all(
            [
                photo,
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=10,
                    modified_ns=30,
                    sha256="b" * 64,
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="archive/video.xyz",
                    extension=".xyz",
                    file_size=20,
                    modified_ns=30,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        db.info.pop("catalog_sync_importing", None)

        synchronization.seed_catalog(db, batch_size=1)
        first_count = db.query(SyncChange).count()
        synchronization.seed_catalog(db, batch_size=1)
        changes = db.scalars(select(SyncChange).order_by(SyncChange.sequence)).all()

        assert first_count == 3
        assert len(changes) == 3
        assert [change.sequence for change in changes] == [1, 2, 3]
        assert {change.entity_type for change in changes} == {
            "photo",
            "fingerprint",
            "unsupported",
        }


def test_sync_identity_requires_the_shared_token(monkeypatch) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    monkeypatch.setattr(main, "init_db", lambda: None)
    monkeypatch.setattr(main, "migrate_flat_previews", lambda *_args: None)
    monkeypatch.setattr(main.settings, "sync_token", "shared-secret")

    with TestClient(main.app) as client:
        assert client.get("/api/sync/identity").status_code == 401
        response = client.get(
            "/api/sync/identity",
            headers={"Authorization": "Bearer shared-secret"},
        )

    assert response.status_code == 200
    assert "node_id" in response.json()
    engine.dispose()


def test_received_photo_import_is_idempotent_and_stays_unverified(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    monkeypatch.setattr(main, "SessionLocal", session_factory)
    sender_id = uuid4()
    photo_id = uuid4()
    photo_change = {
        "sequence": 1,
        "origin_node_id": str(sender_id),
        "origin_sequence": 1,
        "entity_key": "photo:album/photo.jpg",
        "entity_type": "photo",
        "payload": {
            "photo_id": str(photo_id),
            "relative_path": "album/photo.jpg",
            "file_name": "photo.jpg",
            "file_size": 1024,
            "modified_at": None,
            "is_video": False,
            "video_duration_seconds": None,
            "video_codec": None,
            "video_frame_count": 0,
            "captured_at": None,
            "camera_make": None,
            "camera_model": None,
            "lens_model": None,
            "width": 800,
            "height": 600,
            "latitude": None,
            "longitude": None,
        },
        "version": {str(sender_id): 1},
        "deleted": False,
    }

    batch = SyncChangeBatch(
        sender_node_id=sender_id,
        through_sequence=1,
        changes=[photo_change],
    )
    first_result = main.receive_sync_changes(batch, _token="shared-secret")
    repeated_result = main.receive_sync_changes(batch, _token="shared-secret")

    with session_factory() as db:
        photo = db.scalar(
            select(Photo).where(
                Photo.file_path == str(tmp_path / "album/photo.jpg")
            )
        )
        changes = db.scalars(select(SyncChange)).all()

        assert first_result == repeated_result
        assert photo is not None
        assert photo.availability == "available"
        assert photo.sync_verification_pending is True
        assert len(changes) == 1
        assert db.get(SyncEntityState, "photo:album/photo.jpg").deleted is False

    tombstone = {
        **photo_change,
        "sequence": 2,
        "origin_sequence": 2,
        "payload": None,
        "version": {str(sender_id): 2},
        "deleted": True,
    }
    main.receive_sync_changes(
        SyncChangeBatch(
            sender_node_id=sender_id,
            through_sequence=2,
            changes=[tombstone],
        ),
        _token="shared-secret",
    )

    with session_factory() as db:
        assert (
            db.scalar(
                select(Photo).where(
                    Photo.file_path == str(tmp_path / "album/photo.jpg")
                )
            )
            is None
        )
        assert db.get(SyncEntityState, "photo:album/photo.jpg").deleted is True
        assert len(db.scalars(select(SyncChange)).all()) == 2


def test_identical_bootstrapped_records_do_not_show_conflicts() -> None:
    local = {
        "entity_key": "photo:photo.jpg",
        "entity_type": "photo",
        "payload": {"photo_id": str(uuid4()), "sha256": "a" * 64},
        "version": {"local-node": 1},
        "deleted": False,
    }
    remote = {
        **local,
        "payload": {"photo_id": str(uuid4()), "sha256": "a" * 64},
        "version": {"peer-node": 1},
    }

    assert main._sync_conflict("photo:photo.jpg", local, remote) is None

    remote["payload"]["sha256"] = "b" * 64
    conflict = main._sync_conflict("photo:photo.jpg", local, remote)

    assert conflict is not None
    assert conflict.relative_path == "photo.jpg"


def test_preview_archive_imports_only_managed_jpeg_files(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    local_id = uuid4()
    remote_id = str(uuid4())
    with session_factory() as db:
        source = Source(root_path=str(tmp_path))
        db.add(source)
        db.flush()
        db.add(
            Photo(
                id=local_id,
                source_id=source.id,
                file_path=str(tmp_path / "photo.jpg"),
                file_name="photo.jpg",
                file_size=10,
                availability="available",
            )
        )
        db.flush()
        buffer = BytesIO()
        with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
            archive.writestr(f"{remote_id}/0.jpg", b"\xff\xd8\xffpreview")

        assert synchronization.apply_preview_archive(
            db, buffer.getvalue(), {remote_id: "photo.jpg"}
        ) == 1
        db.commit()
        photo = db.get(Photo, local_id)
        preview = tmp_path / "cache" / local_id.hex[:2] / f"{local_id}.jpg"

        assert preview.read_bytes() == b"\xff\xd8\xffpreview"
        assert photo.thumbnail_path == str(preview)


def test_preview_archive_rejects_unsafe_paths_and_non_jpegs(
    tmp_path: Path, monkeypatch
) -> None:
    session_factory = _session_factory(tmp_path, monkeypatch)
    remote_id = str(uuid4())

    def archive_with(name: str, content: bytes) -> bytes:
        buffer = BytesIO()
        with ZipFile(buffer, "w", compression=ZIP_STORED) as archive:
            archive.writestr(name, content)
        return buffer.getvalue()

    with session_factory() as db:
        with pytest.raises(ValueError, match="unsafe filename"):
            synchronization.apply_preview_archive(
                db,
                archive_with(f"../{remote_id}/0.jpg", b"\xff\xd8\xffimage"),
                {remote_id: "photo.jpg"},
            )
        with pytest.raises(ValueError, match="not a JPEG"):
            synchronization.apply_preview_archive(
                db,
                archive_with(f"{remote_id}/0.jpg", b"not an image"),
                {remote_id: "photo.jpg"},
            )


@pytest.mark.parametrize(
    "url",
    [
        "https://peer.example/api",
        "https://user:password@peer.example",
        "https://peer.example/?token=secret",
        "not a URL",
    ],
)
def test_peer_urls_must_be_origins_without_embedded_secrets_or_paths(url: str) -> None:
    with pytest.raises(ValueError):
        synchronization.validate_remote_url(url)
