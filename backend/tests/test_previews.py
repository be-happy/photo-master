from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.db import Base
from app.models import InboxItem, InboxScan, Photo, Source
from app.previews import (
    inbox_preview_path,
    library_preview_path,
    migrate_flat_previews,
)


def test_preview_paths_use_uuid_prefix_subdirectories(tmp_path: Path) -> None:
    preview_id = UUID("1a234567-89ab-cdef-0123-456789abcdef")

    assert library_preview_path(tmp_path, preview_id) == (
        tmp_path / "1a" / f"{preview_id}.jpg"
    )
    assert inbox_preview_path(tmp_path, preview_id) == (
        tmp_path / "inbox" / "1a" / f"{preview_id}.jpg"
    )


def test_flat_preview_migration_moves_both_kinds_and_is_idempotent(
    tmp_path: Path,
) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(engine, expire_on_commit=False)
    root = tmp_path / "previews"
    root.mkdir()

    with session_factory() as db:
        source = Source(root_path=str(tmp_path / "photos"))
        scan = InboxScan(status="completed")
        db.add_all([source, scan])
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(tmp_path / "photos" / "library.jpg"),
            file_name="library.jpg",
        )
        inbox_item = InboxItem(
            scan_id=scan.id,
            relative_path="inbox.jpg",
            file_name="inbox.jpg",
        )
        inbox_item_without_path = InboxItem(
            scan_id=scan.id,
            relative_path="recovered.jpg",
            file_name="recovered.jpg",
        )
        db.add_all([photo, inbox_item, inbox_item_without_path])
        db.flush()
        photo.thumbnail_path = str(root / f"{photo.id}.jpg")
        inbox_item.thumbnail_path = str(root / "inbox" / f"{inbox_item.id}.jpg")
        db.commit()
        photo_id = photo.id
        inbox_item_id = inbox_item.id
        recovered_item_id = inbox_item_without_path.id

    legacy_library_path = root / f"{photo_id}.jpg"
    legacy_inbox_path = root / "inbox" / f"{inbox_item_id}.jpg"
    recovered_inbox_path = root / "inbox" / f"{recovered_item_id}.jpg"
    orphaned_library_path = root / f"{uuid4()}.jpg"
    legacy_inbox_path.parent.mkdir()
    legacy_library_path.write_bytes(b"library preview bytes")
    legacy_inbox_path.write_bytes(b"inbox preview bytes")
    recovered_inbox_path.write_bytes(b"recovered inbox preview bytes")
    orphaned_library_path.write_bytes(b"orphaned preview bytes")

    migrate_flat_previews(session_factory, root)
    migrate_flat_previews(session_factory, root)

    library_path = library_preview_path(root, photo_id)
    inbox_path = inbox_preview_path(root, inbox_item_id)
    recovered_path = inbox_preview_path(root, recovered_item_id)
    orphaned_path = library_preview_path(root, UUID(orphaned_library_path.stem))
    assert library_path.read_bytes() == b"library preview bytes"
    assert inbox_path.read_bytes() == b"inbox preview bytes"
    assert recovered_path.read_bytes() == b"recovered inbox preview bytes"
    assert orphaned_path.read_bytes() == b"orphaned preview bytes"
    assert not legacy_library_path.exists()
    assert not legacy_inbox_path.exists()
    assert not recovered_inbox_path.exists()
    assert not orphaned_library_path.exists()
    with session_factory() as db:
        assert db.get(Photo, photo_id).thumbnail_path == str(library_path)
        assert db.get(InboxItem, inbox_item_id).thumbnail_path == str(inbox_path)
        assert db.get(InboxItem, recovered_item_id).thumbnail_path == str(recovered_path)
    engine.dispose()


def test_flat_preview_migration_does_not_overwrite_sharded_file(
    tmp_path: Path,
) -> None:
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    session_factory = sessionmaker(engine, expire_on_commit=False)
    root = tmp_path / "previews"
    root.mkdir()
    with session_factory() as db:
        source = Source(root_path=str(tmp_path / "photos"))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(tmp_path / "photos" / "library.jpg"),
            file_name="library.jpg",
        )
        db.add(photo)
        db.flush()
        photo.thumbnail_path = str(root / f"{photo.id}.jpg")
        db.commit()
        photo_id = photo.id

    legacy_path = root / f"{photo_id}.jpg"
    sharded_path = library_preview_path(root, photo_id)
    legacy_path.write_bytes(b"legacy preview")
    sharded_path.parent.mkdir(parents=True)
    sharded_path.write_bytes(b"existing sharded preview")

    with pytest.raises(RuntimeError, match="destination already exists"):
        migrate_flat_previews(session_factory, root)

    assert legacy_path.read_bytes() == b"legacy preview"
    assert sharded_path.read_bytes() == b"existing sharded preview"
    with session_factory() as db:
        assert db.get(Photo, photo_id).thumbnail_path == str(legacy_path)
    engine.dispose()
