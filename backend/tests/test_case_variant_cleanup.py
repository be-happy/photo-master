import sys
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.case_variant_cleanup import (
    active_work_issues,
    apply_cleanup,
    create_cleanup_plan,
)
from app.db import Base
from app.models import (
    Photo,
    PhotoFingerprint,
    PhotoJob,
    Scan,
    ScanItem,
    Source,
    SyncChange,
    SyncSession,
    UnsupportedFile,
)
from app.previews import library_preview_path
from app.synchronization import install_sync_tracking


def _session_factory():
    engine = create_engine("sqlite://", poolclass=StaticPool)
    Base.metadata.create_all(engine)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def test_cleanup_plan_matches_only_exact_case_sensitive_folder_names(
    tmp_path: Path,
) -> None:
    engine, session_factory = _session_factory()
    source_root = tmp_path / "photos"
    with session_factory() as db:
        source = Source(root_path=str(source_root))
        db.add(source)
        db.flush()
        target_case_photo = Photo(
            source_id=source.id,
            file_path=str(source_root / "ExampleFolder" / "photo.jpg"),
            file_name="photo.jpg",
        )
        lowercase = Photo(
            source_id=source.id,
            file_path=str(source_root / "examplefolder" / "photo.jpg"),
            file_name="photo.jpg",
        )
        prefix = Photo(
            source_id=source.id,
            file_path=str(source_root / "ExampleFolder-old" / "photo.jpg"),
            file_name="photo.jpg",
        )
        db.add_all([target_case_photo, lowercase, prefix])
        db.add_all(
            [
                UnsupportedFile(
                    location="library",
                    relative_path="ExampleFolder/readme.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="OtherFolder/readme.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="examplefolder/readme.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="inbox",
                    relative_path="ExampleFolder/inbox.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        target_case_photo_id = target_case_photo.id
        lowercase_id = lowercase.id
        prefix_id = prefix.id

        plan = create_cleanup_plan(db, source_root, "ExampleFolder")
        other_plan = create_cleanup_plan(db, source_root, "OtherFolder")

    assert [entry.id for entry in plan.photos] == [target_case_photo_id]
    assert [entry.relative_path for entry in plan.photos] == [
        "ExampleFolder/photo.jpg"
    ]
    assert [entry.relative_path for entry in plan.unsupported_files] == [
        "ExampleFolder/readme.txt"
    ]
    assert [entry.relative_path for entry in other_plan.unsupported_files] == [
        "OtherFolder/readme.txt"
    ]
    with Session(engine) as db:
        assert db.get(Photo, lowercase_id) is not None
        assert db.get(Photo, prefix_id) is not None
    engine.dispose()


def test_cleanup_removes_only_local_catalog_entries_without_sync_tombstones(
    tmp_path: Path,
) -> None:
    engine, session_factory = _session_factory()
    source_root = tmp_path / "photos"
    preview_root = tmp_path / "previews"
    target_original = source_root / "ExampleFolder" / "target.jpg"
    lowercase_original = source_root / "examplefolder" / "keep.jpg"
    target_original.parent.mkdir(parents=True)
    lowercase_original.parent.mkdir(parents=True)
    target_original.write_bytes(b"target-original")
    lowercase_original.write_bytes(b"lowercase-original")

    with session_factory() as db:
        source = Source(root_path=str(source_root))
        db.add(source)
        db.flush()
        target_photo = Photo(
            source_id=source.id,
            file_path=str(target_original),
            file_name=target_original.name,
        )
        lowercase_photo = Photo(
            source_id=source.id,
            file_path=str(lowercase_original),
            file_name=lowercase_original.name,
        )
        db.add_all([target_photo, lowercase_photo])
        db.add(
            UnsupportedFile(
                location="library",
                relative_path="ExampleFolder/notes.txt",
                extension=".txt",
                file_size=1,
                modified_ns=1,
                last_seen_scan_id=uuid4(),
            )
        )
        db.add_all(
            [
                UnsupportedFile(
                    location="library",
                    relative_path="OtherFolder/notes.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
                UnsupportedFile(
                    location="library",
                    relative_path="examplefolder/keep.txt",
                    extension=".txt",
                    file_size=1,
                    modified_ns=1,
                    last_seen_scan_id=uuid4(),
                ),
            ]
        )
        db.commit()
        target_photo_id = target_photo.id
        lowercase_photo_id = lowercase_photo.id
        scan = Scan(source_id=source.id, status="complete")
        db.add(scan)
        db.flush()
        target_scan_item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="photo",
            relative_path="ExampleFolder/target.jpg",
            file_path=str(target_original),
            photo_id=target_photo_id,
            status="complete",
        )
        lowercase_scan_item = ScanItem(
            scan_type="library",
            scan_id=scan.id,
            item_kind="photo",
            relative_path="examplefolder/keep.jpg",
            file_path=str(lowercase_original),
            photo_id=lowercase_photo_id,
            status="complete",
        )
        db.add_all([target_scan_item, lowercase_scan_item])
        db.commit()
        target_scan_item_id = target_scan_item.id
        lowercase_scan_item_id = lowercase_scan_item.id
        db.add_all(
            [
                PhotoFingerprint(
                    photo_id=target_photo_id,
                    file_size=14,
                    modified_ns=1,
                    sha256="a" * 64,
                ),
                PhotoFingerprint(
                    photo_id=lowercase_photo_id,
                    file_size=17,
                    modified_ns=1,
                    sha256="b" * 64,
                ),
            ]
        )
        db.commit()
        plan = create_cleanup_plan(db, source_root, "ExampleFolder")

        thumbnail = library_preview_path(preview_root, target_photo_id)
        thumbnail.parent.mkdir(parents=True)
        thumbnail.write_bytes(b"managed-preview")
        install_sync_tracking()
        removed_paths = apply_cleanup(db, plan, preview_root, video_frame_count=3)

    assert removed_paths == [
        "ExampleFolder/notes.txt",
        "ExampleFolder/target.jpg",
    ]
    assert target_original.read_bytes() == b"target-original"
    assert lowercase_original.read_bytes() == b"lowercase-original"
    assert not thumbnail.exists()
    with session_factory() as db:
        assert db.get(Photo, target_photo_id) is None
        assert db.get(Photo, lowercase_photo_id) is not None
        assert db.get(ScanItem, target_scan_item_id).photo_id is None
        assert (
            db.get(ScanItem, lowercase_scan_item_id).photo_id == lowercase_photo_id
        )
        assert db.scalar(
            select(UnsupportedFile.id).where(
                UnsupportedFile.location == "library",
                UnsupportedFile.relative_path == "ExampleFolder/notes.txt",
            )
        ) is None
        assert db.scalar(
            select(UnsupportedFile.id).where(
                UnsupportedFile.location == "library",
                UnsupportedFile.relative_path == "OtherFolder/notes.txt",
            )
        ) is not None
        assert db.scalar(
            select(UnsupportedFile.id).where(
                UnsupportedFile.location == "library",
                UnsupportedFile.relative_path == "examplefolder/keep.txt",
            )
        ) is not None
        assert db.get(PhotoFingerprint, target_photo_id) is None
        assert db.get(PhotoFingerprint, lowercase_photo_id) is not None
        assert db.scalar(
            select(SyncChange.sequence).where(SyncChange.deleted.is_(True))
        ) is None
        repeated_plan = create_cleanup_plan(db, source_root, "ExampleFolder")
        assert repeated_plan.photos == ()
        assert repeated_plan.unsupported_files == ()
        assert not active_work_issues(db, repeated_plan)
    engine.dispose()


def test_cleanup_refuses_active_target_processing_or_scan(tmp_path: Path) -> None:
    engine, session_factory = _session_factory()
    source_root = tmp_path / "photos"
    with session_factory() as db:
        source = Source(root_path=str(source_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(source_root / "ExampleFolder" / "photo.jpg"),
            file_name="photo.jpg",
        )
        scan = Scan(
            source_id=source.id,
            status="scanning",
            scope_path="ExampleFolder",
        )
        db.add_all(
            [
                photo,
                scan,
                SyncSession(
                    peer_node_id=uuid4(),
                    remote_url="https://peer.example",
                    local_sequence=0,
                    remote_sequence=0,
                    state="applying_assets",
                ),
            ]
        )
        db.flush()
        db.add(PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued"))
        db.commit()

        plan = create_cleanup_plan(db, source_root, "ExampleFolder")
        issues = active_work_issues(db, plan)

    assert "target photos have queued or processing photo jobs" in issues
    assert "a Library scan overlaps ExampleFolder/" in issues
    assert "a peer sync session is active" in issues
    engine.dispose()


def test_cleanup_command_defaults_to_a_non_mutating_dry_run(
    tmp_path: Path, monkeypatch, capsys
) -> None:
    from app import config, db as app_db, main as app_main
    from app.case_variant_cleanup import main as cleanup_main

    engine, session_factory = _session_factory()
    source_root = tmp_path / "photos"
    with session_factory() as db:
        source = Source(root_path=str(source_root))
        db.add(source)
        db.flush()
        photo = Photo(
            source_id=source.id,
            file_path=str(source_root / "ExampleFolder" / "photo.jpg"),
            file_name="photo.jpg",
        )
        db.add(photo)
        db.commit()
        photo_id = photo.id

    monkeypatch.setattr(app_db, "SessionLocal", session_factory)
    monkeypatch.setattr(app_main, "control_redis", None)
    monkeypatch.setattr(
        config,
        "get_settings",
        lambda: SimpleNamespace(
            photo_root=source_root,
            preview_root=tmp_path / "previews",
        ),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        ["app.case_variant_cleanup", "ExampleFolder"],
    )

    assert cleanup_main() == 0
    output = capsys.readouterr().out
    assert "Target folder (exact case): ExampleFolder/" in output
    assert "ExampleFolder/photo.jpg" in output
    assert "Dry run only" in output
    with session_factory() as db:
        assert db.get(Photo, photo_id) is not None
    engine.dispose()


def test_cleanup_command_rejects_a_nested_folder_argument(capsys, monkeypatch) -> None:
    from app.case_variant_cleanup import main as cleanup_main

    monkeypatch.setattr(
        sys, "argv", ["app.case_variant_cleanup", "ExampleFolder/Child"]
    )

    try:
        cleanup_main()
    except SystemExit as error:
        assert error.code == 2
    else:
        raise AssertionError("expected argparse to reject a nested folder")
    assert "one top-level folder name" in capsys.readouterr().err
