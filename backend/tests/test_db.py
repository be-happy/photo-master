import json
from datetime import datetime, timezone
from uuid import uuid4

from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app.db import (
    Base,
    ensure_visual_bucket_index,
    ensure_inbox_file_action_trash_path_column,
    ensure_photo_processing_error_column,
    backfill_sync_verification_peer_ids,
    ensure_scan_pipeline_columns,
    ensure_scan_scope_column,
    ensure_scan_warning_column,
    ensure_sync_session_change_columns,
    ensure_sync_verification_column,
    ensure_sync_verification_peer_column,
    ensure_visual_fingerprint_columns,
)
from app.models import (
    AppSetting,
    Photo,
    PhotoFingerprint,
    PhotoVisualBucket,
    PhotoVisualRegionBucket,
    Source,
    SyncSession,
    SyncSessionChange,
    SyncTrustedPeer,
)
from app.processing import (
    visual_full_frame_bands,
    visual_region_fingerprint_bands,
)


def test_startup_columns_are_added_to_existing_tables() -> None:
    engine = create_engine("sqlite://", poolclass=StaticPool)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE photos (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(text("CREATE TABLE scans (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(text("CREATE TABLE inbox_scans (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(
            text("CREATE TABLE photo_fingerprints (photo_id VARCHAR(36) PRIMARY KEY)")
        )
        connection.execute(text("CREATE TABLE inbox_items (id VARCHAR(36) PRIMARY KEY)"))
        connection.execute(
            text(
                "CREATE TABLE inbox_file_actions "
                "(id VARCHAR(36) PRIMARY KEY, relative_path VARCHAR(4096))"
            )
        )
        connection.execute(
            text("CREATE TABLE inbox_matches (inbox_item_id VARCHAR(36), photo_id VARCHAR(36))")
        )
        connection.execute(
            text(
                "CREATE TABLE sync_session_changes "
                "(id INTEGER PRIMARY KEY, session_id VARCHAR(36), "
                "direction VARCHAR(12), payload TEXT)"
            )
        )

    ensure_photo_processing_error_column(engine)
    ensure_visual_fingerprint_columns(engine)
    ensure_inbox_file_action_trash_path_column(engine)
    ensure_scan_warning_column(engine)
    ensure_scan_pipeline_columns(engine)
    ensure_scan_scope_column(engine)
    ensure_sync_verification_column(engine)
    ensure_sync_verification_peer_column(engine)
    ensure_sync_session_change_columns(engine)

    photo_columns = {column["name"] for column in inspect(engine).get_columns("photos")}
    assert "processing_error" in photo_columns
    assert "sync_verification_pending" in photo_columns
    assert "sync_verification_peer_id" in photo_columns
    scan_columns = {column["name"] for column in inspect(engine).get_columns("scans")}
    assert "warning" in scan_columns
    assert {
        "items_total",
        "items_finished",
        "items_failed",
        "discovered_files",
        "traversal_complete",
        "scope_path",
    } <= scan_columns
    inbox_scan_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_scans")
    }
    assert {
        "possible_matches",
        "catalog_photos_total",
        "catalog_photos_finished",
        "items_total",
        "items_finished",
        "items_failed",
        "traversal_complete",
    } <= inbox_scan_columns
    for table_name in ("photo_fingerprints", "inbox_items"):
        columns = {column["name"] for column in inspect(engine).get_columns(table_name)}
        assert "visual_hash" in columns
        assert "visual_color_hash" in columns
        assert "visual_region_hashes" in columns
    match_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_matches")
    }
    assert "distance" in match_columns
    sync_change_columns = {
        column["name"]
        for column in inspect(engine).get_columns("sync_session_changes")
    }
    assert {"entity_key", "entity_key_digest", "sequence"} <= sync_change_columns
    sync_change_indexes = {
        index["name"] for index in inspect(engine).get_indexes("sync_session_changes")
    }
    assert {
        "ix_sync_session_changes_lookup",
        "ix_sync_session_changes_sequence",
    } <= sync_change_indexes
    action_columns = {
        column["name"] for column in inspect(engine).get_columns("inbox_file_actions")
    }
    assert "trash_relative_path" in action_columns
    engine.dispose()


def test_sync_peer_backfill_uses_latest_retained_applied_change() -> None:
    engine = create_engine("sqlite://", poolclass=StaticPool)
    Base.metadata.create_all(engine)
    first_node_id = uuid4()
    last_node_id = uuid4()
    with Session(engine) as db:
        source = Source(root_path="/photos")
        db.add(source)
        db.flush()
        pending = Photo(
            source_id=source.id,
            file_path="/photos/album/pending.jpg",
            file_name="pending.jpg",
            sync_verification_pending=True,
        )
        unknown = Photo(
            source_id=source.id,
            file_path="/photos/album/unknown.jpg",
            file_name="unknown.jpg",
            sync_verification_pending=True,
        )
        verified = Photo(
            source_id=source.id,
            file_path="/photos/album/verified.jpg",
            file_name="verified.jpg",
            sync_verification_pending=False,
        )
        db.add_all([pending, unknown, verified])
        db.add_all(
            [
                SyncTrustedPeer(
                    peer_id="first-peer",
                    remote_url="https://first.example",
                    node_id=first_node_id,
                ),
                SyncTrustedPeer(
                    peer_id="last-peer",
                    remote_url="https://last.example",
                    node_id=last_node_id,
                ),
            ]
        )
        old_session = SyncSession(
            peer_node_id=first_node_id,
            remote_url="https://first.example",
            local_sequence=1,
            remote_sequence=1,
            created_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
            state="complete",
        )
        latest_session = SyncSession(
            peer_node_id=last_node_id,
            remote_url="https://last.example",
            local_sequence=2,
            remote_sequence=2,
            created_at=datetime(2025, 1, 2, tzinfo=timezone.utc),
            state="complete",
        )
        verified_session = SyncSession(
            peer_node_id=first_node_id,
            remote_url="https://first.example",
            local_sequence=3,
            remote_sequence=3,
            created_at=datetime(2025, 1, 3, tzinfo=timezone.utc),
            state="complete",
        )
        db.add_all([old_session, latest_session, verified_session])
        db.flush()
        db.add_all(
            [
                SyncSessionChange(
                    session_id=old_session.id,
                    direction="assets",
                    entity_key="photo:album/pending.jpg",
                    sequence=1,
                    payload="{}",
                ),
                SyncSessionChange(
                    session_id=latest_session.id,
                    direction="assets",
                    entity_key="photo:album/pending.jpg",
                    sequence=1,
                    payload="{}",
                ),
                SyncSessionChange(
                    session_id=verified_session.id,
                    direction="assets",
                    entity_key="photo:album/verified.jpg",
                    sequence=1,
                    payload="{}",
                ),
            ]
        )
        db.commit()
        pending_id = pending.id
        unknown_id = unknown.id
        verified_id = verified.id

    backfill_sync_verification_peer_ids(engine)
    with Session(engine) as db:
        assert db.get(Photo, pending_id).sync_verification_peer_id == "last-peer"
        assert db.get(Photo, unknown_id).sync_verification_peer_id is None
        assert db.get(Photo, verified_id).sync_verification_peer_id is None
    engine.dispose()


def test_visual_bucket_index_rebuilds_legacy_entries_and_is_idempotent() -> None:
    engine = create_engine("sqlite://", poolclass=StaticPool)
    Base.metadata.create_all(engine)
    visual_hash = ":".join(["0123456789abcdef"] * 8)
    region_hashes = ["0000000000000000", "ffffffffffffffff"]
    with Session(engine) as session:
        source = Source(root_path="/photos")
        session.add(source)
        session.flush()
        photo = Photo(
            source_id=source.id,
            file_path="/photos/photo.jpg",
            file_name="photo.jpg",
        )
        session.add(photo)
        session.flush()
        session.add_all(
            [
                PhotoFingerprint(
                    photo_id=photo.id,
                    file_size=1,
                    modified_ns=1,
                    sha256="0" * 64,
                    visual_hash=visual_hash,
                    visual_color_hash="ff" * 24,
                    visual_region_hashes=json.dumps(region_hashes),
                ),
                PhotoVisualBucket(photo_id=photo.id, band=4, value=255),
                AppSetting(key="photo_visual_bucket_index_version", value="2"),
            ]
        )
        session.commit()
        photo_id = photo.id

    ensure_visual_bucket_index(engine)

    with Session(engine) as session:
        actual = set(
            session.execute(
                select(PhotoVisualBucket.band, PhotoVisualBucket.value).where(
                    PhotoVisualBucket.photo_id == photo_id
                )
            ).all()
        )
        assert actual == visual_full_frame_bands(visual_hash)
        actual_region_buckets = set(
            session.execute(
                select(
                    PhotoVisualRegionBucket.region_index,
                    PhotoVisualRegionBucket.band,
                    PhotoVisualRegionBucket.value,
                ).where(PhotoVisualRegionBucket.photo_id == photo_id)
            ).all()
        )
        assert actual_region_buckets == visual_region_fingerprint_bands(
            region_hashes
        )
        assert (
            session.get(AppSetting, "photo_visual_bucket_index_version").value == "3"
        )
    ensure_visual_bucket_index(engine)
    with Session(engine) as session:
        assert session.scalar(
            select(PhotoVisualBucket.photo_id).where(
                PhotoVisualBucket.photo_id == photo_id,
                PhotoVisualBucket.band == 4,
                PhotoVisualBucket.value == 255,
            )
        ) is None
    engine.dispose()
