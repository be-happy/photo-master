import json
import logging
from pathlib import PurePosixPath

from sqlalchemy import Engine, create_engine, delete, insert, inspect, select, text
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.config import get_settings

_VISUAL_BUCKET_INDEX_VERSION_KEY = "photo_visual_bucket_index_version"
_VISUAL_BUCKET_INDEX_VERSION = "3"
_VISUAL_BUCKET_INDEX_LOCK_ID = 7_439_128_017
_VISUAL_BUCKET_INDEX_BATCH_SIZE = 250
_logger = logging.getLogger(__name__)


class Base(DeclarativeBase):
    pass


settings = get_settings()
engine = create_engine(
    settings.database_url,
    connect_args={"check_same_thread": False}
    if settings.database_url.startswith("sqlite")
    else {},
)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)


def init_db() -> None:
    from app import models  # noqa: F401

    Base.metadata.create_all(bind=engine)
    ensure_photo_processing_error_column(engine)
    ensure_visual_fingerprint_columns(engine)
    ensure_inbox_file_action_trash_path_column(engine)
    ensure_scan_warning_column(engine)
    ensure_scan_pipeline_columns(engine)
    ensure_scan_scope_column(engine)
    ensure_scan_item_resolved_path_column(engine)
    ensure_video_metadata_columns(engine)
    ensure_inbox_location_metadata_columns(engine)
    ensure_video_storyboard_fingerprint_columns(engine)
    ensure_sync_verification_column(engine)
    ensure_sync_verification_peer_column(engine)
    ensure_sync_session_change_columns(engine)
    backfill_sync_verification_peer_ids(engine)
    ensure_visual_bucket_index(engine)
    from app.synchronization import install_sync_tracking

    install_sync_tracking()


def visual_bucket_index_is_current(session: Session) -> bool:
    from app.models import AppSetting

    setting = session.get(AppSetting, _VISUAL_BUCKET_INDEX_VERSION_KEY)
    return setting is not None and setting.value == _VISUAL_BUCKET_INDEX_VERSION


def ensure_visual_bucket_index(bind: Engine) -> None:
    from app.models import (
        AppSetting,
        PhotoFingerprint,
        PhotoVisualBucket,
        PhotoVisualRegionBucket,
    )
    from app.processing import visual_full_frame_bands, visual_region_fingerprint_bands

    lock_connection = None
    if bind.dialect.name == "postgresql":
        lock_connection = bind.connect()
        lock_connection.execute(
            text("SELECT pg_advisory_lock(:lock_id)"),
            {"lock_id": _VISUAL_BUCKET_INDEX_LOCK_ID},
        )
        lock_connection.commit()

    try:
        with Session(bind=bind) as session:
            if visual_bucket_index_is_current(session):
                return

        _logger.info("Rebuilding visual fingerprint bucket index")
        if bind.dialect.name == "postgresql":
            with bind.begin() as connection:
                connection.execute(
                    text("DROP INDEX IF EXISTS ix_photo_visual_buckets_lookup")
                )
                connection.execute(
                    text(
                        "DROP INDEX IF EXISTS "
                        "ix_photo_visual_region_buckets_lookup"
                    )
                )
                connection.execute(
                    text(
                        "TRUNCATE TABLE photo_visual_buckets, "
                        "photo_visual_region_buckets"
                    )
                )
        else:
            with bind.begin() as connection:
                connection.execute(delete(PhotoVisualRegionBucket))
                connection.execute(delete(PhotoVisualBucket))

        if bind.dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import insert as dialect_insert
        elif bind.dialect.name == "sqlite":
            from sqlalchemy.dialects.sqlite import insert as dialect_insert
        else:
            dialect_insert = None

        if dialect_insert is None:
            bucket_insert = insert(PhotoVisualBucket)
            region_insert = insert(PhotoVisualRegionBucket)
        else:
            bucket_insert = dialect_insert(PhotoVisualBucket).on_conflict_do_nothing()
            region_insert = (
                dialect_insert(PhotoVisualRegionBucket).on_conflict_do_nothing()
            )

        indexed_count = 0
        last_photo_id = None
        while True:
            with Session(bind=bind) as session:
                statement = (
                    select(
                        PhotoFingerprint.photo_id,
                        PhotoFingerprint.visual_hash,
                        PhotoFingerprint.visual_region_hashes,
                    )
                    .where(PhotoFingerprint.visual_hash.is_not(None))
                    .order_by(PhotoFingerprint.photo_id)
                    .limit(_VISUAL_BUCKET_INDEX_BATCH_SIZE)
                )
                if last_photo_id is not None:
                    statement = statement.where(
                        PhotoFingerprint.photo_id > last_photo_id
                    )
                fingerprints = session.execute(statement).all()
            if not fingerprints:
                break

            bucket_rows = []
            region_rows = []
            for photo_id, value, encoded_regions in fingerprints:
                regions = json.loads(encoded_regions or "[]")
                if not isinstance(regions, list) or not all(
                    isinstance(region, str) and len(region) == 16
                    for region in regions
                ):
                    raise ValueError(
                        f"Malformed regional visual fingerprints for photo {photo_id}"
                    )
                bucket_rows.extend(
                    {"photo_id": photo_id, "band": band, "value": bucket}
                    for band, bucket in visual_full_frame_bands(value)
                )
                region_rows.extend(
                    {
                        "photo_id": photo_id,
                        "region_index": region_index,
                        "band": band,
                        "value": bucket,
                    }
                    for region_index, band, bucket in visual_region_fingerprint_bands(
                        regions
                    )
                )

            with bind.begin() as connection:
                if bucket_rows:
                    connection.execute(bucket_insert, bucket_rows)
                if region_rows:
                    connection.execute(region_insert, region_rows)
            indexed_count += len(fingerprints)
            last_photo_id = fingerprints[-1].photo_id
            if indexed_count % 10_000 < _VISUAL_BUCKET_INDEX_BATCH_SIZE:
                _logger.info(
                    "Rebuilt visual fingerprint buckets for %d photos",
                    indexed_count,
                )

        if bind.dialect.name == "postgresql":
            with bind.begin() as connection:
                connection.execute(
                    text(
                        "CREATE INDEX ix_photo_visual_buckets_lookup "
                        "ON photo_visual_buckets (band, value) INCLUDE (photo_id)"
                    )
                )
                connection.execute(
                    text(
                        "CREATE INDEX ix_photo_visual_region_buckets_lookup "
                        "ON photo_visual_region_buckets (band, value) "
                        "INCLUDE (photo_id, region_index)"
                    )
                )
            with bind.connect().execution_options(
                isolation_level="AUTOCOMMIT"
            ) as connection:
                connection.execute(
                    text("VACUUM (ANALYZE) photo_visual_buckets")
                )
                connection.execute(
                    text("VACUUM (ANALYZE) photo_visual_region_buckets")
                )

        with Session(bind=bind) as session:
            setting = session.get(AppSetting, _VISUAL_BUCKET_INDEX_VERSION_KEY)
            if setting is None:
                session.add(
                    AppSetting(
                        key=_VISUAL_BUCKET_INDEX_VERSION_KEY,
                        value=_VISUAL_BUCKET_INDEX_VERSION,
                    )
                )
            else:
                setting.value = _VISUAL_BUCKET_INDEX_VERSION
            session.commit()
        _logger.info(
            "Finished rebuilding visual fingerprint bucket index for %d photos",
            indexed_count,
        )
    finally:
        if lock_connection is not None:
            try:
                lock_connection.execute(
                    text("SELECT pg_advisory_unlock(:lock_id)"),
                    {"lock_id": _VISUAL_BUCKET_INDEX_LOCK_ID},
                )
                lock_connection.commit()
            finally:
                lock_connection.close()


def ensure_photo_processing_error_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("photos")}
    if "processing_error" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE photos ADD COLUMN processing_error TEXT"))


def ensure_visual_fingerprint_columns(bind: Engine) -> None:
    columns_to_add = (
        ("photo_fingerprints", "visual_hash", "VARCHAR(135)"),
        ("photo_fingerprints", "visual_color_hash", "VARCHAR(48)"),
        ("photo_fingerprints", "visual_region_hashes", "TEXT"),
        ("inbox_items", "visual_hash", "VARCHAR(135)"),
        ("inbox_items", "visual_color_hash", "VARCHAR(48)"),
        ("inbox_items", "visual_region_hashes", "TEXT"),
        ("inbox_matches", "distance", "INTEGER"),
    )
    for table_name, column_name, column_type in columns_to_add:
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        if column_name not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE {table_name} ADD COLUMN {column_name} {column_type}"
                    )
                )


def ensure_inbox_file_action_trash_path_column(bind: Engine) -> None:
    columns = {
        column["name"] for column in inspect(bind).get_columns("inbox_file_actions")
    }
    if "trash_relative_path" not in columns:
        with bind.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE inbox_file_actions "
                    "ADD COLUMN trash_relative_path VARCHAR(4096)"
                )
            )


def ensure_scan_warning_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("scans")}
    if "warning" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE scans ADD COLUMN warning TEXT"))


def ensure_scan_pipeline_columns(bind: Engine) -> None:
    columns_to_add = {
        "scans": (
            ("items_total", "INTEGER NOT NULL DEFAULT 0"),
            ("items_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_failed", "INTEGER NOT NULL DEFAULT 0"),
            ("discovered_files", "INTEGER NOT NULL DEFAULT 0"),
            ("traversal_complete", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ),
        "inbox_scans": (
            ("possible_matches", "INTEGER NOT NULL DEFAULT 0"),
            ("catalog_photos_total", "INTEGER NOT NULL DEFAULT 0"),
            ("catalog_photos_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_total", "INTEGER NOT NULL DEFAULT 0"),
            ("items_finished", "INTEGER NOT NULL DEFAULT 0"),
            ("items_failed", "INTEGER NOT NULL DEFAULT 0"),
            ("traversal_complete", "BOOLEAN NOT NULL DEFAULT FALSE"),
        ),
    }
    for table_name, additions in columns_to_add.items():
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        for column_name, column_type in additions:
            if column_name not in columns:
                with bind.begin() as connection:
                    connection.execute(
                        text(
                            f"ALTER TABLE {table_name} ADD COLUMN "
                            f"{column_name} {column_type}"
                        )
                    )


def ensure_scan_scope_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("scans")}
    if "scope_path" not in columns:
        with bind.begin() as connection:
            connection.execute(text("ALTER TABLE scans ADD COLUMN scope_path VARCHAR(4096)"))


def ensure_scan_item_resolved_path_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("scan_items")}
    if "resolved_path" not in columns:
        with bind.begin() as connection:
            connection.execute(
                text("ALTER TABLE scan_items ADD COLUMN resolved_path VARCHAR(4096)")
            )


def ensure_video_metadata_columns(bind: Engine) -> None:
    columns_to_add = {
        "photos": (
            ("is_video", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("video_duration_seconds", "FLOAT"),
            ("video_codec", "VARCHAR(100)"),
            ("video_frame_count", "INTEGER NOT NULL DEFAULT 0"),
        ),
        "inbox_items": (
            ("is_video", "BOOLEAN NOT NULL DEFAULT FALSE"),
            ("video_duration_seconds", "FLOAT"),
            ("video_codec", "VARCHAR(100)"),
            ("video_frame_count", "INTEGER NOT NULL DEFAULT 0"),
        ),
    }
    for table_name, additions in columns_to_add.items():
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        for column_name, column_type in additions:
            if column_name not in columns:
                with bind.begin() as connection:
                    connection.execute(
                        text(
                            f"ALTER TABLE {table_name} ADD COLUMN "
                            f"{column_name} {column_type}"
                        )
                    )


def ensure_inbox_location_metadata_columns(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("inbox_items")}
    for column_name in ("latitude", "longitude"):
        if column_name not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE inbox_items ADD COLUMN "
                        f"{column_name} FLOAT"
                    )
                )


def ensure_video_storyboard_fingerprint_columns(bind: Engine) -> None:
    for table_name in ("photo_fingerprints", "inbox_items"):
        columns = {column["name"] for column in inspect(bind).get_columns(table_name)}
        if "storyboard_fingerprints" not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE {table_name} "
                        "ADD COLUMN storyboard_fingerprints TEXT"
                    )
                )


def ensure_sync_verification_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("photos")}
    if "sync_verification_pending" not in columns:
        with bind.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE photos ADD COLUMN "
                    "sync_verification_pending BOOLEAN NOT NULL DEFAULT FALSE"
                )
            )


def ensure_sync_verification_peer_column(bind: Engine) -> None:
    columns = {column["name"] for column in inspect(bind).get_columns("photos")}
    if "sync_verification_peer_id" not in columns:
        with bind.begin() as connection:
            connection.execute(
                text(
                    "ALTER TABLE photos ADD COLUMN "
                    "sync_verification_peer_id VARCHAR(64)"
                )
            )


def backfill_sync_verification_peer_ids(bind: Engine) -> None:
    from app.models import Photo, Source, SyncSession, SyncSessionChange, SyncTrustedPeer

    with Session(bind) as db:
        pending_photos = db.execute(
            select(Photo, Source.root_path)
            .join(Source, Source.id == Photo.source_id)
            .where(
                Photo.sync_verification_pending.is_(True),
                Photo.sync_verification_peer_id.is_(None),
            )
        ).all()
        entity_keys_by_photo: dict[Photo, str] = {}
        for photo, root_path in pending_photos:
            try:
                relative_path = PurePosixPath(photo.file_path).relative_to(
                    PurePosixPath(root_path)
                )
            except ValueError:
                continue
            if relative_path.parts and all(
                part not in {"", ".", ".."} for part in relative_path.parts
            ):
                entity_keys_by_photo[photo] = f"photo:{relative_path.as_posix()}"

        latest_peer_by_entity: dict[str, str] = {}
        entity_keys = list(entity_keys_by_photo.values())
        for start in range(0, len(entity_keys), 400):
            batch = entity_keys[start : start + 400]
            applied_changes = db.execute(
                select(
                    SyncSessionChange.entity_key,
                    SyncTrustedPeer.peer_id,
                )
                .join(
                    SyncSession,
                    SyncSession.id == SyncSessionChange.session_id,
                )
                .join(
                    SyncTrustedPeer,
                    SyncTrustedPeer.node_id == SyncSession.peer_node_id,
                )
                .where(
                    SyncSessionChange.direction == "assets",
                    SyncSessionChange.entity_key.in_(batch),
                )
                .order_by(
                    SyncSession.created_at.desc(),
                    SyncSessionChange.id.desc(),
                )
            ).all()
            for entity_key, peer_id in applied_changes:
                latest_peer_by_entity.setdefault(entity_key, peer_id)

        updated = False
        for photo, entity_key in entity_keys_by_photo.items():
            peer_id = latest_peer_by_entity.get(entity_key)
            if (
                peer_id is not None
                and photo.sync_verification_pending
                and photo.sync_verification_peer_id is None
            ):
                photo.sync_verification_peer_id = peer_id
                updated = True
        if updated:
            db.commit()


def ensure_sync_session_change_columns(bind: Engine) -> None:
    columns = {
        column["name"] for column in inspect(bind).get_columns("sync_session_changes")
    }
    additions = (
        ("entity_key", "TEXT"),
        ("entity_key_digest", "VARCHAR(64)"),
        ("sequence", "BIGINT NOT NULL DEFAULT 0"),
    )
    for column_name, column_type in additions:
        if column_name not in columns:
            with bind.begin() as connection:
                connection.execute(
                    text(
                        f"ALTER TABLE sync_session_changes ADD COLUMN "
                        f"{column_name} {column_type}"
                    )
                )
    from app.models import SyncSessionChange

    indexes = {
        index_definition.name: index_definition
        for index_definition in SyncSessionChange.__table__.indexes
    }
    for index_name in (
        "ix_sync_session_changes_lookup",
        "ix_sync_session_changes_sequence",
    ):
        indexes[index_name].create(bind, checkfirst=True)
