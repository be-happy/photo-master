from datetime import datetime, timezone
from uuid import UUID, uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    DateTime,
    ForeignKey,
    Float,
    Index,
    Integer,
    SmallInteger,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import Uuid

from app.db import Base


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class Source(Base):
    __tablename__ = "sources"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    root_path: Mapped[str] = mapped_column(String(2048), unique=True)
    status: Mapped[str] = mapped_column(String(20), default="unknown")
    last_scan_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Scan(Base):
    __tablename__ = "scans"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    source_id: Mapped[UUID] = mapped_column(ForeignKey("sources.id"))
    status: Mapped[str] = mapped_column(String(20), default="queued")
    jobs_total: Mapped[int] = mapped_column(Integer, default=0)
    jobs_finished: Mapped[int] = mapped_column(Integer, default=0)
    items_total: Mapped[int] = mapped_column(Integer, default=0)
    items_finished: Mapped[int] = mapped_column(Integer, default=0)
    items_failed: Mapped[int] = mapped_column(Integer, default=0)
    discovered_files: Mapped[int] = mapped_column(Integer, default=0)
    traversal_complete: Mapped[bool] = mapped_column(Boolean, default=False)
    scope_path: Mapped[str | None] = mapped_column(String(4096))
    error: Mapped[str | None] = mapped_column(Text)
    warning: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AppSetting(Base):
    __tablename__ = "app_settings"

    key: Mapped[str] = mapped_column(String(100), primary_key=True)
    value: Mapped[str] = mapped_column(Text, default="")


class SyncNode(Base):
    __tablename__ = "sync_nodes"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    node_id: Mapped[UUID] = mapped_column(Uuid, unique=True, default=uuid4)
    sequence: Mapped[int] = mapped_column(BigInteger, default=0)


class SyncChange(Base):
    __tablename__ = "sync_changes"
    __table_args__ = (
        UniqueConstraint("origin_node_id", "origin_sequence"),
        Index("ix_sync_changes_sequence", "sequence"),
    )

    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    origin_node_id: Mapped[UUID] = mapped_column(Uuid)
    origin_sequence: Mapped[int] = mapped_column(BigInteger)
    entity_key: Mapped[str] = mapped_column(String(8192), index=True)
    entity_type: Mapped[str] = mapped_column(String(32))
    payload: Mapped[str | None] = mapped_column(Text)
    version: Mapped[str] = mapped_column(Text)
    deleted: Mapped[bool] = mapped_column(Boolean, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class SyncEntityState(Base):
    __tablename__ = "sync_entity_states"

    entity_key: Mapped[str] = mapped_column(String(8192), primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(32))
    payload: Mapped[str | None] = mapped_column(Text)
    version: Mapped[str] = mapped_column(Text)
    deleted: Mapped[bool] = mapped_column(Boolean, default=False)
    last_sequence: Mapped[int] = mapped_column(BigInteger)


class SyncPeerState(Base):
    __tablename__ = "sync_peer_states"

    node_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    received_sequence: Mapped[int] = mapped_column(BigInteger, default=0)
    sent_sequence: Mapped[int] = mapped_column(BigInteger, default=0)


class SyncTrustedPeer(Base):
    __tablename__ = "sync_trusted_peers"

    peer_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    remote_url: Mapped[str] = mapped_column(String(2048))
    node_id: Mapped[UUID] = mapped_column(Uuid, unique=True)
    trusted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class SyncPeerLease(Base):
    __tablename__ = "sync_peer_leases"

    peer_node_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    owner_node_id: Mapped[UUID] = mapped_column(Uuid)
    session_id: Mapped[UUID] = mapped_column(Uuid)
    lease_until: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class SyncSession(Base):
    __tablename__ = "sync_sessions"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    peer_node_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    remote_url: Mapped[str] = mapped_column(String(2048))
    local_sequence: Mapped[int] = mapped_column(BigInteger)
    remote_sequence: Mapped[int] = mapped_column(BigInteger)
    remote_received_local_sequence: Mapped[int] = mapped_column(BigInteger, default=0)
    outgoing_through_sequence: Mapped[int | None] = mapped_column(BigInteger)
    state: Mapped[str] = mapped_column(String(20), default="preview")
    summary: Mapped[str] = mapped_column(Text, default="{}")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class SyncSessionChange(Base):
    __tablename__ = "sync_session_changes"
    __table_args__ = (
        Index("ix_sync_session_changes_session", "session_id"),
        Index(
            "ix_sync_session_changes_lookup",
            "session_id",
            "direction",
            "entity_key_digest",
        ),
        Index(
            "ix_sync_session_changes_sequence",
            "session_id",
            "direction",
            "sequence",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    session_id: Mapped[UUID] = mapped_column(ForeignKey("sync_sessions.id", ondelete="CASCADE"))
    direction: Mapped[str] = mapped_column(String(12), default="incoming")
    entity_key: Mapped[str | None] = mapped_column(Text)
    entity_key_digest: Mapped[str | None] = mapped_column(String(64))
    sequence: Mapped[int] = mapped_column(BigInteger, default=0)
    payload: Mapped[str] = mapped_column(Text)


class ScanExclusion(Base):
    __tablename__ = "scan_exclusions"
    __table_args__ = (UniqueConstraint("scan_type", "scan_id"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_type: Mapped[str] = mapped_column(String(20))
    scan_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    patterns: Mapped[str] = mapped_column(Text, default="")


class Photo(Base):
    __tablename__ = "photos"
    __table_args__ = (UniqueConstraint("source_id", "file_path"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    source_id: Mapped[UUID] = mapped_column(ForeignKey("sources.id"), index=True)
    file_path: Mapped[str] = mapped_column(String(4096), index=True)
    file_name: Mapped[str] = mapped_column(String(1024))
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    modified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    availability: Mapped[str] = mapped_column(String(20), default="available", index=True)
    sync_verification_pending: Mapped[bool] = mapped_column(Boolean, default=False)
    sync_verification_peer_id: Mapped[str | None] = mapped_column(String(64))
    processing_status: Mapped[str] = mapped_column(String(20), default="queued")
    processing_error: Mapped[str | None] = mapped_column(Text)
    thumbnail_path: Mapped[str | None] = mapped_column(String(4096))
    is_video: Mapped[bool] = mapped_column(Boolean, default=False)
    video_duration_seconds: Mapped[float | None]
    video_codec: Mapped[str | None] = mapped_column(String(100))
    video_frame_count: Mapped[int] = mapped_column(Integer, default=0)
    captured_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=False), index=True)
    camera_make: Mapped[str | None] = mapped_column(String(255))
    camera_model: Mapped[str | None] = mapped_column(String(255), index=True)
    lens_model: Mapped[str | None] = mapped_column(String(255))
    width: Mapped[int | None] = mapped_column(Integer)
    height: Mapped[int | None] = mapped_column(Integer)
    latitude: Mapped[float | None]
    longitude: Mapped[float | None]
    last_seen_scan_id: Mapped[UUID | None] = mapped_column(Uuid)


class PhotoJob(Base):
    __tablename__ = "photo_jobs"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_id: Mapped[UUID] = mapped_column(ForeignKey("scans.id"), index=True)
    photo_id: Mapped[UUID] = mapped_column(ForeignKey("photos.id"), index=True)
    status: Mapped[str] = mapped_column(String(20), default="queued", index=True)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class ScanItem(Base):
    __tablename__ = "scan_items"
    __table_args__ = (
        UniqueConstraint("scan_type", "scan_id", "item_kind", "relative_path"),
        Index("ix_scan_items_scan_status", "scan_type", "scan_id", "status"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_type: Mapped[str] = mapped_column(String(20))
    scan_id: Mapped[UUID] = mapped_column(Uuid, index=True)
    item_kind: Mapped[str] = mapped_column(String(30))
    relative_path: Mapped[str] = mapped_column(String(4096))
    file_path: Mapped[str] = mapped_column(String(4096))
    resolved_path: Mapped[str | None] = mapped_column(String(4096))
    photo_id: Mapped[UUID | None] = mapped_column(Uuid)
    status: Mapped[str] = mapped_column(String(20), default="queued", index=True)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)


class ScanSourceCount(Base):
    __tablename__ = "scan_source_counts"
    __table_args__ = (UniqueConstraint("scan_id", "folder_path"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_id: Mapped[UUID] = mapped_column(ForeignKey("scans.id"), index=True)
    folder_path: Mapped[str] = mapped_column(String(4096))
    counts: Mapped[str] = mapped_column(Text, default="{}")
    counts_known: Mapped[bool] = mapped_column(Boolean, default=False)


class ScanPhotoContribution(Base):
    __tablename__ = "scan_photo_contributions"
    __table_args__ = (UniqueConstraint("scan_id", "photo_id"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_id: Mapped[UUID] = mapped_column(ForeignKey("scans.id"), index=True)
    photo_id: Mapped[UUID] = mapped_column(ForeignKey("photos.id"), index=True)
    relative_path: Mapped[str] = mapped_column(String(4096))
    counts: Mapped[str] = mapped_column(Text, default="{}")


class ScanExternalPath(Base):
    __tablename__ = "scan_external_paths"
    __table_args__ = (UniqueConstraint("scan_id", "relative_path"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_id: Mapped[UUID] = mapped_column(ForeignKey("scans.id"), index=True)
    relative_path: Mapped[str] = mapped_column(String(4096))


class UnsupportedFile(Base):
    __tablename__ = "unsupported_files"
    __table_args__ = (
        UniqueConstraint("location", "relative_path"),
        Index("ix_unsupported_files_location_extension", "location", "extension"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    location: Mapped[str] = mapped_column(String(20))
    relative_path: Mapped[str] = mapped_column(String(4096))
    extension: Mapped[str | None] = mapped_column(String(255))
    file_size: Mapped[int] = mapped_column(BigInteger)
    modified_ns: Mapped[int] = mapped_column(BigInteger)
    last_seen_scan_id: Mapped[UUID] = mapped_column(Uuid)


class PhotoFingerprint(Base):
    __tablename__ = "photo_fingerprints"

    photo_id: Mapped[UUID] = mapped_column(
        ForeignKey("photos.id", ondelete="CASCADE"), primary_key=True
    )
    file_size: Mapped[int] = mapped_column(BigInteger)
    modified_ns: Mapped[int] = mapped_column(BigInteger)
    sha256: Mapped[str] = mapped_column(String(64), index=True)
    visual_hash: Mapped[str | None] = mapped_column(String(135))
    visual_color_hash: Mapped[str | None] = mapped_column(String(48))
    visual_region_hashes: Mapped[str | None] = mapped_column(Text)
    storyboard_fingerprints: Mapped[str | None] = mapped_column(Text)


class PhotoVisualBucket(Base):
    __tablename__ = "photo_visual_buckets"
    __table_args__ = (
        Index(
            "ix_photo_visual_buckets_lookup",
            "band",
            "value",
            postgresql_include=["photo_id"],
        ),
    )

    photo_id: Mapped[UUID] = mapped_column(
        ForeignKey("photo_fingerprints.photo_id", ondelete="CASCADE"),
        primary_key=True,
    )
    band: Mapped[int] = mapped_column(Integer, primary_key=True)
    value: Mapped[int] = mapped_column(Integer, primary_key=True)


class PhotoVisualRegionBucket(Base):
    __tablename__ = "photo_visual_region_buckets"
    __table_args__ = (
        Index(
            "ix_photo_visual_region_buckets_lookup",
            "band",
            "value",
            postgresql_include=["photo_id", "region_index"],
        ),
    )

    photo_id: Mapped[UUID] = mapped_column(
        ForeignKey("photo_fingerprints.photo_id", ondelete="CASCADE"),
        primary_key=True,
    )
    region_index: Mapped[int] = mapped_column(SmallInteger, primary_key=True)
    band: Mapped[int] = mapped_column(Integer, primary_key=True)
    value: Mapped[int] = mapped_column(Integer, primary_key=True)


class InboxMatch(Base):
    __tablename__ = "inbox_matches"

    inbox_item_id: Mapped[UUID] = mapped_column(
        ForeignKey("inbox_items.id", ondelete="CASCADE"), primary_key=True
    )
    photo_id: Mapped[UUID] = mapped_column(
        ForeignKey("photos.id", ondelete="CASCADE"), primary_key=True
    )
    match_type: Mapped[str] = mapped_column(String(24), default="exact")
    distance: Mapped[int | None] = mapped_column(Integer)


class InboxScan(Base):
    __tablename__ = "inbox_scans"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    status: Mapped[str] = mapped_column(String(20), default="queued", index=True)
    total_items: Mapped[int] = mapped_column(Integer, default=0)
    exact_matches: Mapped[int] = mapped_column(Integer, default=0)
    possible_matches: Mapped[int] = mapped_column(Integer, default=0)
    unmatched: Mapped[int] = mapped_column(Integer, default=0)
    damaged: Mapped[int] = mapped_column(Integer, default=0)
    catalog_photos_total: Mapped[int] = mapped_column(Integer, default=0)
    catalog_photos_finished: Mapped[int] = mapped_column(Integer, default=0)
    items_total: Mapped[int] = mapped_column(Integer, default=0)
    items_finished: Mapped[int] = mapped_column(Integer, default=0)
    items_failed: Mapped[int] = mapped_column(Integer, default=0)
    traversal_complete: Mapped[bool] = mapped_column(Boolean, default=False)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class InboxItem(Base):
    __tablename__ = "inbox_items"
    __table_args__ = (UniqueConstraint("relative_path"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    scan_id: Mapped[UUID] = mapped_column(ForeignKey("inbox_scans.id"), index=True)
    relative_path: Mapped[str] = mapped_column(String(4096), index=True)
    file_name: Mapped[str] = mapped_column(String(1024))
    file_size: Mapped[int] = mapped_column(BigInteger, default=0)
    modified_ns: Mapped[int] = mapped_column(BigInteger, default=0)
    sha256: Mapped[str | None] = mapped_column(String(64), index=True)
    visual_hash: Mapped[str | None] = mapped_column(String(135))
    visual_color_hash: Mapped[str | None] = mapped_column(String(48))
    visual_region_hashes: Mapped[str | None] = mapped_column(Text)
    storyboard_fingerprints: Mapped[str | None] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(24), default="unmatched", index=True)
    error: Mapped[str | None] = mapped_column(Text)
    thumbnail_path: Mapped[str | None] = mapped_column(String(4096))
    is_video: Mapped[bool] = mapped_column(Boolean, default=False)
    video_duration_seconds: Mapped[float | None]
    video_codec: Mapped[str | None] = mapped_column(String(100))
    video_frame_count: Mapped[int] = mapped_column(Integer, default=0)
    captured_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=False))
    camera_make: Mapped[str | None] = mapped_column(String(255))
    camera_model: Mapped[str | None] = mapped_column(String(255))
    lens_model: Mapped[str | None] = mapped_column(String(255))
    width: Mapped[int | None] = mapped_column(Integer)
    height: Mapped[int | None] = mapped_column(Integer)
    latitude: Mapped[float | None] = mapped_column(Float)
    longitude: Mapped[float | None] = mapped_column(Float)


class InboxFileAction(Base):
    __tablename__ = "inbox_file_actions"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True, default=uuid4)
    inbox_item_id: Mapped[UUID] = mapped_column(ForeignKey("inbox_items.id"), index=True)
    relative_path: Mapped[str] = mapped_column(String(4096))
    trash_relative_path: Mapped[str | None] = mapped_column(String(4096))
    status: Mapped[str] = mapped_column(String(20), default="moving", index=True)
    error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now)
    restored_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
