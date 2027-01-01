from pathlib import Path
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.orm import Session

from app.models import (
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    PhotoVisualBucket,
    PhotoVisualRegionBucket,
    ScanItem,
)
from app.previews import library_preview_path, storyboard_preview_path
from app.synchronization import record_fingerprint_tombstone


def remove_photo_catalog_record(
    db: Session,
    photo: Photo,
    preview_root: Path,
    video_frame_count: int,
    *,
    local_only: bool = False,
    clear_scan_items: bool = True,
) -> None:
    preview_paths = {
        library_preview_path(preview_root, photo.id),
        *(
            storyboard_preview_path(preview_root, photo.id, frame_index)
            for frame_index in range(1, max(photo.video_frame_count, video_frame_count))
        ),
    }
    for preview_path in preview_paths:
        preview_path.unlink(missing_ok=True)

    if local_only:
        db.info["catalog_sync_importing"] = True

    matched_item_ids = list(
        db.scalars(
            select(InboxMatch.inbox_item_id).where(InboxMatch.photo_id == photo.id)
        ).all()
    )
    db.execute(delete(InboxMatch).where(InboxMatch.photo_id == photo.id))
    affected_scan_ids: set[UUID] = set()
    for inbox_item_id in matched_item_ids:
        inbox_item = db.get(InboxItem, inbox_item_id)
        if inbox_item is None:
            continue
        remaining_match_types = set(
            db.scalars(
                select(InboxMatch.match_type).where(
                    InboxMatch.inbox_item_id == inbox_item.id
                )
            ).all()
        )
        inbox_item.status = (
            "exact_duplicate"
            if "exact" in remaining_match_types
            else "possible_match"
            if remaining_match_types
            else "unmatched"
        )
        affected_scan_ids.add(inbox_item.scan_id)

    for inbox_scan_id in affected_scan_ids:
        status_counts = dict(
            db.execute(
                select(InboxItem.status, func.count())
                .where(InboxItem.scan_id == inbox_scan_id)
                .group_by(InboxItem.status)
            ).all()
        )
        inbox_scan = db.get(InboxScan, inbox_scan_id)
        if inbox_scan is not None:
            inbox_scan.total_items = sum(status_counts.values())
            inbox_scan.exact_matches = status_counts.get("exact_duplicate", 0)
            inbox_scan.possible_matches = status_counts.get("possible_match", 0)
            inbox_scan.unmatched = status_counts.get("unmatched", 0)
            inbox_scan.damaged = status_counts.get("damaged", 0)

    db.execute(delete(PhotoJob).where(PhotoJob.photo_id == photo.id))
    if clear_scan_items:
        db.execute(
            update(ScanItem)
            .where(
                ScanItem.scan_type == "library",
                ScanItem.photo_id == photo.id,
            )
            .values(photo_id=None)
        )
    db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo.id))
    db.execute(
        delete(PhotoVisualRegionBucket).where(
            PhotoVisualRegionBucket.photo_id == photo.id
        )
    )
    fingerprint = db.get(PhotoFingerprint, photo.id)
    if fingerprint is not None:
        if not local_only:
            record_fingerprint_tombstone(db, fingerprint)
        db.execute(
            delete(PhotoFingerprint).where(PhotoFingerprint.photo_id == photo.id)
        )
    db.delete(photo)
