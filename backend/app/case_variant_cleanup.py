import argparse
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.orm import Session

from app.catalog_removal import remove_photo_catalog_record
from app.models import (
    Photo,
    PhotoJob,
    Scan,
    ScanItem,
    Source,
    SyncSession,
    UnsupportedFile,
)

ACTIVE_SYNC_SESSION_STATES = (
    "seeding",
    "discovering",
    "conflicts",
    "ready",
    "applying_incoming",
    "applying_assets",
    "applying_outgoing",
)


class CaseVariantCleanupError(RuntimeError):
    pass


@dataclass(frozen=True)
class CleanupEntry:
    id: UUID
    relative_path: str


@dataclass(frozen=True)
class CaseVariantCleanupPlan:
    source_id: UUID
    source_root: str
    folder_name: str
    photos: tuple[CleanupEntry, ...]
    unsupported_files: tuple[CleanupEntry, ...]

    @property
    def relative_paths(self) -> list[str]:
        return sorted(
            entry.relative_path
            for entry in (*self.photos, *self.unsupported_files)
        )


def _validate_folder_name(folder_name: str) -> str:
    if (
        not folder_name
        or folder_name in {".", ".."}
        or "/" in folder_name
        or "\\" in folder_name
    ):
        raise CaseVariantCleanupError(
            "Target must be one top-level folder name without path separators."
        )
    return folder_name


def _folder_name_argument(value: str) -> str:
    try:
        return _validate_folder_name(value)
    except CaseVariantCleanupError as error:
        raise argparse.ArgumentTypeError(str(error)) from error


def _is_target_path(relative_path: str, folder_name: str) -> bool:
    path = PurePosixPath(relative_path)
    return (
        not path.is_absolute()
        and len(path.parts) > 1
        and path.parts[0] == folder_name
        and all(part not in {"", ".", ".."} for part in path.parts)
    )


def _relative_photo_path(file_path: str, source_root: str) -> str | None:
    try:
        relative = PurePosixPath(file_path).relative_to(PurePosixPath(source_root))
    except ValueError:
        return None
    return relative.as_posix()


def create_cleanup_plan(
    db: Session, source_root: Path, folder_name: str
) -> CaseVariantCleanupPlan:
    folder_name = _validate_folder_name(folder_name)
    resolved_root = str(source_root.resolve())
    source = db.scalar(select(Source).where(Source.root_path == resolved_root))
    if source is None:
        raise CaseVariantCleanupError(
            f"No Library catalog source is configured at {resolved_root}."
        )

    photos: list[CleanupEntry] = []
    for photo_id, file_path in db.execute(
        select(Photo.id, Photo.file_path).where(Photo.source_id == source.id)
    ):
        relative_path = _relative_photo_path(file_path, source.root_path)
        if relative_path is not None and _is_target_path(relative_path, folder_name):
            photos.append(CleanupEntry(photo_id, relative_path))
    photos.sort(key=lambda entry: entry.relative_path)

    unsupported_files: list[CleanupEntry] = []
    for file_id, relative_path in db.execute(
        select(UnsupportedFile.id, UnsupportedFile.relative_path).where(
            UnsupportedFile.location == "library"
        )
    ):
        if _is_target_path(relative_path, folder_name):
            unsupported_files.append(CleanupEntry(file_id, relative_path))
    unsupported_files.sort(key=lambda entry: entry.relative_path)
    return CaseVariantCleanupPlan(
        source_id=source.id,
        source_root=source.root_path,
        folder_name=folder_name,
        photos=tuple(photos),
        unsupported_files=tuple(unsupported_files),
    )


def _scan_overlaps_target(scan: Scan, folder_name: str) -> bool:
    scope = scan.scope_path
    if scope is None or scope in {"", "."}:
        return True
    return (
        scope == folder_name
        or scope.startswith(f"{folder_name}/")
        or folder_name.startswith(f"{scope}/")
    )


def active_work_issues(
    db: Session, plan: CaseVariantCleanupPlan
) -> tuple[str, ...]:
    issues: list[str] = []
    photo_ids = [entry.id for entry in plan.photos]
    if photo_ids and db.scalar(
        select(PhotoJob.id)
        .where(
            PhotoJob.photo_id.in_(photo_ids),
            PhotoJob.status.in_(("queued", "processing")),
        )
        .limit(1)
    ):
        issues.append("target photos have queued or processing photo jobs")

    active_scans = db.scalars(
        select(Scan).where(
            Scan.source_id == plan.source_id,
            Scan.status.in_(("queued", "scanning")),
        )
    ).all()
    if any(_scan_overlaps_target(scan, plan.folder_name) for scan in active_scans):
        issues.append(f"a Library scan overlaps {plan.folder_name}/")

    active_items = db.scalars(
        select(ScanItem.relative_path)
        .join(Scan, Scan.id == ScanItem.scan_id)
        .where(
            Scan.source_id == plan.source_id,
            Scan.status.in_(("queued", "scanning")),
            ScanItem.scan_type == "library",
            ScanItem.status.in_(("queued", "processing")),
        )
    )
    if any(_is_target_path(path, plan.folder_name) for path in active_items):
        issues.append(
            f"a queued or processing Library item is under {plan.folder_name}/"
        )

    if db.scalar(
        select(SyncSession.id)
        .where(SyncSession.state.in_(ACTIVE_SYNC_SESSION_STATES))
        .limit(1)
    ):
        issues.append("a peer sync session is active")
    return tuple(issues)


def apply_cleanup(
    db: Session,
    plan: CaseVariantCleanupPlan,
    preview_root: Path,
    video_frame_count: int,
) -> list[str]:
    current_plan = create_cleanup_plan(
        db, Path(plan.source_root), plan.folder_name
    )
    if current_plan != plan:
        raise CaseVariantCleanupError(
            "The matching catalog entries changed after the cleanup plan was created; "
            "run a new dry run."
        )
    issues = active_work_issues(db, plan)
    if issues:
        raise CaseVariantCleanupError(
            "Cleanup blocked: " + "; ".join(issues) + "."
        )

    db.info["catalog_sync_importing"] = True
    photo_ids = [entry.id for entry in plan.photos]
    if photo_ids:
        db.execute(
            update(ScanItem)
            .where(
                ScanItem.scan_type == "library",
                ScanItem.photo_id.in_(photo_ids),
            )
            .values(photo_id=None)
        )

    for entry in plan.photos:
        photo = db.get(Photo, entry.id)
        if photo is None:
            continue
        relative_path = _relative_photo_path(photo.file_path, plan.source_root)
        if (
            relative_path is None
            or relative_path != entry.relative_path
            or not _is_target_path(relative_path, plan.folder_name)
        ):
            raise CaseVariantCleanupError(
                f"Photo {photo.id} no longer matches the cleanup target."
            )
        remove_photo_catalog_record(
            db,
            photo,
            preview_root,
            video_frame_count,
            local_only=True,
            clear_scan_items=False,
        )

    for entry in plan.unsupported_files:
        unsupported = db.get(UnsupportedFile, entry.id)
        if unsupported is None:
            continue
        if (
            unsupported.location != "library"
            or unsupported.relative_path != entry.relative_path
            or not _is_target_path(unsupported.relative_path, plan.folder_name)
        ):
            raise CaseVariantCleanupError(
                f"Unsupported file {unsupported.id} no longer matches the cleanup target."
            )
        db.delete(unsupported)

    db.commit()
    return plan.relative_paths


def _print_plan(plan: CaseVariantCleanupPlan) -> None:
    print(f"Target folder (exact case): {plan.folder_name}/")
    print(
        "Local-only: originals and physical directories will remain unchanged; "
        "a later sync can re-import peer-held entries, and a later scan can "
        "re-catalog still-present uppercase directories."
    )
    print(f"Catalog photos: {len(plan.photos)}")
    for entry in plan.photos:
        print(f"  photo  {entry.relative_path}")
    print(f"Unsupported-file entries: {len(plan.unsupported_files)}")
    for entry in plan.unsupported_files:
        print(f"  other  {entry.relative_path}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Remove catalog-only entries under one exact top-level Library "
            "folder on this instance."
        )
    )
    parser.add_argument(
        "folder_name",
        type=_folder_name_argument,
        help="exact top-level Library folder name to target",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="apply the local-only cleanup; without this flag, only show a dry run",
    )
    args = parser.parse_args()

    from app.config import get_settings
    from app.db import SessionLocal
    from app.main import control_redis
    from app.source_inventory_cache import mark_source_inventory_stale
    from app.synchronization import install_sync_tracking
    from app.tasks import VIDEO_FRAME_COUNT

    install_sync_tracking()
    settings = get_settings()
    try:
        with SessionLocal() as db:
            plan = create_cleanup_plan(db, settings.photo_root, args.folder_name)
            _print_plan(plan)
            issues = active_work_issues(db, plan)
            if issues:
                print("Blocked: " + "; ".join(issues))
                return 2
            if not args.apply:
                print("Dry run only. Re-run with --apply to remove these catalog entries.")
                return 0

            removed_paths = apply_cleanup(
                db,
                plan,
                settings.preview_root,
                VIDEO_FRAME_COUNT,
            )
        if removed_paths:
            mark_source_inventory_stale(control_redis, removed_paths)
        print(
            f"Removed {len(plan.photos)} catalog photos and "
            f"{len(plan.unsupported_files)} unsupported-file entries locally. "
            "Originals and physical directories were not changed; no sync tombstones "
            "were created."
        )
        return 0
    except (CaseVariantCleanupError, OSError) as error:
        print(f"Cleanup failed: {error}")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
