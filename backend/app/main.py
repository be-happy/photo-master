from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta, timezone
import errno
import hashlib
import hmac
from heapq import merge as merge_sorted
from itertools import chain
import json
import logging
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import tempfile
from time import monotonic
from typing import Literal
from urllib.parse import urlencode
from uuid import UUID, uuid4

from fastapi import BackgroundTasks, Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import FileResponse, JSONResponse, Response
from redis import Redis
from sqlalchemy import and_, case, delete, func, literal, not_, or_, select, union_all, update

from app.catalog_removal import remove_photo_catalog_record
from app.config import SyncPeerConfig, get_settings
from app.db import SessionLocal, init_db
from app.errors import truncate_error_message
from app.exclusions import is_excluded
from app.models import (
    AppSetting,
    InboxFileAction,
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    Scan,
    ScanExclusion,
    ScanExternalPath,
    ScanItem,
    ScanPhotoContribution,
    ScanSourceCount,
    Source,
    SyncChange,
    SyncEntityState,
    SyncNode,
    SyncPeerLease,
    SyncPeerState,
    SyncSession,
    SyncSessionChange,
    SyncTrustedPeer,
    UnsupportedFile,
    utc_now,
)
from app.previews import (
    inbox_preview_path,
    inbox_storyboard_preview_path,
    library_preview_path,
    migrate_flat_previews,
    storyboard_preview_path,
)
from app.source_inventory_cache import (
    LIBRARY_STALE_MARKER,
    clear_source_inventory_stale_folders,
    claim_source_inventory_refresh,
    finish_source_inventory_refresh,
    get_source_inventory_summary,
    get_source_inventory_refresh_state,
    get_source_inventory_stale_folders,
    mark_source_inventory_stale,
    source_inventory_generation,
    set_source_inventory_summary,
)
from app.schemas import (
    DamagedTrashFileResult,
    DamagedTrashResult,
    ExclusionPatternSettings,
    ExclusionPatterns,
    InboxExactTrashFailure,
    InboxExactTrashRequest,
    InboxExactTrashResult,
    InboxItemResult,
    InboxMatchRetryBatchResult,
    InboxMatchRetryResult,
    InboxResult,
    InboxScanResult,
    FolderScanRequest,
    LibraryReport,
    LibrarySourceCounts,
    LibrarySourceFile,
    LibrarySourceFolder,
    LibrarySourceInventory,
    OrphanedPhotoJob,
    OrphanedPhotoJobPage,
    PhotoJobRecoveryRequest,
    PhotoJobRecoveryResult,
    PhotoRemovalResult,
    PhotoResult,
    PreviewIssue,
    PreviewIssueReport,
    PreviewRetryResult,
    RecentJob,
    RecentInboxTask,
    ReportBucket,
    ScanResult,
    SyncApplyRequest,
    SyncChangeBatch,
    SyncConflict,
    SyncConflictEntry,
    SyncConflictPage,
    SyncPreviewArchiveRequest,
    SyncPreviewProgress,
    SyncPreviewRequest,
    SyncManifestEntry,
    SyncManifestPage,
    SyncManifestRequest,
    SyncBaselineCommitRequest,
    SyncStateApplyBatch,
    SyncStateLookupRequest,
    SyncStateLookupResponse,
    SyncStateSnapshot,
    SyncVersionMerge,
    SyncPeerLeaseRequest,
    SyncPeerTrustRequest,
    SyncResolutionBatch,
    SyncResolvedState,
    TrashInventory,
    TrashItemResult,
    UnsupportedFileInventory,
    UnsupportedFileBucket,
    UnsupportedFileEntry,
    VideoFingerprintReprocessResult,
    VisualMatchResult,
    WorkerInfo,
    WorkerQueueClearRequest,
    WorkerQueueClearResult,
    WorkerQueueCapacityRequest,
    WorkerQueueInventory,
    WorkerQueueInfo,
    WorkerState,
    WorkerTaskInfo,
)
from app.tasks import (
    MATCHING_QUEUE,
    TRAVERSAL_QUEUE,
    WORKER_QUEUES,
    WORKER_QUEUE,
    VIDEO_QUEUE,
    DEFAULT_WORKER_CAPACITIES,
    WORKER_CAPACITIES_KEY,
    _broker_queue_depth,
    celery_app,
    enqueue_photo_job,
    process_photo,
    process_inbox_match,
    INBOX_MATCH_PRIORITY,
    _finish_scan_item,
    scan_inbox,
    scan_library,
    VIDEO_FRAME_COUNT,
    video_storyboard_fingerprints_current,
    migrate_misrouted_matching_tasks,
    migrate_legacy_matching_tasks,
    remove_legacy_matching_queue_binding,
    worker_queues_for_hostname,
)
from app.synchronization import (
    append_imported_change,
    append_resolved_change,
    apply_preview_archive,
    apply_domain_change,
    build_preview_archive,
    change_from_dict,
    change_to_dict,
    compare_versions,
    content_digest,
    current_change,
    entity_key_digest,
    merge_version_vectors,
    node_identity,
    read_change_page,
    remote_request,
    remote_request_bytes,
    seed_catalog_batch,
    SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
    SYNC_JSON_RESPONSE_LIMIT,
)
from app.processing import VIDEO_EXTENSIONS

settings = get_settings()
logger = logging.getLogger(__name__)
control_redis = Redis.from_url(settings.control_redis_url, decode_responses=True)
VIDEO_FINGERPRINT_REPROCESS_SETTING = "video_storyboard_fingerprint_reprocess_v2"


@asynccontextmanager
async def lifespan(_: FastAPI):
    if settings.api_role == "standard":
        init_db()
        migrate_flat_previews(SessionLocal, settings.preview_root)
    yield


app = FastAPI(title="Photo Master API", lifespan=lifespan)


@app.middleware("http")
async def enforce_api_role(request: Request, call_next):
    is_sync_path = request.url.path == "/api/sync" or request.url.path.startswith(
        "/api/sync/"
    )
    if settings.api_role == "sync":
        allowed = is_sync_path or request.url.path == "/api/health"
    else:
        allowed = not is_sync_path
    if not allowed:
        return JSONResponse(status_code=404, content={"detail": "Not found"})
    return await call_next(request)


EXCLUSION_SETTING_KEY = "scan_exclusion_patterns"
DEFAULT_EXCLUSION_PATTERNS = [".git"]
TRAVERSAL_QUEUE_CLEARED_ERROR = (
    "Traversal was interrupted because its queued task was cleared."
)
WORKER_STATUS_QUEUE_ORDER = (
    (TRAVERSAL_QUEUE, "traversal"),
    (WORKER_QUEUE, "processing"),
    (MATCHING_QUEUE, "matching"),
    (VIDEO_QUEUE, "video"),
)
EMPTY_SCAN_UNAVAILABLE_ERROR = (
    "No supported photos were found. The source may be unavailable; "
    "catalog entries were left unchanged."
)


def _get_exclusion_patterns(db) -> list[str]:
    setting = db.get(AppSetting, EXCLUSION_SETTING_KEY)
    if setting is None:
        return DEFAULT_EXCLUSION_PATTERNS.copy()
    return setting.value.splitlines() if setting.value else []


def _scan_exclusion_patterns(db, scan_type: str, scan_id: UUID) -> list[str]:
    snapshot = db.scalar(
        select(ScanExclusion).where(
            ScanExclusion.scan_type == scan_type,
            ScanExclusion.scan_id == scan_id,
        )
    )
    return snapshot.patterns.splitlines() if snapshot and snapshot.patterns else []


def _queued_library_scan_key(scan_id: UUID) -> str:
    return f"scans:queued:library:{scan_id}"


def _library_scan_task(scan_id: UUID) -> dict[str, str]:
    scan_id_text = str(scan_id)
    active_photo_job_ids: list[UUID] = []
    for key in control_redis.scan_iter("workers:active:*"):
        task = control_redis.hgetall(key)
        if (
            task.get("task_name")
            in {"app.scan_library", "app.process_library_item"}
            and task.get("scan_id") == scan_id_text
        ):
            return {"task_state": "active", **task}
        if task.get("task_name") == "app.process_photo" and task.get("task_id"):
            try:
                active_photo_job_ids.append(UUID(task["task_id"]))
            except ValueError:
                continue
    if active_photo_job_ids:
        with SessionLocal() as db:
            active_scan = db.scalar(
                select(PhotoJob.scan_id)
                .where(
                    PhotoJob.id.in_(active_photo_job_ids),
                    PhotoJob.scan_id == scan_id,
                )
                .limit(1)
            )
        if active_scan is not None:
            return {"task_state": "active", "task_name": "app.process_photo"}
    with SessionLocal() as db:
        pending_item = db.scalar(
            select(ScanItem.id)
            .where(
                ScanItem.scan_type == "library",
                ScanItem.scan_id == scan_id,
                ScanItem.status.in_(("queued", "processing")),
            )
            .limit(1)
        )
        pending_photo_job = db.scalar(
            select(PhotoJob.id)
            .where(
                PhotoJob.scan_id == scan_id,
                PhotoJob.status.in_(("queued", "processing")),
            )
            .limit(1)
        )
        scan = db.get(Scan, scan_id)
    if pending_item is not None or pending_photo_job is not None:
        if scan is not None:
            age_start = scan.created_at
            if age_start.tzinfo is None:
                age_start = age_start.replace(tzinfo=timezone.utc)
            if utc_now() - age_start >= timedelta(minutes=15):
                return {"task_state": "stale_queue"}
        return {"task_state": "queued"}
    queued_at = control_redis.get(_queued_library_scan_key(scan_id))
    if queued_at:
        try:
            queued_time = datetime.fromtimestamp(int(queued_at), timezone.utc)
        except (ValueError, OverflowError):
            return {"task_state": "queued"}
        if utc_now() - queued_time < timedelta(minutes=15):
            return {"task_state": "queued"}
    if scan is not None and scan.status in {"queued", "scanning"}:
        age_start = scan.created_at
        if age_start.tzinfo is None:
            age_start = age_start.replace(tzinfo=timezone.utc)
        if utc_now() - age_start >= timedelta(minutes=15):
            try:
                celery_state = celery_app.AsyncResult(scan_id_text).state
            except Exception:
                logger.exception("Could not inspect Celery state for Library scan %s", scan_id)
            else:
                if celery_state == "RETRY":
                    return {"task_state": "queued"}
    if queued_at:
        if queued_time and utc_now() - queued_time >= timedelta(minutes=15):
            return {"task_state": "stale_queue"}
        return {"task_state": "queued"}
    return {}


def _live_worker_hostnames() -> set[str]:
    now = utc_now()
    hosts = set()
    for key in control_redis.scan_iter("workers:heartbeat:*"):
        heartbeat = control_redis.hgetall(key)
        value = heartbeat.get("heartbeat_at")
        if not value:
            continue
        try:
            heartbeat_at = datetime.fromisoformat(value)
        except ValueError:
            continue
        if heartbeat_at.tzinfo is None:
            heartbeat_at = heartbeat_at.replace(tzinfo=timezone.utc)
        if now - heartbeat_at <= timedelta(seconds=30):
            hosts.add(key.rsplit(":", 1)[-1])
    return hosts


def _inbox_scan_task(db, scan: InboxScan) -> dict[str, str]:
    scan_id_text = str(scan.id)
    live_hosts = _live_worker_hostnames()
    for key in control_redis.scan_iter("workers:active:*"):
        parts = key.split(":")
        hostname = parts[2] if len(parts) > 2 else ""
        if hostname not in live_hosts:
            continue
        task = control_redis.hgetall(key)
        if (
            task.get("task_name")
            in {
                "app.scan_inbox",
                "app.process_inbox_item",
                "app.process_inbox_match",
            }
            and task.get("scan_id") == scan_id_text
        ):
            return {"task_state": "active", **task}

    pending_item = db.scalar(
        select(ScanItem.id)
        .where(
            ScanItem.scan_type == "inbox",
            ScanItem.scan_id == scan.id,
            ScanItem.status.in_(("queued", "processing")),
        )
        .limit(1)
    )
    age_start = scan.created_at
    if age_start.tzinfo is None:
        age_start = age_start.replace(tzinfo=timezone.utc)
    is_stale = utc_now() - age_start >= timedelta(minutes=15)
    if pending_item is not None:
        return {"task_state": "stale_queue" if is_stale else "queued"}
    if is_stale and scan.status in {"queued", "scanning"}:
        return {"task_state": "stale_queue"}
    if scan.status in {"queued", "scanning"}:
        return {"task_state": "not_reported"}
    return {}


def _inbox_scan_result(db, scan: InboxScan) -> InboxScanResult:
    matching_items = db.scalar(
        select(func.count())
        .select_from(InboxItem)
        .where(InboxItem.scan_id == scan.id, InboxItem.status == "matching")
    ) or 0
    if scan.status not in {"queued", "scanning"}:
        queue_cleared_recovery = (
            scan.status == "failed"
            and scan.error == TRAVERSAL_QUEUE_CLEARED_ERROR
            and not _inbox_scan_task(db, scan)
        )
        return InboxScanResult.model_validate(scan, from_attributes=True).model_copy(
            update={
                "error": truncate_error_message(scan.error),
                "matching_items": matching_items,
                "recovery_available": queue_cleared_recovery,
            }
        )
    task = _inbox_scan_task(db, scan)
    age_start = scan.created_at
    if age_start.tzinfo is None:
        age_start = age_start.replace(tzinfo=timezone.utc)
    task_state = task.get("task_state")
    recovery_available = (
        scan.status in {"queued", "scanning"}
        and task_state in {"not_reported", "stale_queue"}
        and (
            utc_now() - age_start >= timedelta(minutes=15)
            or (
                scan.error == TRAVERSAL_QUEUE_CLEARED_ERROR
                and task_state == "not_reported"
            )
        )
    )
    return InboxScanResult.model_validate(scan, from_attributes=True).model_copy(
        update={
            "task_state": task_state,
            "active_stage": task.get("stage"),
            "current_path": task.get("current_path") or None,
            "error": truncate_error_message(scan.error),
            "recovery_available": recovery_available,
            "matching_items": matching_items,
        }
    )


def _live_photo_task_ids() -> set[str]:
    task_ids: set[str] = set()
    live_hosts = _live_worker_hostnames()
    for hostname in live_hosts:
        keys = {f"workers:active:{hostname}"}
        for state in ("active", "reserved"):
            keys.update(control_redis.scan_iter(f"workers:{state}:{hostname}:*"))
        for key in keys:
            task = control_redis.hgetall(key)
            if task.get("task_name") == "app.process_photo" and task.get("task_id"):
                task_ids.add(task["task_id"])
    return task_ids


def _scan_result(scan: Scan, *, message: str | None = None) -> ScanResult:
    task = _library_scan_task(scan.id)
    task_state = task.get("task_state")
    age_start = scan.created_at
    if age_start.tzinfo is None:
        age_start = age_start.replace(tzinfo=timezone.utc)
    queue_cleared_recovery = (
        scan.error == TRAVERSAL_QUEUE_CLEARED_ERROR
        and scan.status == "failed"
        and task_state is None
    )
    recovery_available = queue_cleared_recovery or (
        scan.status in {"queued", "scanning"}
        and task_state in {None, "stale_queue"}
        and utc_now() - age_start >= timedelta(minutes=15)
    )
    return ScanResult.model_validate(scan, from_attributes=True).model_copy(
        update={
            "task_state": task_state or (
                "not_reported" if scan.status in {"queued", "scanning"} else None
            ),
            "active_stage": task.get("stage"),
            "current_path": task.get("current_path") or None,
            "error": (
                EMPTY_SCAN_UNAVAILABLE_ERROR
                if scan.status == "confirm_empty"
                else truncate_error_message(scan.error)
            ),
            "library_files_discovered": _integer_telemetry(
                task.get("library_files_discovered")
            ),
            "library_jobs_queued": _integer_telemetry(
                task.get("library_jobs_queued")
            ),
            "recovery_available": recovery_available,
            "message": message,
        }
    )


def _integer_telemetry(value: str | None) -> int | None:
    return int(value) if value and value.isdecimal() else None


def _enqueue_library_scan(db, scope_path: str | None = None) -> Scan:
    root = str(settings.photo_root.resolve())
    source = db.scalar(select(Source).where(Source.root_path == root))
    if source is None:
        source = Source(root_path=root)
        db.add(source)
        db.flush()
    scan = Scan(source_id=source.id, status="queued", scope_path=scope_path)
    db.add(scan)
    db.flush()
    patterns = _get_exclusion_patterns(db)
    db.add(
        ScanExclusion(
            scan_type="library",
            scan_id=scan.id,
            patterns="\n".join(patterns),
        )
    )
    db.commit()
    db.refresh(scan)
    queue_key = _queued_library_scan_key(scan.id)
    try:
        control_redis.set(
            queue_key,
            str(int(utc_now().timestamp())),
            ex=24 * 60 * 60,
        )
        scan_library.apply_async(
            args=[str(scan.id), str(source.id)],
            task_id=str(scan.id),
        )
    except Exception as error:
        try:
            control_redis.delete(queue_key)
        except Exception as cleanup_error:
            error.add_note(f"Could not clear queued scan marker: {cleanup_error}")
        scan.status = "failed"
        scan.error = f"Could not enqueue scan: {error}"
        scan.finished_at = utc_now()
        db.commit()
        raise HTTPException(status_code=503, detail=scan.error) from error
    return scan


def _normalized_library_folder(folder: str) -> str:
    if "\\" in folder or folder.startswith("/"):
        raise HTTPException(status_code=422, detail="Folder must be a relative Library path")
    if any(part in {".", ".."} for part in folder.split("/")):
        raise HTTPException(status_code=422, detail="Folder path cannot contain dot segments")
    parts = PurePosixPath(folder).parts
    return PurePosixPath(*parts).as_posix() if parts else ""


def _path_is_in_library_scope(relative_path: str, scope_path: str | None) -> bool:
    if scope_path is None:
        return True
    return relative_path == scope_path or relative_path.startswith(f"{scope_path}/")


def _library_folder_is_accessible(root: Path, folder: str) -> bool:
    path = root.joinpath(*PurePosixPath(folder).parts) if folder else root
    try:
        resolved = path.resolve(strict=True)
        allowed_roots = (root.resolve(),) + tuple(
            Path(configured_root).resolve()
            for configured_root in (
                settings.photo_library_symlink_root,
                settings.photo_library_symlink_root_2,
            )
            if configured_root
        )
        if not any(
            resolved == allowed or allowed in resolved.parents
            for allowed in allowed_roots
        ) or not resolved.is_dir():
            return False
        with os.scandir(resolved):
            pass
    except OSError:
        return False
    return True


def _validate_library_folder(folder: str) -> tuple[str, Path]:
    normalized = _normalized_library_folder(folder)
    root = settings.photo_root.resolve()
    path = root.joinpath(*PurePosixPath(normalized).parts) if normalized else root
    try:
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise HTTPException(status_code=409, detail=f"Library folder is unavailable: {error}") from error
    allowed_roots = (root,) + tuple(
        Path(configured_root).resolve()
        for configured_root in (
            settings.photo_library_symlink_root,
            settings.photo_library_symlink_root_2,
        )
        if configured_root
    )
    if not any(resolved == allowed or allowed in resolved.parents for allowed in allowed_roots):
        raise HTTPException(status_code=422, detail="Folder resolves outside configured Library roots")
    if not resolved.is_dir():
        raise HTTPException(status_code=422, detail="Folder is not a directory")
    return normalized, path


def _relative_catalog_path(file_path: str, root: Path) -> str | None:
    try:
        return Path(file_path).relative_to(root).as_posix()
    except ValueError:
        return None


def _relative_path_parts(relative_path: str) -> tuple[str, ...]:
    path = PurePosixPath(relative_path)
    if (
        not relative_path
        or "\\" in relative_path
        or path.is_absolute()
        or path.as_posix() != relative_path
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        raise ValueError("Invalid inbox relative path")
    return path.parts


def _move_roots() -> tuple[Path, Path]:
    inbox_root = settings.inbox_root.resolve(strict=True)
    if not inbox_root.is_dir():
        raise ValueError("Inbox folder is unavailable")
    settings.trash_root.mkdir(parents=True, exist_ok=True)
    trash_root = settings.trash_root.resolve(strict=True)
    if not trash_root.is_dir():
        raise ValueError("Trash folder is unavailable")
    if (
        inbox_root == trash_root
        or inbox_root in trash_root.parents
        or trash_root in inbox_root.parents
    ):
        raise ValueError("Inbox and trash folders must be separate")
    return inbox_root, trash_root


def _safe_file_path(root: Path, relative_path: str, *, create_parents: bool) -> Path:
    parts = _relative_path_parts(relative_path)
    parent = root
    for part in parts[:-1]:
        parent = parent / part
        try:
            parent_stat = parent.lstat()
        except FileNotFoundError:
            if not create_parents:
                raise FileNotFoundError("The file's parent folder no longer exists") from None
            parent.mkdir()
            parent_stat = parent.lstat()
        if stat.S_ISLNK(parent_stat.st_mode):
            raise ValueError("Refusing to move files through a symbolic link")
        if not stat.S_ISDIR(parent_stat.st_mode):
            if not create_parents:
                raise FileNotFoundError(
                    "The file's parent path is not a directory"
                ) from None
            raise ValueError("A path component is not a directory")
        if parent.resolve(strict=True) != parent:
            raise ValueError("Refusing to move files through a symbolic link")
    return parent / parts[-1]


def _resolve_directory(root: Path, label: str) -> Path:
    try:
        resolved = root.resolve(strict=True)
        if not stat.S_ISDIR(resolved.stat().st_mode):
            raise NotADirectoryError(f"{label} folder is unavailable: {resolved}")
        return resolved
    except OSError as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not inspect {label} folder: {error}",
        ) from error


def _regular_file_exists(root: Path, relative_path: str, label: str) -> bool:
    try:
        path = _safe_file_path(root, relative_path, create_parents=False)
        return stat.S_ISREG(path.lstat().st_mode)
    except FileNotFoundError:
        return False
    except (OSError, ValueError) as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not inspect {label} file {relative_path}: {error}",
        ) from error


def _reconcile_inbox_items(db) -> None:
    inbox_root = _resolve_directory(settings.inbox_root, "Inbox")
    items = db.execute(select(InboxItem.id, InboxItem.relative_path))
    stale_ids = [
        item_id
        for item_id, relative_path in items
        if not _regular_file_exists(inbox_root, relative_path, "Inbox")
    ]
    if not stale_ids:
        return

    protected_ids = set(
        db.scalars(
            select(InboxFileAction.inbox_item_id).where(
                InboxFileAction.inbox_item_id.in_(stale_ids),
                InboxFileAction.status.in_(("moving", "trashed", "restoring")),
            )
        ).all()
    )
    removed_ids = set(stale_ids) - protected_ids
    if not removed_ids:
        return
    db.execute(delete(InboxMatch).where(InboxMatch.inbox_item_id.in_(removed_ids)))
    db.execute(
        delete(InboxFileAction).where(
            InboxFileAction.inbox_item_id.in_(removed_ids)
        )
    )
    db.execute(delete(InboxItem).where(InboxItem.id.in_(removed_ids)))
    db.commit()


def _move_file_no_overwrite(source: Path, destination: Path) -> None:
    source_stat = source.stat()
    destination_created = False
    try:
        try:
            os.link(source, destination, follow_symlinks=False)
            destination_created = True
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            descriptor, temporary_name = tempfile.mkstemp(
                prefix=".photo-master-move-",
                dir=destination.parent,
            )
            temporary = Path(temporary_name)
            try:
                with os.fdopen(descriptor, "wb") as target, source.open("rb") as original:
                    shutil.copyfileobj(original, target)
                    target.flush()
                    os.fsync(target.fileno())
                shutil.copystat(source, temporary, follow_symlinks=False)
                os.link(temporary, destination, follow_symlinks=False)
                destination_created = True
            finally:
                temporary.unlink(missing_ok=True)

        current_stat = source.stat()
        if (current_stat.st_size, current_stat.st_mtime_ns) != (
            source_stat.st_size,
            source_stat.st_mtime_ns,
        ):
            raise OSError("File changed while it was being moved")
        source.unlink()
    except Exception:
        if destination_created:
            destination.unlink(missing_ok=True)
        raise


def _trash_result(action: InboxFileAction, item: InboxItem) -> TrashItemResult:
    return TrashItemResult(
        action_id=action.id,
        inbox_item_id=item.id,
        relative_path=action.relative_path,
        trash_relative_path=action.trash_relative_path or action.relative_path,
        file_name=item.file_name,
        file_size=item.file_size,
        error=truncate_error_message(action.error),
        created_at=action.created_at,
    )


def _trash_relative_path(action: InboxFileAction) -> str:
    return action.trash_relative_path or action.relative_path


def _trash_contains_files(trash_root: Path) -> bool:
    pending_directories = [trash_root]
    while pending_directories:
        directory = pending_directories.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    if entry.is_dir(follow_symlinks=False):
                        pending_directories.append(Path(entry.path))
                    elif entry.name != ".DS_Store":
                        return True
        except OSError as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not inspect Trash folder: {error}",
            ) from error
    return False


def _archive_trash_contents(trash_root: Path) -> Path | None:
    try:
        with os.scandir(trash_root) as entries:
            contents = [
                entry
                for entry in entries
                if not entry.name.startswith("trash-")
            ]
    except OSError as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not inspect Trash folder: {error}",
        ) from error
    if not contents:
        return None

    archive_name = "trash-" + utc_now().strftime("%Y%m%d-%H%M%S")
    archive_path = trash_root / archive_name
    index = 2
    while archive_path.exists() or archive_path.is_symlink():
        archive_path = trash_root / f"{archive_name}-{index}"
        index += 1

    try:
        archive_path.mkdir(parents=True, exist_ok=False)
        for entry in contents:
            shutil.move(str(Path(entry.path)), str(archive_path / entry.name))
    except OSError as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not archive Trash folder: {error}",
        ) from error
    return archive_path


def _cleanup_empty_trash_records(db, trash_root: Path) -> bool:
    if _trash_contains_files(trash_root):
        return False
    active_action = db.scalar(
        select(InboxFileAction.id)
        .where(InboxFileAction.status.in_(("moving", "restoring")))
        .limit(1)
    )
    if active_action is not None:
        return False

    stale_rows = db.execute(
        select(InboxFileAction.inbox_item_id).where(
            InboxFileAction.status.in_(("trashed", "removed"))
        )
    ).all()
    if not stale_rows:
        return True

    item_ids = list(dict.fromkeys(item_id for (item_id,) in stale_rows))
    for item_id in item_ids:
        for frame_index in range(3):
            preview_path = inbox_storyboard_preview_path(
                settings.preview_root, item_id, frame_index
            )
            try:
                preview_path.unlink(missing_ok=True)
            except OSError as error:
                raise HTTPException(
                    status_code=503,
                    detail=f"Could not clear stale Inbox preview: {error}",
                ) from error
    db.execute(delete(InboxMatch).where(InboxMatch.inbox_item_id.in_(item_ids)))
    db.execute(
        delete(InboxFileAction).where(InboxFileAction.inbox_item_id.in_(item_ids))
    )
    db.execute(delete(InboxItem).where(InboxItem.id.in_(item_ids)))
    db.commit()
    return True


def _remove_stale_trash_action(db, action: InboxFileAction) -> None:
    db.delete(action)
    db.commit()


def _move_inbox_item_file(
    db, item: InboxItem, *, trash_relative_path: str
) -> InboxFileAction:
    latest_action = db.scalar(
        select(InboxFileAction)
        .where(InboxFileAction.inbox_item_id == item.id)
        .order_by(InboxFileAction.created_at.desc())
        .limit(1)
    )
    if latest_action and latest_action.status in {"moving", "trashed", "restoring"}:
        raise HTTPException(status_code=409, detail="This inbox file is already in trash")
    try:
        inbox_root, trash_root = _move_roots()
        source = _safe_file_path(inbox_root, item.relative_path, create_parents=False)
        if source.is_symlink() or not stat.S_ISREG(source.lstat().st_mode):
            raise ValueError("Only regular inbox files can be moved")
        if (source.stat().st_size, source.stat().st_mtime_ns) != (
            item.file_size,
            item.modified_ns,
        ):
            raise FileNotFoundError("The inbox file changed after it was scanned")
        destination = _safe_file_path(
            trash_root, trash_relative_path, create_parents=True
        )
        if destination.exists() or destination.is_symlink():
            raise FileExistsError("A file already exists at the corresponding trash path")
    except FileExistsError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except FileNotFoundError as error:
        raise HTTPException(status_code=409, detail=str(error)) from error
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error
    except OSError as error:
        raise HTTPException(
            status_code=500,
            detail=f"Could not access inbox or trash: {error}",
        ) from error

    action = InboxFileAction(
        inbox_item_id=item.id,
        relative_path=item.relative_path,
        trash_relative_path=trash_relative_path,
        status="moving",
    )
    db.add(action)
    db.commit()
    db.refresh(action)
    try:
        _move_file_no_overwrite(source, destination)
    except (OSError, ValueError) as error:
        action.status = "failed"
        action.error = str(error)
        db.commit()
        if isinstance(error, FileExistsError):
            raise HTTPException(status_code=409, detail=str(error)) from error
        if isinstance(error, FileNotFoundError):
            raise HTTPException(status_code=409, detail=str(error)) from error
        raise HTTPException(
            status_code=500,
            detail=f"Could not move inbox file to trash: {error}",
        ) from error
    action.status = "trashed"
    action.error = None
    db.commit()
    return action


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


def _configured_peer(peer_id: str) -> SyncPeerConfig:
    for peer in settings.sync_peers:
        if peer.id == peer_id:
            return peer
    raise HTTPException(status_code=404, detail="Sync peer is not configured")


def _sync_peer_display_name(peer_id: str | None) -> str | None:
    if peer_id is None:
        return None
    return next(
        (peer.name for peer in settings.sync_peers if peer.id == peer_id),
        peer_id,
    )


def _sync_peer_for_session(db, sync_session: SyncSession) -> SyncPeerConfig:
    for peer in settings.sync_peers:
        trusted_node_id = _trusted_peer_node_id(db, peer)
        if trusted_node_id == sync_session.peer_node_id:
            return peer
    raise HTTPException(
        status_code=409,
        detail="The sync peer is no longer configured or trusted.",
    )


def _apply_synced_domain_change(
    db, change: dict, peer_id: str | None, affected_photo_paths: set[str]
) -> None:
    apply_domain_change(db, change, peer_id)
    if change["entity_type"] == "photo":
        affected_photo_paths.add(change["entity_key"][len("photo:") :])


def _change_sync_session_lease(
    session_id: UUID, action: Literal["renew", "release"]
) -> dict:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if action == "renew" and sync_session.state in {
            "complete",
            "cancelled",
            "stale",
        }:
            raise HTTPException(
                status_code=409, detail="This sync session is no longer active."
            )
        peer = _sync_peer_for_session(db, sync_session)
        local_node_id, _ = node_identity(db)
        db.commit()
        try:
            return _coordinate_peer_lease(
                db,
                peer,
                sync_session.peer_node_id,
                local_node_id,
                sync_session.id,
                action,
            )
        except (RuntimeError, ValueError) as error:
            raise HTTPException(
                status_code=502, detail=f"Could not {action} sync lease: {error}"
            ) from error


def _require_sync_session_lease(session_id: UUID) -> None:
    result = _change_sync_session_lease(session_id, "renew")
    if not result["acquired"]:
        raise HTTPException(
            status_code=409,
            detail="The sync lease expired or was acquired by another session.",
        )


def _peer_for_token(token: str) -> SyncPeerConfig:
    for peer in settings.sync_peers:
        if hmac.compare_digest(token, peer.token.get_secret_value()):
            return peer
    raise HTTPException(status_code=401, detail="Invalid sync credentials")


def _trusted_peer_node_id(db, peer: SyncPeerConfig) -> UUID | None:
    trusted = db.get(SyncTrustedPeer, peer.id)
    if trusted is None or trusted.remote_url != peer.origin:
        return None
    return trusted.node_id


def _require_sync_control_token(
    authorization: str | None = Header(default=None),
) -> str:
    if settings.sync_control_token is None:
        raise HTTPException(
            status_code=503,
            detail="Local sync controls are disabled; configure SYNC_CONTROL_TOKEN.",
        )
    scheme, _, supplied = (authorization or "").partition(" ")
    expected = settings.sync_control_token.get_secret_value()
    if scheme.lower() != "bearer" or not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="Invalid local sync controls token")
    return supplied


def _require_sync_token(
    request: Request,
    authorization: str | None = Header(default=None),
    requester_node_id: UUID | None = Header(default=None, alias="X-Sync-Node-ID"),
) -> str:
    if not settings.sync_peers:
        raise HTTPException(
            status_code=503,
            detail="Catalog sync is disabled; configure SYNC_PEERS.",
        )
    scheme, _, supplied = (authorization or "").partition(" ")
    if scheme.lower() != "bearer":
        raise HTTPException(status_code=401, detail="Invalid sync credentials")
    peer = _peer_for_token(supplied)
    if request.url.path in {"/api/sync/identity", "/api/sync/peer-trust"}:
        return supplied
    if requester_node_id is None:
        raise HTTPException(status_code=401, detail="Missing sync peer identity")
    with SessionLocal() as db:
        trusted_node_id = _trusted_peer_node_id(db, peer)
    if trusted_node_id is None:
        raise HTTPException(status_code=403, detail="Sync peer has not been trusted")
    if requester_node_id != trusted_node_id:
        raise HTTPException(status_code=403, detail="Sync peer identity does not match")
    return supplied


def _trust_sync_peer(
    db, peer: SyncPeerConfig, node_id: UUID, *, allow_identity_change: bool
) -> None:
    existing = db.get(SyncTrustedPeer, peer.id)
    if existing is not None:
        if existing.node_id != node_id and not allow_identity_change:
            raise HTTPException(
                status_code=409,
                detail="Peer identity changed; confirm trust from the Sync page.",
            )
        if existing.node_id == node_id and existing.remote_url == peer.origin:
            return
    duplicate = db.scalar(
        select(SyncTrustedPeer).where(
            SyncTrustedPeer.node_id == node_id,
            SyncTrustedPeer.peer_id != peer.id,
        )
    )
    if duplicate is not None:
        raise HTTPException(
            status_code=409,
            detail="This installation is already configured under another peer.",
        )
    if existing is None:
        db.add(
            SyncTrustedPeer(
                peer_id=peer.id,
                remote_url=peer.origin,
                node_id=node_id,
            )
        )
    else:
        existing.remote_url = peer.origin
        existing.node_id = node_id
        existing.trusted_at = utc_now()


_SYNC_PEER_LEASE_SECONDS = 90


def _claim_local_peer_lease(
    db, peer_node_id: UUID, owner_node_id: UUID, session_id: UUID
) -> bool:
    now = utc_now()
    lease_until = now + timedelta(seconds=_SYNC_PEER_LEASE_SECONDS)
    if db.bind.dialect.name == "postgresql":
        from sqlalchemy.dialects.postgresql import insert
    elif db.bind.dialect.name == "sqlite":
        from sqlalchemy.dialects.sqlite import insert
    else:
        raise RuntimeError("Sync peer leases require PostgreSQL or SQLite")
    statement = insert(SyncPeerLease).values(
        peer_node_id=peer_node_id,
        owner_node_id=owner_node_id,
        session_id=session_id,
        lease_until=lease_until,
    )
    statement = statement.on_conflict_do_update(
        index_elements=[SyncPeerLease.peer_node_id],
        set_={
            "owner_node_id": owner_node_id,
            "session_id": session_id,
            "lease_until": lease_until,
        },
        where=or_(
            SyncPeerLease.lease_until <= now,
            and_(
                SyncPeerLease.session_id == session_id,
                SyncPeerLease.owner_node_id == owner_node_id,
            ),
        ),
    )
    result = db.execute(statement.returning(SyncPeerLease.peer_node_id))
    acquired = result.scalar_one_or_none() is not None
    db.commit()
    return acquired


def _local_peer_lease_status(db, peer_node_id: UUID) -> dict:
    lease = db.get(SyncPeerLease, peer_node_id, populate_existing=True)
    if lease is None:
        return {"session_id": None, "owner_node_id": None, "lease_until": None}
    lease_until = lease.lease_until
    if lease_until.tzinfo is None:
        lease_until = lease_until.replace(tzinfo=timezone.utc)
    if lease_until <= utc_now():
        return {"session_id": None, "owner_node_id": None, "lease_until": None}
    return {
        "session_id": str(lease.session_id),
        "owner_node_id": str(lease.owner_node_id),
        "lease_until": lease_until.isoformat(),
    }


def _release_local_peer_lease(
    db, peer_node_id: UUID, owner_node_id: UUID, session_id: UUID
) -> None:
    db.execute(
        delete(SyncPeerLease).where(
            SyncPeerLease.peer_node_id == peer_node_id,
            SyncPeerLease.owner_node_id == owner_node_id,
            SyncPeerLease.session_id == session_id,
        )
    )
    db.commit()


def _coordinate_peer_lease(
    db,
    peer: SyncPeerConfig,
    peer_node_id: UUID,
    local_node_id: UUID,
    session_id: UUID,
    action: Literal["acquire", "renew", "release"],
) -> dict:
    if local_node_id.int < peer_node_id.int:
        if action == "release":
            _release_local_peer_lease(db, peer_node_id, local_node_id, session_id)
            return {"acquired": True}
        acquired = _claim_local_peer_lease(
            db, peer_node_id, local_node_id, session_id
        )
        return {"acquired": acquired}

    result = remote_request(
        peer.origin,
        peer.token.get_secret_value(),
        f"/api/sync/lease/{action}",
        method="POST",
        body={"requester_node_id": str(local_node_id), "session_id": str(session_id)},
        requester_node_id=local_node_id,
    )
    if not isinstance(result, dict) or not isinstance(result.get("acquired"), bool):
        raise RuntimeError("Peer returned an invalid sync lease response")
    return result


@app.get("/api/sync/config")
def sync_config() -> dict:
    with SessionLocal() as db:
        peers = []
        for peer in settings.sync_peers:
            peers.append(
                {
                    "id": peer.id,
                    "name": peer.name,
                    "origin": peer.origin,
                    "trusted_node_id": _trusted_peer_node_id(db, peer),
                }
            )
    return {
        "peers": peers,
        "control_available": settings.sync_control_token is not None,
    }


@app.get("/api/sync/peers/{peer_id}/status")
def sync_peer_status(
    peer_id: str,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    peer = _configured_peer(peer_id)
    checked_at = utc_now()
    with SessionLocal() as db:
        local_node_id, _ = node_identity(db)
        trusted_node_id = _trusted_peer_node_id(db, peer)
        db.commit()
    try:
        identity = _remote_sync_identity(
            peer.origin,
            peer.token.get_secret_value(),
            local_node_id,
        )
        remote_node_id = UUID(identity["node_id"])
    except (RuntimeError, ValueError) as error:
        status = "unavailable"
        status_error = str(error)
        remote_node_id = None
    else:
        status_error = None
        if trusted_node_id is None:
            status = "trust_required"
        elif remote_node_id != trusted_node_id:
            status = "identity_changed"
        else:
            status = "online"

    lease_status = {"session_id": None, "owner_node_id": None, "lease_until": None}
    if status == "online" and remote_node_id is not None:
        try:
            if local_node_id.int < remote_node_id.int:
                with SessionLocal() as db:
                    lease_status = _local_peer_lease_status(db, remote_node_id)
            else:
                lease_status = remote_request(
                    peer.origin,
                    peer.token.get_secret_value(),
                    f"/api/sync/lease/status?requester_node_id={local_node_id}",
                    requester_node_id=local_node_id,
                )
        except (RuntimeError, ValueError) as error:
            lease_status = {
                "session_id": None,
                "owner_node_id": None,
                "lease_until": None,
                "error": str(error),
            }

    with SessionLocal() as db:
        session_node_id = trusted_node_id or remote_node_id
        session_query = select(SyncSession)
        if session_node_id is None:
            session_query = session_query.where(
                SyncSession.remote_url == peer.origin
            )
        else:
            session_query = session_query.where(
                SyncSession.peer_node_id == session_node_id
            )
        active_session = db.scalar(
            session_query.where(
                SyncSession.state.in_(
                    (
                        "seeding",
                        "discovering",
                        "conflicts",
                        "ready",
                        "applying_incoming",
                        "applying_assets",
                        "applying_outgoing",
                    )
                )
            )
            .order_by(SyncSession.created_at.desc())
            .limit(1)
        )
        latest_completed = db.scalar(
            session_query.where(SyncSession.state == "complete")
            .order_by(SyncSession.created_at.desc())
            .limit(1)
        )
        return {
            "peer_id": peer.id,
            "status": status,
            "last_checked_at": checked_at,
            "error": status_error,
            "trusted_node_id": trusted_node_id,
            "remote_node_id": remote_node_id,
            "active_lease": lease_status,
            "active_session": (
                _sync_preview_response(active_session)
                if active_session is not None
                else None
            ),
            "latest_completed": (
                _sync_preview_response(latest_completed)
                if latest_completed is not None
                else None
            ),
            "latest_completed_at": (
                _sync_session_data(latest_completed).get("completed_at")
                if latest_completed is not None
                else None
            ),
        }


@app.post("/api/sync/peers/{peer_id}/trust")
def trust_sync_peer(
    peer_id: str,
    request: SyncPeerTrustRequest,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    peer = _configured_peer(peer_id)
    with SessionLocal() as db:
        local_node_id, _ = node_identity(db)
        db.commit()
    try:
        identity = _remote_sync_identity(
            peer.origin,
            peer.token.get_secret_value(),
            local_node_id,
        )
    except (RuntimeError, ValueError) as error:
        raise HTTPException(
            status_code=502, detail=f"Could not verify sync peer identity: {error}"
        ) from error
    remote_node_id = UUID(identity["node_id"])
    if remote_node_id != request.node_id:
        raise HTTPException(
            status_code=409,
            detail="Peer identity changed; refresh status and confirm the displayed identity.",
        )
    try:
        remote_request(
            peer.origin,
            peer.token.get_secret_value(),
            "/api/sync/peer-trust",
            method="POST",
            body={"node_id": str(local_node_id)},
            requester_node_id=local_node_id,
        )
    except (RuntimeError, ValueError) as error:
        raise HTTPException(
            status_code=502, detail=f"Could not establish reciprocal peer trust: {error}"
        ) from error
    with SessionLocal() as db:
        _trust_sync_peer(db, peer, remote_node_id, allow_identity_change=True)
        db.commit()
    return {"peer_id": peer.id, "trusted_node_id": remote_node_id}


@app.post("/api/sync/peer-trust")
def accept_sync_peer_trust(
    request: SyncPeerTrustRequest,
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if sync_requester_node_id is None or request.node_id != sync_requester_node_id:
        raise HTTPException(status_code=401, detail="Missing or mismatched peer identity")
    peer = _peer_for_token(_token)
    try:
        sender_identity = _remote_sync_identity(
            peer.origin, peer.token.get_secret_value(), request.node_id
        )
    except (RuntimeError, ValueError) as error:
        raise HTTPException(
            status_code=502, detail=f"Could not verify reciprocal peer identity: {error}"
        ) from error
    if UUID(sender_identity["node_id"]) != request.node_id:
        raise HTTPException(status_code=401, detail="Sync sender identity does not match")
    with SessionLocal() as db:
        _trust_sync_peer(db, peer, request.node_id, allow_identity_change=False)
        db.commit()
    return {"trusted_node_id": request.node_id}


@app.post("/api/sync/lease/{action}")
def coordinate_sync_peer_lease(
    action: Literal["acquire", "renew", "release"],
    request: SyncPeerLeaseRequest,
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if (
        sync_requester_node_id is None
        or request.requester_node_id != sync_requester_node_id
    ):
        raise HTTPException(status_code=401, detail="Missing or mismatched peer identity")
    with SessionLocal() as db:
        local_node_id, _ = node_identity(db)
        db.commit()
        if local_node_id.int >= request.requester_node_id.int:
            raise HTTPException(
                status_code=409,
                detail="This installation is not the sync lease coordinator.",
            )
        if action == "release":
            _release_local_peer_lease(
                db, request.requester_node_id, local_node_id, request.session_id
            )
            return {"acquired": True}
        acquired = _claim_local_peer_lease(
            db, request.requester_node_id, local_node_id, request.session_id
        )
        status = _local_peer_lease_status(db, request.requester_node_id)
        return {"acquired": acquired, **status}


@app.get("/api/sync/lease/status")
def sync_peer_lease_status(
    requester_node_id: UUID = Query(...),
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if sync_requester_node_id != requester_node_id:
        raise HTTPException(status_code=401, detail="Missing or mismatched peer identity")
    with SessionLocal() as db:
        local_node_id, _ = node_identity(db)
        if local_node_id.int >= requester_node_id.int:
            raise HTTPException(
                status_code=409,
                detail="This installation is not the sync lease coordinator.",
            )
        return _local_peer_lease_status(db, requester_node_id)


def _preview_mappings(changes: list[dict]) -> list[dict[str, str]]:
    entries = []
    for change in changes:
        if change["entity_type"] != "photo" or change["deleted"]:
            continue
        payload = change["payload"]
        photo_id = payload.get("photo_id")
        relative_path = payload.get("relative_path")
        if photo_id and relative_path:
            entries.append(
                {"photo_id": str(photo_id), "relative_path": str(relative_path)}
            )
    return entries


def _transfer_incoming_previews(
    remote_url: str,
    token: str,
    entries: list[dict[str, str]],
    requester_node_id: UUID,
) -> None:
    for start in range(0, len(entries), 25):
        batch = entries[start : start + 25]
        mapping = {
            entry["photo_id"]: entry["relative_path"]
            for entry in batch
        }
        archive = remote_request_bytes(
            remote_url,
            token,
            "/api/sync/previews/export",
            body=json.dumps(
                {"photo_ids": list(mapping)}, separators=(",", ":")
            ).encode(),
            content_type="application/json",
            requester_node_id=requester_node_id,
        )
        if len(archive) > 50 * 1024 * 1024:
            raise RuntimeError("Peer preview archive exceeded the transfer limit")
        with SessionLocal() as db:
            apply_preview_archive(db, archive, mapping)
            db.commit()


def _send_outgoing_previews(
    remote_url: str,
    token: str,
    changes: list[dict],
    requester_node_id: UUID,
) -> None:
    entries = _preview_mappings(changes)

    def send_batch(batch: list[dict[str, str]], archive: bytes) -> None:
        mapping = {entry["photo_id"]: entry["relative_path"] for entry in batch}
        query = urlencode(
            {"mapping": json.dumps(mapping, separators=(",", ":"))}
        )
        remote_request_bytes(
            remote_url,
            token,
            f"/api/sync/previews/import?{query}",
            body=archive,
            content_type="application/zip",
            requester_node_id=requester_node_id,
        )

    def create_archive(batch: list[dict[str, str]]) -> bytes:
        mapping = {entry["photo_id"]: entry["relative_path"] for entry in batch}
        with SessionLocal() as db:
            return build_preview_archive(
                db, [UUID(photo_id) for photo_id in mapping]
            )

    pending: list[dict[str, str]] = []
    pending_archive: bytes | None = None
    for entry in entries:
        candidate = pending + [entry]
        archive = create_archive(candidate)
        if len(archive) > _SYNC_PREVIEW_ARCHIVE_REQUEST_MAX_BYTES:
            if not pending or pending_archive is None:
                raise RuntimeError(
                    "A single photo preview archive exceeds the "
                    "768 KiB sync request limit"
                )
            send_batch(pending, pending_archive)
            pending = [entry]
            pending_archive = create_archive(pending)
            if len(pending_archive) > _SYNC_PREVIEW_ARCHIVE_REQUEST_MAX_BYTES:
                raise RuntimeError(
                    "A single photo preview archive exceeds the "
                    "768 KiB sync request limit"
                )
        else:
            pending = candidate
            pending_archive = archive
    if pending and pending_archive is not None:
        send_batch(pending, pending_archive)


def _sync_conflict(
    entity_key: str, local: dict | None, remote: dict
) -> SyncConflict | None:
    if local is None:
        return None
    relation = compare_versions(local["version"], remote["version"])
    same_content = (
        content_digest(local) == content_digest(remote)
        and local["deleted"] == remote["deleted"]
    )
    if relation not in {"concurrent", "equal"} or same_content:
        return None
    relative_path = entity_key.split(":", 1)[1]
    return SyncConflict(
        entity_key=entity_key,
        relative_path=relative_path,
        entity_type=remote["entity_type"],
        local_sha256=(local.get("payload") or {}).get("sha256"),
        remote_sha256=(remote.get("payload") or {}).get("sha256"),
    )


_SYNC_PREVIEW_BATCH_SIZE = 500
_SYNC_CONFLICT_PAGE_SIZE = 50
_SYNC_APPLY_BATCH_SIZE = 25
_SYNC_PREVIEW_ARCHIVE_REQUEST_MAX_BYTES = 768 * 1024
_SYNC_CONFLICT_POLICY_VERSION = 4
_SYNC_ADVANCE_STEPS_PER_REQUEST = 5
_SYNC_ADVANCE_TIME_BUDGET_SECONDS = 2
_SYNC_SESSION_RETENTION = timedelta(days=30)
_SYNC_PEER_LEASE_DURATION = timedelta(minutes=10)
_SYNC_INCOMING_COUNT_FIELDS = (
    "incoming_changes",
    "incoming_photos",
    "incoming_fingerprints",
    "incoming_unsupported_files",
    "incoming_deletions",
)


def _sync_session_data(sync_session: SyncSession) -> dict:
    try:
        data = json.loads(sync_session.summary)
    except json.JSONDecodeError as error:
        raise RuntimeError("Stored sync session data is invalid") from error
    if not isinstance(data, dict):
        raise RuntimeError("Stored sync session data is invalid")
    return data


def _save_sync_session_data(sync_session: SyncSession, data: dict) -> None:
    sync_session.summary = json.dumps(data, separators=(",", ":"), sort_keys=True)


def _sync_preview_response(sync_session: SyncSession) -> dict:
    data = _sync_session_data(sync_session)
    progress = data["progress"]
    counts = data["counts"]
    state = sync_session.state
    if state == "seeding":
        local_seed = progress["local_seed"]
        remote_seed = progress["remote_seed"]
        processed = local_seed["processed"] + remote_seed["processed"]
        total = local_seed["total"] + remote_seed["total"]
        phase = "seeding"
    elif state == "discovering":
        if data.get("catalog_manifest_protocol") == SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
            processed = progress["manifest_processed"] + progress["local_manifest_processed"]
            total = progress["manifest_total"] + progress["local_manifest_total"]
            phase = "manifest"
        else:
            processed = (
                progress["incoming_processed"] + progress["outgoing_processed"]
            )
            total = (
                sync_session.remote_sequence - progress["incoming_start"]
                + sync_session.local_sequence - progress["outgoing_start"]
            )
            phase = "discovering"
    elif state == "conflicts":
        processed = progress["conflict_processed"]
        total = counts["incoming_changes"]
        phase = "conflicts"
    elif state.startswith("applying_"):
        phase = state.removeprefix("applying_")
        processed = progress.get(f"{phase}_apply_processed", 0)
        total = progress.get(f"{phase}_apply_total", 0)
    elif state == "complete":
        processed = total = counts["incoming_changes"] + counts["outgoing_changes"]
        phase = "complete"
    else:
        processed = total = counts["incoming_changes"]
        phase = "ready"
    return {
        "id": sync_session.id,
        "remote_node_id": sync_session.peer_node_id,
        "state": state,
        "phase": phase,
        "processed": processed,
        "total": total,
        **counts,
    }


def _sync_apply_progress_response(sync_session: SyncSession, data: dict) -> dict:
    progress = data["progress"]
    phase = sync_session.state.removeprefix("applying_")
    if phase == "incoming" and progress.get("apply_subphase") == "versions":
        phase = "versions"
        processed = progress.get("merge_apply_processed", 0)
        total = progress.get("merge_apply_total", 0)
    else:
        processed = progress.get(f"{phase}_apply_processed", 0)
        total = progress.get(f"{phase}_apply_total", 0)
    return {
        "status": sync_session.state,
        "phase": phase,
        "processed": processed,
        "total": total,
        "message": "Catalog sync is progressing in bounded batches.",
    }


def _start_sync_asset_apply(db, sync_session: SyncSession, progress: dict) -> None:
    _, local_sequence = node_identity(db)
    data = _sync_session_data(sync_session)
    sync_session.outgoing_through_sequence = local_sequence
    progress["assets_apply_total"] = db.scalar(
        select(func.count()).select_from(SyncSessionChange).where(
            SyncSessionChange.session_id == sync_session.id,
            SyncSessionChange.direction == "assets",
        )
    ) or 0
    if data.get("catalog_manifest_protocol") == SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        progress["outgoing_apply_cursor"] = 0
        progress["outgoing_photo_cursor"] = 0
        progress["outgoing_merge_cursor"] = 0
        progress["remote_expected_sequence"] = sync_session.remote_sequence
        progress["merge_apply_total"] = db.scalar(
            select(func.count()).select_from(SyncSessionChange).where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "merge",
            )
        ) or 0
        progress["outgoing_apply_total"] = (
            db.scalar(
                select(func.count()).select_from(SyncSessionChange).where(
                    SyncSessionChange.session_id == sync_session.id,
                    SyncSessionChange.direction == "outgoing",
                )
            )
            or 0
        ) + progress["merge_apply_total"]
    else:
        progress["outgoing_apply_total"] = max(
            (sync_session.outgoing_through_sequence or 0)
            - progress["outgoing_apply_cursor"],
            0,
        )
    sync_session.state = "applying_assets"


def _incoming_change_counts(change: dict) -> dict[str, int]:
    result = {field: 0 for field in _SYNC_INCOMING_COUNT_FIELDS}
    result["incoming_changes"] = 1
    if change["deleted"]:
        result["incoming_deletions"] = 1
    else:
        field = {
            "photo": "incoming_photos",
            "fingerprint": "incoming_fingerprints",
            "unsupported": "incoming_unsupported_files",
        }.get(change["entity_type"])
        if field is not None:
            result[field] = 1
    return result


def _store_sync_change_page(
    db,
    sync_session: SyncSession,
    direction: str,
    changes: list[dict],
    counts: dict[str, int],
) -> None:
    for change in changes:
        entity_key = change["entity_key"]
        digest = entity_key_digest(entity_key)
        existing = db.scalar(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == direction,
                SyncSessionChange.entity_key_digest == digest,
            )
            .order_by(SyncSessionChange.sequence.desc())
            .limit(1)
        )
        if existing is not None and existing.entity_key != entity_key:
            raise RuntimeError("Sync entity-key digest collision")
        if existing is not None and existing.sequence >= change["sequence"]:
            continue
        if direction == "incoming":
            if existing is not None:
                previous = json.loads(existing.payload)
                for field, amount in _incoming_change_counts(previous).items():
                    counts[field] -= amount
            for field, amount in _incoming_change_counts(change).items():
                counts[field] += amount
        else:
            counts["outgoing_changes"] += int(existing is None)
        if existing is None:
            db.add(
                SyncSessionChange(
                    session_id=sync_session.id,
                    direction=direction,
                    entity_key=entity_key,
                    entity_key_digest=digest,
                    sequence=change["sequence"],
                    payload=json.dumps(change, separators=(",", ":")),
                )
            )
        else:
            existing.sequence = change["sequence"]
            existing.payload = json.dumps(change, separators=(",", ":"))


def _manifest_state_snapshot(db, entity_key: str) -> dict:
    state = db.get(SyncEntityState, entity_key)
    if state is None:
        raise HTTPException(
            status_code=409,
            detail=f"Catalog state changed during sync preview: {entity_key}",
        )
    origin = db.get(SyncChange, state.last_sequence)
    if origin is None:
        raise RuntimeError(f"Sync state has no journal origin: {entity_key}")
    return SyncStateSnapshot(
        entity_key=state.entity_key,
        entity_type=state.entity_type,
        payload=json.loads(state.payload) if state.payload else None,
        version=json.loads(state.version),
        deleted=state.deleted,
        sequence=state.last_sequence,
        origin_node_id=origin.origin_node_id,
        origin_sequence=origin.origin_sequence,
    ).model_dump(mode="json")


def _store_manifest_entry(
    db, sync_session: SyncSession, entry: SyncManifestEntry
) -> None:
    digest = entity_key_digest(entry.entity_key)
    existing = db.scalar(
        select(SyncSessionChange).where(
            SyncSessionChange.session_id == sync_session.id,
            SyncSessionChange.direction == "manifest",
            SyncSessionChange.entity_key_digest == digest,
        )
    )
    if existing is not None:
        if existing.entity_key != entry.entity_key:
            raise RuntimeError("Sync entity-key digest collision")
        return
    db.add(
        SyncSessionChange(
            session_id=sync_session.id,
            direction="manifest",
            entity_key=entry.entity_key,
            entity_key_digest=digest,
            sequence=entry.last_sequence,
            payload=entry.model_dump_json(),
        )
    )


def _store_manifest_merge(
    db, sync_session: SyncSession, entity_key: str, sequence: int,
    content_hash: str, deleted: bool, version: dict[str, int]
) -> None:
    digest = entity_key_digest(entity_key)
    existing = db.scalar(
        select(SyncSessionChange).where(
            SyncSessionChange.session_id == sync_session.id,
            SyncSessionChange.direction == "merge",
            SyncSessionChange.entity_key_digest == digest,
        )
    )
    payload = json.dumps(
        {
            "entity_key": entity_key,
            "content_digest": content_hash,
            "deleted": deleted,
            "version": version,
        },
        separators=(",", ":"),
        sort_keys=True,
    )
    if existing is not None:
        if existing.entity_key != entity_key:
            raise RuntimeError("Sync entity-key digest collision")
        existing.sequence = sequence
        existing.payload = payload
        return
    db.add(
        SyncSessionChange(
            session_id=sync_session.id,
            direction="merge",
            entity_key=entity_key,
            entity_key_digest=digest,
            sequence=sequence,
            payload=payload,
        )
    )


def _stage_manifest_remote_states(
    db,
    sync_session: SyncSession,
    token: str,
    local_node_id: UUID,
    keys: list[str],
    conflicts: set[str],
    local_by_key: dict[str, dict],
    expected_entries: dict[str, SyncManifestEntry],
    counts: dict[str, int],
) -> None:
    for start in range(0, len(keys), 25):
        batch_keys = keys[start : start + 25]
        try:
            raw_response = remote_request(
                sync_session.remote_url,
                token,
                "/api/sync/states",
                method="POST",
                requester_node_id=local_node_id,
                body={
                    "snapshot_sequence": sync_session.remote_sequence,
                    "entity_keys": batch_keys,
                },
            )
            response = SyncStateLookupResponse.model_validate(raw_response)
        except Exception as error:
            raise HTTPException(
                status_code=502,
                detail=f"Could not fetch peer catalog states: {error}",
            ) from error
        if (
            response.node_id != sync_session.peer_node_id
            or response.sequence != sync_session.remote_sequence
            or {state.entity_key for state in response.states} != set(batch_keys)
            or len(response.states) != len(batch_keys)
        ):
            raise HTTPException(
                status_code=502,
                detail="Peer returned catalog states outside the manifest snapshot.",
            )
        for state in response.states:
            entry = expected_entries[state.entity_key]
            raw_state = state.model_dump(mode="json")
            if (
                state.entity_type != entry.entity_type
                or state.deleted != entry.deleted
                or state.version != entry.version
                or state.sequence != entry.last_sequence
                or content_digest(raw_state) != entry.content_digest
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Peer catalog state changed after its manifest page.",
                )
        incoming = [
            state.model_dump(mode="json")
            for state in response.states
        ]
        _store_sync_change_page(db, sync_session, "incoming", incoming, counts)
        for remote in incoming:
            if remote["entity_key"] not in conflicts:
                continue
            conflict = _sync_conflict(
                remote["entity_key"],
                local_by_key[remote["entity_key"]],
                remote,
            )
            if conflict is None:
                raise RuntimeError("Manifest conflict changed during preview")
            db.add(
                SyncSessionChange(
                    session_id=sync_session.id,
                    direction="conflict",
                    entity_key=conflict.entity_key,
                    entity_key_digest=entity_key_digest(conflict.entity_key),
                    sequence=remote["sequence"],
                    payload=conflict.model_dump_json(),
                )
            )
            counts["conflicts_count"] += 1


def _advance_manifest_preview_once(
    db,
    sync_session: SyncSession,
    data: dict,
    local_node_id: UUID,
    token: str,
) -> None:
    progress = data["progress"]
    counts = data["counts"]
    db.scalar(select(SyncNode).where(SyncNode.id == 1).with_for_update())
    _, current_sequence = node_identity(db)
    if current_sequence != sync_session.local_sequence:
        sync_session.state = "stale"
        db.commit()
        raise HTTPException(
            status_code=409,
            detail="The local catalog changed during preview; start a new preview.",
        )

    if not progress["manifest_complete"]:
        body = {
            "snapshot_sequence": sync_session.remote_sequence,
            "after_key": progress["manifest_cursor"],
            "limit": _SYNC_PREVIEW_BATCH_SIZE,
        }
        try:
            raw_page = remote_request(
                sync_session.remote_url,
                token,
                "/api/sync/manifest",
                method="POST",
                requester_node_id=local_node_id,
                body=body,
            )
            page = SyncManifestPage.model_validate(raw_page)
        except Exception as error:
            raise HTTPException(
                status_code=502,
                detail=f"Could not fetch peer catalog manifest: {error}",
            ) from error
        if (
            page.node_id != sync_session.peer_node_id
            or page.sequence != sync_session.remote_sequence
            or (
                progress["manifest_total"] not in {0, page.total_entities}
                and progress["manifest_processed"] > 0
            )
        ):
            raise HTTPException(
                status_code=502,
                detail="Peer returned a manifest outside the preview snapshot.",
            )
        progress["manifest_total"] = page.total_entities
        previous_cursor = progress["manifest_cursor"]
        if any(
            (previous_cursor is not None and entry.entity_key <= previous_cursor)
            or (
                index > 0
                and entry.entity_key <= page.entries[index - 1].entity_key
            )
            for index, entry in enumerate(page.entries)
        ):
            raise HTTPException(
                status_code=502, detail="Peer returned an invalid manifest cursor."
            )
        if page.next_cursor is not None and (
            not page.entries or page.next_cursor != page.entries[-1].entity_key
        ):
            raise HTTPException(
                status_code=502, detail="Peer returned an invalid manifest cursor."
            )

        keys = [entry.entity_key for entry in page.entries]
        local_states = (
            db.scalars(
                select(SyncEntityState).where(SyncEntityState.entity_key.in_(keys))
            ).all()
            if keys
            else []
        )
        local_by_key = {
            state.entity_key: current_change(db, state.entity_key)
            for state in local_states
        }
        remote_fetch_keys: list[str] = []
        remote_expected_entries: dict[str, SyncManifestEntry] = {}
        conflicts: set[str] = set()
        outgoing: list[dict] = []
        for entry in page.entries:
            _store_manifest_entry(db, sync_session, entry)
            local = local_by_key.get(entry.entity_key)
            if (
                local is not None
                and local["entity_type"] == entry.entity_type
                and local["deleted"] == entry.deleted
                and content_digest(local) == entry.content_digest
            ):
                merged = merge_version_vectors(local["version"], entry.version)
                if merged != local["version"] or merged != entry.version:
                    _store_manifest_merge(
                        db,
                        sync_session,
                        entry.entity_key,
                        local["sequence"],
                        entry.content_digest,
                        entry.deleted,
                        merged,
                    )
                continue
            relation = (
                "remote"
                if local is None
                else compare_versions(local["version"], entry.version)
            )
            if relation in {"remote", "concurrent", "equal"}:
                remote_fetch_keys.append(entry.entity_key)
                remote_expected_entries[entry.entity_key] = entry
                if relation in {"concurrent", "equal"} and local is not None:
                    conflicts.add(entry.entity_key)
            if relation in {"local", "concurrent", "equal"} and local is not None:
                outgoing.append(_manifest_state_snapshot(db, entry.entity_key))

        if outgoing:
            _store_sync_change_page(
                db, sync_session, "outgoing", outgoing, counts
            )
        if remote_fetch_keys:
            _stage_manifest_remote_states(
                db,
                sync_session,
                token,
                local_node_id,
                remote_fetch_keys,
                conflicts,
                local_by_key,
                remote_expected_entries,
                counts,
            )
        progress["manifest_processed"] += len(page.entries)
        progress["manifest_cursor"] = page.next_cursor
        progress["manifest_complete"] = page.next_cursor is None
        _save_sync_session_data(sync_session, data)
        db.commit()
        return

    local_cursor = progress["local_manifest_cursor"]
    query = select(SyncEntityState).order_by(SyncEntityState.entity_key)
    if local_cursor is not None:
        query = query.where(SyncEntityState.entity_key > local_cursor)
    local_states = db.scalars(query.limit(_SYNC_PREVIEW_BATCH_SIZE)).all()
    local_keys = [state.entity_key for state in local_states]
    digests = [entity_key_digest(key) for key in local_keys]
    seen_rows = (
        db.scalars(
            select(SyncSessionChange).where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "manifest",
                SyncSessionChange.entity_key_digest.in_(digests),
            )
        ).all()
        if digests
        else []
    )
    seen = {row.entity_key_digest: row.entity_key for row in seen_rows}
    outgoing = []
    for state in local_states:
        digest = entity_key_digest(state.entity_key)
        seen_key = seen.get(digest)
        if seen_key is not None and seen_key != state.entity_key:
            raise RuntimeError("Sync entity-key digest collision")
        if seen_key is None:
            outgoing.append(_manifest_state_snapshot(db, state.entity_key))
    if outgoing:
        _store_sync_change_page(db, sync_session, "outgoing", outgoing, counts)
    progress["local_manifest_processed"] += len(local_states)
    if local_states:
        progress["local_manifest_cursor"] = local_states[-1].entity_key
    if len(local_states) < _SYNC_PREVIEW_BATCH_SIZE:
        sync_session.state = "ready"
    _save_sync_session_data(sync_session, data)
    db.commit()


def _purge_old_sync_sessions(db) -> None:
    cutoff = utc_now() - _SYNC_SESSION_RETENTION
    expired_ids = db.scalars(
        select(SyncSession.id).where(
            SyncSession.created_at < cutoff,
            SyncSession.state != "complete",
            ~SyncSession.state.like("applying%"),
        )
    ).all()
    completed_ids = db.scalars(
        select(SyncSession.id).where(
            SyncSession.created_at < cutoff,
            SyncSession.state == "complete",
        )
    ).all()
    if expired_ids:
        db.execute(
            delete(SyncSessionChange).where(
                SyncSessionChange.session_id.in_(expired_ids)
            )
        )
        db.execute(delete(SyncSession).where(SyncSession.id.in_(expired_ids)))
    if completed_ids:
        db.execute(
            delete(SyncSessionChange).where(
                SyncSessionChange.session_id.in_(completed_ids)
            )
        )


def _remote_sync_identity(base_url: str, token: str, local_node_id: UUID) -> dict:
    result = remote_request(
        base_url,
        token,
        f"/api/sync/identity?requester_node_id={local_node_id}",
        requester_node_id=local_node_id,
    )
    if not isinstance(result, dict) or not isinstance(result.get("node_id"), str):
        raise RuntimeError("Peer returned an invalid sync identity")
    try:
        UUID(result["node_id"])
    except ValueError as error:
        raise RuntimeError("Peer returned an invalid sync identity") from error
    for field in ("sequence", "received_sequence"):
        value = result.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise RuntimeError("Peer returned an invalid sync identity")
    protocol_version = result.get("catalog_manifest_protocol")
    if protocol_version is not None and (
        not isinstance(protocol_version, int)
        or isinstance(protocol_version, bool)
        or protocol_version < 0
    ):
        raise RuntimeError("Peer returned an invalid sync identity")
    return result


@app.get("/api/sync/identity")
def sync_identity(
    requester_node_id: UUID | None = Query(default=None),
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if (
        requester_node_id is None
        or sync_requester_node_id is None
        or requester_node_id != sync_requester_node_id
    ):
        raise HTTPException(status_code=401, detail="Missing or mismatched peer identity")
    with SessionLocal() as db:
        local_node_id, sequence = node_identity(db)
        peer = (
            db.get(SyncPeerState, requester_node_id)
            if requester_node_id is not None
            else None
        )
        db.commit()
        return {
            "node_id": str(local_node_id),
            "sequence": sequence,
            "received_sequence": peer.received_sequence if peer else 0,
            "catalog_manifest_protocol": SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
        }


@app.post("/api/sync/seed")
def sync_seed_batch(_token: str = Depends(_require_sync_token)) -> dict:
    with SessionLocal() as db:
        progress = seed_catalog_batch(db, _SYNC_PREVIEW_BATCH_SIZE)
        node_identity(db)
        db.commit()
        return progress


@app.get("/api/sync/changes")
def sync_changes(
    after: int = Query(default=0, ge=0),
    limit: int = Query(
        default=_SYNC_PREVIEW_BATCH_SIZE,
        ge=1,
        le=_SYNC_PREVIEW_BATCH_SIZE,
    ),
    through: int | None = Query(default=None, ge=0),
    _token: str = Depends(_require_sync_token),
) -> dict:
    with SessionLocal() as db:
        local_node_id, sequence = node_identity(db)
        changes = read_change_page(db, after, limit, through)
        db.commit()
        response = {
            "node_id": str(local_node_id),
            "sequence": sequence,
            "changes": changes,
        }
        encoded = json.dumps(response, separators=(",", ":")).encode("utf-8")
        while len(encoded) > SYNC_JSON_RESPONSE_LIMIT and len(changes) > 1:
            changes = changes[: max(1, len(changes) // 2)]
            response["changes"] = changes
            encoded = json.dumps(response, separators=(",", ":")).encode("utf-8")
        if len(encoded) > SYNC_JSON_RESPONSE_LIMIT:
            raise HTTPException(
                status_code=413,
                detail="A sync change page exceeds the 8 MiB response limit.",
            )
        return response


@app.post("/api/sync/manifest")
def sync_manifest(
    request: SyncManifestRequest,
    sync_catalog_protocol: int | None = Header(
        default=None, alias="X-Sync-Catalog-Protocol"
    ),
    _token: str = Depends(_require_sync_token),
) -> SyncManifestPage:
    if sync_catalog_protocol != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        raise HTTPException(
            status_code=409,
            detail="Peer does not support catalog-manifest sync.",
        )
    with SessionLocal() as db:
        db.scalar(select(SyncNode).where(SyncNode.id == 1).with_for_update())
        local_node_id, sequence = node_identity(db)
        if request.snapshot_sequence != sequence:
            raise HTTPException(
                status_code=409,
                detail="The catalog changed after the manifest snapshot was taken.",
            )
        query = select(SyncEntityState).order_by(SyncEntityState.entity_key)
        if request.after_key is not None:
            query = query.where(SyncEntityState.entity_key > request.after_key)
        states = db.scalars(query.limit(request.limit + 1)).all()
        has_more = len(states) > request.limit
        states = states[: request.limit]
        entries = []
        for state in states:
            change = {
                "entity_key": state.entity_key,
                "entity_type": state.entity_type,
                "payload": json.loads(state.payload) if state.payload else None,
                "version": json.loads(state.version),
                "deleted": state.deleted,
            }
            entries.append(
                SyncManifestEntry(
                    entity_key=state.entity_key,
                    entity_type=state.entity_type,
                    content_digest=content_digest(change),
                    version=change["version"],
                    deleted=state.deleted,
                    last_sequence=state.last_sequence,
                    sha256=(change["payload"] or {}).get("sha256"),
                )
            )
        page = SyncManifestPage(
            node_id=local_node_id,
            sequence=sequence,
            total_entities=db.scalar(
                select(func.count()).select_from(SyncEntityState)
            )
            or 0,
            entries=entries,
            next_cursor=entries[-1].entity_key if has_more else None,
        )
        while (
            len(
                json.dumps(
                    page.model_dump(mode="json"), separators=(",", ":")
                ).encode("utf-8")
            )
            > SYNC_JSON_RESPONSE_LIMIT
            and len(page.entries) > 1
        ):
            page.entries.pop()
            page.next_cursor = page.entries[-1].entity_key
        if (
            len(
                json.dumps(
                    page.model_dump(mode="json"), separators=(",", ":")
                ).encode("utf-8")
            )
            > SYNC_JSON_RESPONSE_LIMIT
        ):
            raise HTTPException(
                status_code=413,
                detail="A single sync manifest entry exceeds the 8 MiB response limit.",
            )
        db.commit()
        return page


@app.post("/api/sync/states")
def sync_states(
    request: SyncStateLookupRequest,
    sync_catalog_protocol: int | None = Header(
        default=None, alias="X-Sync-Catalog-Protocol"
    ),
    _token: str = Depends(_require_sync_token),
) -> SyncStateLookupResponse:
    if sync_catalog_protocol != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        raise HTTPException(
            status_code=409,
            detail="Peer does not support catalog-manifest sync.",
        )
    with SessionLocal() as db:
        db.scalar(select(SyncNode).where(SyncNode.id == 1).with_for_update())
        local_node_id, sequence = node_identity(db)
        if request.snapshot_sequence != sequence:
            raise HTTPException(
                status_code=409,
                detail="The catalog changed after the manifest snapshot was taken.",
            )
        states = db.scalars(
            select(SyncEntityState).where(
                SyncEntityState.entity_key.in_(request.entity_keys)
            )
        ).all()
        state_by_key = {state.entity_key: state for state in states}
        if len(state_by_key) != len(request.entity_keys):
            raise HTTPException(
                status_code=409,
                detail="The requested catalog state changed after the manifest snapshot was taken.",
            )
        snapshots = []
        for entity_key in request.entity_keys:
            state = state_by_key[entity_key]
            origin = db.get(SyncChange, state.last_sequence)
            if origin is None:
                raise RuntimeError(
                    f"Sync state has no journal origin: {state.entity_key}"
                )
            snapshots.append(
                SyncStateSnapshot(
                    entity_key=state.entity_key,
                    entity_type=state.entity_type,
                    payload=json.loads(state.payload) if state.payload else None,
                    version=json.loads(state.version),
                    deleted=state.deleted,
                    sequence=state.last_sequence,
                    origin_node_id=origin.origin_node_id,
                    origin_sequence=origin.origin_sequence,
                )
            )
        response = SyncStateLookupResponse(
            node_id=local_node_id,
            sequence=sequence,
            states=snapshots,
        )
        if len(
            json.dumps(
                response.model_dump(mode="json"), separators=(",", ":")
            ).encode("utf-8")
        ) > SYNC_JSON_RESPONSE_LIMIT:
            raise HTTPException(
                status_code=413,
                detail="The requested sync states exceed the 8 MiB response limit.",
            )
        db.commit()
        return response


@app.post("/api/sync/reconcile/apply")
def apply_sync_state_batch(
    request: SyncStateApplyBatch,
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    sync_catalog_protocol: int | None = Header(
        default=None, alias="X-Sync-Catalog-Protocol"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if sync_requester_node_id != request.sender_node_id:
        raise HTTPException(status_code=401, detail="Sync sender identity does not match")
    if sync_catalog_protocol != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        raise HTTPException(
            status_code=409,
            detail="Peer does not support catalog-manifest sync.",
        )
    with SessionLocal() as db:
        db.scalar(select(SyncNode).where(SyncNode.id == 1).with_for_update())
        receipt_scope = hashlib.sha256(
            f"{request.sender_node_id}:{request.session_id}".encode()
        ).hexdigest()
        receipt_key = f"sync_reconcile_ack:{receipt_scope}"
        request_fingerprint = hashlib.sha256(
            json.dumps(
                request.model_dump(mode="json"),
                separators=(",", ":"),
                sort_keys=True,
            ).encode()
        ).hexdigest()
        receipt = db.get(AppSetting, receipt_key)
        if receipt is not None:
            saved_receipt = json.loads(receipt.value)
            if saved_receipt.get("batch_id") == request.batch_id:
                if saved_receipt.get("fingerprint") != request_fingerprint:
                    raise HTTPException(
                        status_code=409,
                        detail="Sync batch ID was reused with different content.",
                    )
                return saved_receipt["result"]
        local_node_id, local_sequence = node_identity(db)
        if request.sender_node_id == local_node_id:
            raise HTTPException(status_code=409, detail="Cannot sync an installation to itself")
        if request.expected_sequence != local_sequence:
            raise HTTPException(
                status_code=409,
                detail="Peer catalog changed during state reconciliation.",
            )
        force_keys = set(request.resolved_entity_keys)
        sync_peer_id: str | None = None
        affected_photo_paths: set[str] = set()
        db.info["catalog_sync_importing"] = True
        try:
            for snapshot in request.states:
                change = change_from_dict(snapshot.model_dump(mode="json"))
                local = current_change(db, change["entity_key"])
                same_content = (
                    local is not None
                    and local["deleted"] == change["deleted"]
                    and content_digest(local) == content_digest(change)
                )
                relation = compare_versions(
                    local["version"] if local else {}, change["version"]
                )
                if change["entity_key"] in force_keys and not same_content:
                    if change["entity_type"] == "photo" and not change["deleted"]:
                        sync_peer_id = sync_peer_id or _peer_for_token(_token).id
                    _apply_synced_domain_change(
                        db, change, sync_peer_id, affected_photo_paths
                    )
                    append_resolved_change(db, change, local, change)
                elif relation == "remote" and not same_content:
                    if change["entity_type"] == "photo" and not change["deleted"]:
                        sync_peer_id = sync_peer_id or _peer_for_token(_token).id
                    _apply_synced_domain_change(
                        db, change, sync_peer_id, affected_photo_paths
                    )
                    append_imported_change(db, change)
                elif relation in {"concurrent", "equal"} and not same_content:
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "Peer catalog changed after conflict resolution: "
                            f"{change['entity_key']}"
                        ),
                    )
                elif local is not None and relation in {
                    "remote",
                    "concurrent",
                    "equal",
                }:
                    state = db.get(SyncEntityState, change["entity_key"])
                    if state is not None:
                        state.version = json.dumps(
                            merge_version_vectors(local["version"], change["version"]),
                            separators=(",", ":"),
                            sort_keys=True,
                        )

            for merge in request.merges:
                local = current_change(db, merge.entity_key)
                if (
                    local is None
                    or local["deleted"] != merge.deleted
                    or content_digest(local) != merge.content_digest
                ):
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "Peer catalog changed during version reconciliation: "
                            f"{merge.entity_key}"
                        ),
                    )
                state = db.get(SyncEntityState, merge.entity_key)
                if state is not None:
                    state.version = json.dumps(
                        merge_version_vectors(local["version"], merge.version),
                        separators=(",", ":"),
                        sort_keys=True,
                    )
            db.flush()
            _, local_sequence = node_identity(db)
            result = {
                "node_sequence": local_sequence,
                "applied_states": len(request.states),
                "applied_merges": len(request.merges),
            }
            saved_receipt = {
                "batch_id": request.batch_id,
                "fingerprint": request_fingerprint,
                "result": result,
            }
            if receipt is None:
                db.add(
                    AppSetting(
                        key=receipt_key,
                        value=json.dumps(saved_receipt, separators=(",", ":")),
                    )
                )
            else:
                receipt.value = json.dumps(saved_receipt, separators=(",", ":"))
            db.commit()
            if affected_photo_paths:
                mark_source_inventory_stale(
                    control_redis, affected_photo_paths
                )
            return result
        finally:
            db.info.pop("catalog_sync_importing", None)


@app.post("/api/sync/reconcile/complete")
def complete_sync_reconciliation(
    request: SyncBaselineCommitRequest,
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    sync_catalog_protocol: int | None = Header(
        default=None, alias="X-Sync-Catalog-Protocol"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if sync_requester_node_id != request.sender_node_id:
        raise HTTPException(status_code=401, detail="Sync sender identity does not match")
    if sync_catalog_protocol != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        raise HTTPException(
            status_code=409,
            detail="Peer does not support catalog-manifest sync.",
        )
    with SessionLocal() as db:
        db.scalar(
            select(SyncNode)
            .where(SyncNode.id == 1)
            .with_for_update()
        )
        local_node_id, local_sequence = node_identity(db)
        if request.sender_node_id == local_node_id:
            raise HTTPException(status_code=409, detail="Cannot sync an installation to itself")
        if request.expected_sequence != local_sequence:
            raise HTTPException(
                status_code=409,
                detail="Peer catalog changed before reconciliation completed.",
            )
        peer = db.get(SyncPeerState, request.sender_node_id)
        if peer is None:
            peer = SyncPeerState(node_id=request.sender_node_id)
            db.add(peer)
        peer.received_sequence = max(
            peer.received_sequence or 0, request.sender_sequence
        )
        peer.sent_sequence = max(peer.sent_sequence or 0, local_sequence)
        receipt_scope = hashlib.sha256(
            f"{request.sender_node_id}:{request.session_id}".encode()
        ).hexdigest()
        receipt = db.get(AppSetting, f"sync_reconcile_ack:{receipt_scope}")
        if receipt is not None:
            db.delete(receipt)
        db.commit()
        return {
            "node_sequence": local_sequence,
            "received_sequence": peer.received_sequence,
        }


@app.post("/api/sync/receive")
def receive_sync_changes(
    request: SyncChangeBatch,
    sync_requester_node_id: UUID | None = Header(
        default=None, alias="X-Sync-Node-ID"
    ),
    sync_catalog_protocol: int | None = Header(
        default=None, alias="X-Sync-Catalog-Protocol"
    ),
    _token: str = Depends(_require_sync_token),
) -> dict:
    if sync_requester_node_id != request.sender_node_id:
        raise HTTPException(status_code=401, detail="Sync sender identity does not match")
    if sync_catalog_protocol != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION:
        raise HTTPException(
            status_code=409,
            detail=(
                "Peer does not support catalog-manifest sync; "
                "update both installations before syncing."
            ),
        )
    with SessionLocal() as db:
        local_node_id, _ = node_identity(db)
        if request.sender_node_id == local_node_id:
            raise HTTPException(status_code=409, detail="Cannot sync an installation to itself")
        changes = [change_from_dict(dict(change)) for change in request.changes]
        if any(change["sequence"] > request.through_sequence for change in changes):
            raise HTTPException(status_code=422, detail="Sync batch exceeds its declared cursor")
        peer = db.get(SyncPeerState, request.sender_node_id)
        received_sequence = peer.received_sequence if peer else 0
        if request.through_sequence > received_sequence:
            expected_sequence = received_sequence + 1
            for change in changes:
                if change["sequence"] != expected_sequence:
                    raise HTTPException(
                        status_code=422,
                        detail="Sync batch has a gap or is out of sequence.",
                    )
                expected_sequence += 1
            if expected_sequence - 1 != request.through_sequence:
                raise HTTPException(
                    status_code=422,
                    detail="Sync batch does not reach its declared cursor.",
                )
        try:
            resolved_states = [
                change_from_dict(
                    {
                        **state.model_dump(),
                        "sequence": 1,
                        "origin_node_id": str(request.sender_node_id),
                        "origin_sequence": 1,
                    }
                )
                for state in request.resolved_states
            ]
        except (TypeError, ValueError) as error:
            raise HTTPException(
                status_code=422,
                detail=f"Invalid resolved sync state: {error}",
            ) from error
        outgoing_keys = {change["entity_key"] for change in changes}
        if any(state["entity_key"] not in outgoing_keys for state in resolved_states):
            raise HTTPException(
                status_code=422,
                detail="A resolved sync state is not part of this change batch.",
            )
        sync_peer_id: str | None = None
        affected_photo_paths: set[str] = set()
        db.info["catalog_sync_importing"] = True
        try:
            for resolved in resolved_states:
                local = current_change(db, resolved["entity_key"])
                relation = compare_versions(
                    local["version"] if local else {},
                    resolved["version"],
                )
                if relation == "local":
                    continue
                if relation == "equal":
                    if (
                        local is not None
                        and content_digest(local) != content_digest(resolved)
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail=(
                                "Conflicting resolved catalog state: "
                                f"{resolved['entity_key']}"
                            ),
                        )
                    continue
                if relation == "concurrent" and (
                    local is None
                    or content_digest(local) != content_digest(resolved)
                ):
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "Peer catalog changed after conflict resolution: "
                            f"{resolved['entity_key']}"
                        ),
                    )
                if relation == "remote":
                    if local is not None and content_digest(local) == content_digest(
                        resolved
                    ):
                        selected = local
                    else:
                        if (
                            resolved["entity_type"] == "photo"
                            and not resolved["deleted"]
                        ):
                            sync_peer_id = (
                                sync_peer_id or _peer_for_token(_token).id
                            )
                        _apply_synced_domain_change(
                            db, resolved, sync_peer_id, affected_photo_paths
                        )
                        selected = resolved
                else:
                    selected = local
                append_resolved_change(db, selected, local, resolved)

            for change in changes:
                local = current_change(db, change["entity_key"])
                relation = compare_versions(
                    local["version"] if local else {},
                    change["version"],
                )
                if relation == "equal":
                    if local is not None and content_digest(local) != content_digest(change):
                        raise HTTPException(
                            status_code=409,
                            detail=f"Conflicting catalog change: {change['entity_key']}",
                        )
                    continue
                if relation == "local":
                    continue
                if relation == "concurrent":
                    if local is None or content_digest(local) != content_digest(change):
                        raise HTTPException(
                            status_code=409,
                            detail=f"Conflicting catalog change: {change['entity_key']}",
                        )
                    selected = local
                    apply_version = merge_version_vectors(
                        local["version"], change["version"]
                    )
                    append_resolved_change(
                        db, selected, local, {**change, "version": apply_version}
                    )
                    continue
                if change["entity_type"] == "photo" and not change["deleted"]:
                    sync_peer_id = sync_peer_id or _peer_for_token(_token).id
                _apply_synced_domain_change(
                    db, change, sync_peer_id, affected_photo_paths
                )
                append_imported_change(db, change)
            db.flush()
            if peer is None:
                peer = SyncPeerState(
                    node_id=request.sender_node_id,
                    received_sequence=request.through_sequence,
                    sent_sequence=0,
                )
                db.add(peer)
            else:
                peer.received_sequence = max(
                    peer.received_sequence, request.through_sequence
                )
            db.commit()
            if affected_photo_paths:
                mark_source_inventory_stale(
                    control_redis, affected_photo_paths
                )
        finally:
            db.info.pop("catalog_sync_importing", None)
        _, local_sequence = node_identity(db)
        db.commit()
        return {
            "received_sequence": peer.received_sequence,
            "node_sequence": local_sequence,
        }


@app.post("/api/sync/previews/export")
def export_sync_previews(
    request: SyncPreviewArchiveRequest,
    _token: str = Depends(_require_sync_token),
) -> Response:
    if len(set(request.photo_ids)) != len(request.photo_ids):
        raise HTTPException(status_code=422, detail="Duplicate preview photo IDs")
    try:
        with SessionLocal() as db:
            archive = build_preview_archive(db, request.photo_ids)
        return Response(
            content=archive,
            media_type="application/zip",
            headers={"Cache-Control": "no-store"},
        )
    except ValueError as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


@app.post("/api/sync/previews/import")
async def import_sync_previews(
    request: Request,
    mapping: str = Query(..., max_length=20_000),
    _token: str = Depends(_require_sync_token),
) -> dict:
    try:
        mapping_value = json.loads(mapping)
        if not isinstance(mapping_value, dict) or len(mapping_value) > 100:
            raise ValueError("Invalid preview mapping")
        archive = await request.body()
        if len(archive) > 50 * 1024 * 1024:
            raise ValueError("Preview archive exceeds the 50 MiB transfer limit")
        with SessionLocal() as db:
            imported = apply_preview_archive(db, archive, mapping_value)
            db.commit()
        return {"imported_previews": imported}
    except (ValueError, json.JSONDecodeError) as error:
        raise HTTPException(status_code=422, detail=str(error)) from error


@app.post("/api/sync/preview", response_model=SyncPreviewProgress)
def preview_catalog_sync(
    request: SyncPreviewRequest,
    _token: str = Depends(_require_sync_control_token),
) -> SyncPreviewProgress:
    peer_config = _configured_peer(request.peer_id)
    token = peer_config.token.get_secret_value()
    remote_url = peer_config.origin
    with SessionLocal() as db:
        local_node_id, local_sequence = node_identity(db)
        db.commit()
        try:
            remote_identity = _remote_sync_identity(
                remote_url, token, local_node_id
            )
            if (
                remote_identity.get("catalog_manifest_protocol")
                != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "The peer does not support catalog-manifest sync; "
                        "update both installations before syncing."
                    ),
                )
            remote_node_id = UUID(remote_identity["node_id"])
            if remote_node_id == local_node_id:
                raise HTTPException(
                    status_code=409, detail="This installation cannot sync to itself"
                )
            trusted_node_id = _trusted_peer_node_id(db, peer_config)
            if trusted_node_id is not None and trusted_node_id != remote_node_id:
                raise HTTPException(
                    status_code=409,
                    detail="Peer identity changed; confirm trust before syncing.",
                )
            if trusted_node_id is None:
                raise HTTPException(
                    status_code=409,
                    detail="Trust this peer before starting sync.",
                )
        except HTTPException:
            raise
        except Exception as error:
            raise HTTPException(
                status_code=502, detail=f"Could not preview peer sync: {error}"
            ) from error

        _purge_old_sync_sessions(db)
        active_sessions = db.scalars(
            select(SyncSession)
            .where(
                SyncSession.peer_node_id == remote_node_id,
                SyncSession.remote_url == remote_url,
                SyncSession.state.in_(
                    (
                        "seeding",
                        "discovering",
                        "conflicts",
                        "ready",
                        "applying_incoming",
                        "applying_assets",
                        "applying_outgoing",
                    )
                ),
            )
            .order_by(SyncSession.created_at.desc())
        ).all()
        local_peer = db.get(SyncPeerState, remote_node_id)
        for existing in active_sessions:
            existing_data = _sync_session_data(existing)
            if (
                existing_data.get("catalog_manifest_protocol")
                != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
            ):
                existing.state = "stale"
                _coordinate_peer_lease(
                    db,
                    peer_config,
                    remote_node_id,
                    local_node_id,
                    existing.id,
                    "release",
                )
                db.commit()
                continue
            if existing.state in {"seeding", "discovering"} and (
                existing_data.get("conflict_policy_version")
                != _SYNC_CONFLICT_POLICY_VERSION
            ):
                existing_data["conflict_policy_version"] = (
                    _SYNC_CONFLICT_POLICY_VERSION
                )
                _save_sync_session_data(existing, existing_data)
                db.commit()
            if existing.state in {"conflicts", "ready"} and (
                existing_data.get("conflict_policy_version")
                != _SYNC_CONFLICT_POLICY_VERSION
            ):
                existing.state = "stale"
                _coordinate_peer_lease(
                    db,
                    peer_config,
                    remote_node_id,
                    local_node_id,
                    existing.id,
                    "release",
                )
                continue
            try:
                lease = _coordinate_peer_lease(
                    db,
                    peer_config,
                    remote_node_id,
                    local_node_id,
                    existing.id,
                    "renew",
                )
            except (RuntimeError, ValueError) as error:
                raise HTTPException(
                    status_code=502, detail=f"Could not renew sync lease: {error}"
                ) from error
            if not lease["acquired"]:
                raise HTTPException(
                    status_code=409,
                    detail="The peer is coordinating another sync session.",
                )
            if existing.state.startswith("applying_"):
                return _sync_preview_response(existing)
            if existing.state == "seeding":
                return _sync_preview_response(existing)
            progress = existing_data["progress"]
            if (
                local_sequence != existing.local_sequence
                or int(remote_identity["sequence"]) != existing.remote_sequence
                or int(remote_identity["received_sequence"])
                != existing.remote_received_local_sequence
                or (local_peer.received_sequence if local_peer else 0)
                != progress["incoming_start"]
            ):
                existing.state = "stale"
                _coordinate_peer_lease(
                    db,
                    peer_config,
                    remote_node_id,
                    local_node_id,
                    existing.id,
                    "release",
                )
                continue
            return _sync_preview_response(existing)

        peer = db.get(SyncPeerState, remote_node_id)
        starting_received_sequence = peer.received_sequence if peer else 0
        session_id = uuid4()
        try:
            lease = _coordinate_peer_lease(
                db,
                peer_config,
                remote_node_id,
                local_node_id,
                session_id,
                "acquire",
            )
        except (RuntimeError, ValueError) as error:
            raise HTTPException(
                status_code=502, detail=f"Could not acquire sync lease: {error}"
            ) from error
        if not lease["acquired"]:
            raise HTTPException(
                status_code=409,
                detail="The peer is coordinating another sync session.",
            )
        summary = {
            "counts": {
                "incoming_changes": 0,
                "outgoing_changes": 0,
                "incoming_photos": 0,
                "incoming_fingerprints": 0,
                "incoming_unsupported_files": 0,
                "incoming_deletions": 0,
                "conflicts_count": 0,
            },
            "conflict_policy_version": _SYNC_CONFLICT_POLICY_VERSION,
            "catalog_manifest_protocol": SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION,
            "progress": {
                "local_seed": {"processed": 0, "total": 0},
                "remote_seed": {"processed": 0, "total": 0},
                "incoming_start": starting_received_sequence,
                "incoming_cursor": starting_received_sequence,
                "incoming_processed": 0,
                "outgoing_start": int(remote_identity["received_sequence"]),
                "outgoing_cursor": int(remote_identity["received_sequence"]),
                "outgoing_processed": 0,
                "conflict_cursor": 0,
                "conflict_processed": 0,
                "incoming_apply_cursor": 0,
                "assets_apply_cursor": 0,
                "outgoing_apply_cursor": int(remote_identity["received_sequence"]),
                "incoming_apply_processed": 0,
                "incoming_apply_total": 0,
                "assets_apply_processed": 0,
                "assets_apply_total": 0,
                "outgoing_apply_processed": 0,
                "outgoing_apply_total": 0,
                "manifest_cursor": None,
                "manifest_total": 0,
                "manifest_processed": 0,
                "manifest_complete": False,
                "local_manifest_cursor": None,
                "local_manifest_total": 0,
                "local_manifest_processed": 0,
                "merge_apply_cursor": 0,
                "merge_apply_processed": 0,
                "merge_apply_total": 0,
                "outgoing_merge_cursor": 0,
                "remote_expected_sequence": 0,
            },
        }
        sync_session = SyncSession(
            id=session_id,
            peer_node_id=remote_node_id,
            remote_url=remote_url,
            local_sequence=0,
            remote_sequence=0,
            remote_received_local_sequence=int(remote_identity["received_sequence"]),
            state="seeding",
            summary=json.dumps(summary, separators=(",", ":"), sort_keys=True),
        )
        db.add(sync_session)
        db.commit()
        return _sync_preview_response(sync_session)


def _advance_catalog_sync_preview_once(
    session_id: UUID,
    token: str,
) -> dict:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state in {"ready", "complete"}:
            return _sync_preview_response(sync_session)
        if sync_session.state == "stale":
            raise HTTPException(
                status_code=409,
                detail="The catalog changed during preview; start a new preview.",
            )
        local_node_id, _ = node_identity(db)
        db.commit()
        data = _sync_session_data(sync_session)
        progress = data["progress"]
        counts = data["counts"]

        if sync_session.state == "seeding":
            if not progress["local_seed"].get("complete"):
                progress["local_seed"] = seed_catalog_batch(
                    db, _SYNC_PREVIEW_BATCH_SIZE
                )
                _save_sync_session_data(sync_session, data)
                db.commit()
            elif not progress["remote_seed"].get("complete"):
                try:
                    remote_seed = remote_request(
                        sync_session.remote_url,
                        token,
                        "/api/sync/seed",
                        requester_node_id=local_node_id,
                        method="POST",
                    )
                except Exception as error:
                    raise HTTPException(
                        status_code=502,
                        detail=f"Could not seed peer catalog: {error}",
                    ) from error
                if (
                    not isinstance(remote_seed, dict)
                    or not isinstance(remote_seed.get("complete"), bool)
                    or not isinstance(remote_seed.get("phase"), str)
                    or remote_seed.get("phase")
                    not in {"photos", "unsupported", "complete"}
                    or remote_seed["complete"]
                    != (remote_seed["phase"] == "complete")
                    or not isinstance(remote_seed.get("processed"), int)
                    or isinstance(remote_seed.get("processed"), bool)
                    or remote_seed["processed"] < 0
                    or not isinstance(remote_seed.get("total"), int)
                    or isinstance(remote_seed.get("total"), bool)
                    or remote_seed["total"] < remote_seed["processed"]
                ):
                    raise HTTPException(
                        status_code=502,
                        detail="Peer returned invalid catalog seed progress",
                    )
                progress["remote_seed"] = remote_seed
                _save_sync_session_data(sync_session, data)
                db.commit()
            if progress["local_seed"].get("complete") and progress[
                "remote_seed"
            ].get("complete"):
                local_node_id, local_sequence = node_identity(db)
                db.commit()
                try:
                    remote_identity = _remote_sync_identity(
                        sync_session.remote_url, token, local_node_id
                    )
                except Exception as error:
                    raise HTTPException(
                        status_code=502,
                        detail=f"Could not snapshot peer catalog: {error}",
                    ) from error
                if UUID(remote_identity["node_id"]) != sync_session.peer_node_id:
                    raise HTTPException(
                        status_code=409,
                        detail="Peer identity changed while seeding the catalog.",
                    )
                if (
                    remote_identity.get("catalog_manifest_protocol")
                    != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
                ):
                    raise HTTPException(
                        status_code=409,
                        detail=(
                            "The peer no longer supports catalog-manifest sync; "
                            "update both installations before syncing."
                        ),
                    )
                peer = db.get(SyncPeerState, sync_session.peer_node_id)
                incoming_start = peer.received_sequence if peer else 0
                sync_session.local_sequence = local_sequence
                sync_session.remote_sequence = int(remote_identity["sequence"])
                sync_session.remote_received_local_sequence = int(
                    remote_identity["received_sequence"]
                )
                progress.update(
                    incoming_start=incoming_start,
                    incoming_cursor=incoming_start,
                    outgoing_start=sync_session.remote_received_local_sequence,
                    outgoing_cursor=sync_session.remote_received_local_sequence,
                    outgoing_apply_cursor=sync_session.remote_received_local_sequence,
                    local_manifest_total=(
                        db.scalar(
                            select(func.count()).select_from(SyncEntityState)
                        )
                        or 0
                    ),
                    remote_expected_sequence=sync_session.remote_sequence,
                )
                sync_session.state = "discovering"
                _save_sync_session_data(sync_session, data)
                db.commit()
        elif sync_session.state == "discovering":
            if (
                data.get("catalog_manifest_protocol")
                == SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
            ):
                _advance_manifest_preview_once(
                    db, sync_session, data, local_node_id, token
                )
                return _sync_preview_response(sync_session)
            incoming_cursor = progress["incoming_cursor"]
            if incoming_cursor < sync_session.remote_sequence:
                query = urlencode(
                    {
                        "after": incoming_cursor,
                        "limit": _SYNC_PREVIEW_BATCH_SIZE,
                        "through": sync_session.remote_sequence,
                    }
                )
                try:
                    page = remote_request(
                        sync_session.remote_url,
                        token,
                        f"/api/sync/changes?{query}",
                        requester_node_id=local_node_id,
                    )
                except Exception as error:
                    raise HTTPException(
                        status_code=502,
                        detail=f"Could not fetch peer changes: {error}",
                    ) from error
                if (
                    not isinstance(page, dict)
                    or page.get("node_id") != str(sync_session.peer_node_id)
                ):
                    raise HTTPException(
                        status_code=502,
                        detail="Peer returned changes for an unexpected sync identity",
                    )
                page_sequence = page.get("sequence")
                if (
                    not isinstance(page_sequence, int)
                    or isinstance(page_sequence, bool)
                    or page_sequence < 0
                ):
                    raise HTTPException(
                        status_code=502,
                        detail="Peer returned an invalid sync change cursor",
                    )
                if page_sequence < sync_session.remote_sequence:
                    raise HTTPException(
                        status_code=502,
                        detail="Peer sync cursor is behind the preview snapshot",
                    )
                raw_changes = page.get("changes")
                if (
                    not isinstance(raw_changes, list)
                    or len(raw_changes) > _SYNC_PREVIEW_BATCH_SIZE
                    or any(not isinstance(raw, dict) for raw in raw_changes)
                ):
                    raise HTTPException(
                        status_code=502,
                        detail="Peer returned an invalid sync change page",
                    )
                try:
                    incoming = [
                        change
                        for raw in raw_changes
                        if (
                            change := change_from_dict(raw)
                        )["sequence"]
                        <= sync_session.remote_sequence
                    ]
                except (TypeError, ValueError) as error:
                    raise HTTPException(
                        status_code=502,
                        detail=f"Peer returned invalid sync changes: {error}",
                    ) from error
                expected_sequence = incoming_cursor + 1
                for change in incoming:
                    if change["sequence"] != expected_sequence:
                        raise HTTPException(
                            status_code=502,
                            detail="Peer returned an incomplete sync change page",
                        )
                    expected_sequence += 1
                if incoming:
                    next_cursor = max(change["sequence"] for change in incoming)
                    _store_sync_change_page(
                        db, sync_session, "incoming", incoming, counts
                    )
                    progress["incoming_cursor"] = next_cursor
                    progress["incoming_processed"] += len(incoming)
                else:
                    raise HTTPException(
                        status_code=502,
                        detail="Peer returned no changes before the snapshot cursor",
                    )

            elif progress["outgoing_cursor"] < sync_session.local_sequence:
                outgoing_cursor = progress["outgoing_cursor"]
                outgoing = read_change_page(
                    db,
                    outgoing_cursor,
                    _SYNC_PREVIEW_BATCH_SIZE,
                    sync_session.local_sequence,
                )
                if outgoing:
                    expected_sequence = outgoing_cursor + 1
                    for change in outgoing:
                        if change["sequence"] != expected_sequence:
                            raise HTTPException(
                                status_code=500,
                                detail="Local sync journal has a sequence gap",
                            )
                        expected_sequence += 1
                    _store_sync_change_page(
                        db, sync_session, "outgoing", outgoing, counts
                    )
                    progress["outgoing_cursor"] = max(
                        change["sequence"] for change in outgoing
                    )
                    progress["outgoing_processed"] += len(outgoing)
                else:
                    raise HTTPException(
                        status_code=500,
                        detail="Local sync journal ended before the snapshot cursor",
                    )

            if (
                progress["incoming_cursor"] >= sync_session.remote_sequence
                and progress["outgoing_cursor"] >= sync_session.local_sequence
            ):
                sync_session.state = "conflicts"
            _save_sync_session_data(sync_session, data)
            db.commit()
        elif sync_session.state == "conflicts":
            incoming_rows = db.scalars(
                select(SyncSessionChange)
                .where(
                    SyncSessionChange.session_id == session_id,
                    SyncSessionChange.direction == "incoming",
                    SyncSessionChange.id > progress["conflict_cursor"],
                )
                .order_by(SyncSessionChange.id)
                .limit(_SYNC_PREVIEW_BATCH_SIZE)
            ).all()
            for row in incoming_rows:
                change = json.loads(row.payload)
                conflict = _sync_conflict(
                    change["entity_key"],
                    current_change(db, change["entity_key"]),
                    change,
                )
                if conflict is not None:
                    db.add(
                        SyncSessionChange(
                            session_id=session_id,
                            direction="conflict",
                            entity_key=conflict.entity_key,
                            entity_key_digest=entity_key_digest(conflict.entity_key),
                            sequence=row.sequence,
                            payload=conflict.model_dump_json(),
                        )
                    )
                    counts["conflicts_count"] += 1
            if incoming_rows:
                progress["conflict_cursor"] = incoming_rows[-1].id
                progress["conflict_processed"] += len(incoming_rows)
            if len(incoming_rows) < _SYNC_PREVIEW_BATCH_SIZE:
                sync_session.state = "ready"
            _save_sync_session_data(sync_session, data)
            db.commit()
        else:
            raise HTTPException(
                status_code=409,
                detail=f"Sync preview cannot advance from state {sync_session.state}.",
            )

        return _sync_preview_response(sync_session)


@app.post(
    "/api/sync/{session_id}/preview-step",
    response_model=SyncPreviewProgress,
)
def advance_catalog_sync_preview(
    session_id: UUID,
    _token: str = Depends(_require_sync_control_token),
) -> SyncPreviewProgress:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state == "complete":
            return _sync_preview_response(sync_session)
        token = _sync_peer_for_session(db, sync_session).token.get_secret_value()
    _require_sync_session_lease(session_id)
    deadline = monotonic() + _SYNC_ADVANCE_TIME_BUDGET_SECONDS
    progress = _advance_catalog_sync_preview_once(session_id, token)
    for _ in range(1, _SYNC_ADVANCE_STEPS_PER_REQUEST):
        if (
            progress["state"] not in {"seeding", "discovering", "conflicts"}
            or monotonic() >= deadline
        ):
            break
        progress = _advance_catalog_sync_preview_once(session_id, token)
    return progress


@app.get("/api/sync/{session_id}/conflicts", response_model=SyncConflictPage)
def sync_conflict_page(
    session_id: UUID,
    after: int = Query(default=0, ge=0),
    limit: int = Query(default=_SYNC_CONFLICT_PAGE_SIZE, ge=1, le=50),
    _token: str = Depends(_require_sync_control_token),
) -> SyncConflictPage:
    _require_sync_session_lease(session_id)
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state != "ready":
            raise HTTPException(
                status_code=409,
                detail="Conflicts are available after preview completes.",
            )
        rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == session_id,
                SyncSessionChange.direction == "conflict",
                SyncSessionChange.id > after,
            )
            .order_by(SyncSessionChange.id)
            .limit(limit + 1)
        ).all()
        has_more = len(rows) > limit
        rows = rows[:limit]
        digests = [row.entity_key_digest for row in rows]
        choices = (
            db.scalars(
                select(SyncSessionChange).where(
                    SyncSessionChange.session_id == session_id,
                    SyncSessionChange.direction == "resolution",
                    SyncSessionChange.entity_key_digest.in_(digests),
                )
            ).all()
            if digests
            else []
        )
        choice_by_digest = {
            row.entity_key_digest: json.loads(row.payload)["resolution"]
            for row in choices
        }
        conflicts = []
        for row in rows:
            value = json.loads(row.payload)
            value["resolution"] = choice_by_digest.get(row.entity_key_digest)
            conflicts.append(SyncConflictEntry.model_validate(value))
        data = _sync_session_data(sync_session)
        resolved_count = db.scalar(
            select(func.count()).select_from(SyncSessionChange).where(
                SyncSessionChange.session_id == session_id,
                SyncSessionChange.direction == "resolution",
            )
        )
        return SyncConflictPage(
            conflicts=conflicts,
            next_cursor=rows[-1].id if has_more and rows else None,
            total=data["counts"]["conflicts_count"],
            resolved_count=resolved_count or 0,
        )


@app.put("/api/sync/{session_id}/resolutions")
def save_sync_resolutions(
    session_id: UUID,
    request: SyncResolutionBatch,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    if len({item.entity_key for item in request.resolutions}) != len(
        request.resolutions
    ):
        raise HTTPException(status_code=422, detail="Duplicate conflict resolution.")
    _require_sync_session_lease(session_id)
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state != "ready":
            raise HTTPException(
                status_code=409, detail="Conflict choices are locked after apply starts."
            )
        for item in request.resolutions:
            digest = entity_key_digest(item.entity_key)
            conflict = db.scalar(
                select(SyncSessionChange).where(
                    SyncSessionChange.session_id == session_id,
                    SyncSessionChange.direction == "conflict",
                    SyncSessionChange.entity_key_digest == digest,
                )
            )
            if conflict is None or conflict.entity_key != item.entity_key:
                raise HTTPException(
                    status_code=422,
                    detail=f"Unknown sync conflict: {item.entity_key}",
                )
            choice = db.scalar(
                select(SyncSessionChange).where(
                    SyncSessionChange.session_id == session_id,
                    SyncSessionChange.direction == "resolution",
                    SyncSessionChange.entity_key_digest == digest,
                )
            )
            payload = json.dumps(
                {"resolution": item.resolution}, separators=(",", ":")
            )
            if choice is None:
                db.add(
                    SyncSessionChange(
                        session_id=session_id,
                        direction="resolution",
                        entity_key=item.entity_key,
                        entity_key_digest=digest,
                        sequence=0,
                        payload=payload,
                    )
                )
            else:
                if choice.entity_key != item.entity_key:
                    raise RuntimeError("Sync entity-key digest collision")
                choice.payload = payload
        db.commit()
        data = _sync_session_data(sync_session)
        resolved_count = db.scalar(
            select(func.count()).select_from(SyncSessionChange).where(
                SyncSessionChange.session_id == session_id,
                SyncSessionChange.direction == "resolution",
            )
        )
        return {
            "resolved_count": resolved_count or 0,
            "conflicts_count": data["counts"]["conflicts_count"],
        }


def _finish_manifest_sync(
    db, sync_session: SyncSession, data: dict, local_node_id: UUID, token: str
) -> dict:
    progress = data["progress"]
    _, local_sequence = node_identity(db)
    if local_sequence != progress["local_expected_sequence"]:
        raise HTTPException(
            status_code=409,
            detail="The local catalog changed during sync apply; preview sync again.",
        )
    try:
        result = remote_request(
            sync_session.remote_url,
            token,
            "/api/sync/reconcile/complete",
            method="POST",
            requester_node_id=local_node_id,
            body={
                "sender_node_id": str(local_node_id),
                "session_id": str(sync_session.id),
                "sender_sequence": local_sequence,
                "expected_sequence": progress["remote_expected_sequence"],
            },
        )
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"Could not commit the peer sync baseline: {error}",
        ) from error
    remote_sequence = result.get("node_sequence") if isinstance(result, dict) else None
    acknowledged_sequence = (
        result.get("received_sequence") if isinstance(result, dict) else None
    )
    if (
        not isinstance(remote_sequence, int)
        or isinstance(remote_sequence, bool)
        or remote_sequence != progress["remote_expected_sequence"]
        or not isinstance(acknowledged_sequence, int)
        or isinstance(acknowledged_sequence, bool)
        or acknowledged_sequence < local_sequence
    ):
        raise HTTPException(
            status_code=502,
            detail="Peer did not acknowledge the completed sync baseline.",
        )
    peer = db.get(SyncPeerState, sync_session.peer_node_id)
    if peer is None:
        peer = SyncPeerState(node_id=sync_session.peer_node_id)
        db.add(peer)
    peer.received_sequence = max(peer.received_sequence or 0, remote_sequence)
    peer.sent_sequence = max(peer.sent_sequence or 0, local_sequence)
    sync_session.state = "complete"
    data["completed_at"] = utc_now().isoformat()
    _save_sync_session_data(sync_session, data)
    db.commit()
    return {
        "status": "complete",
        "phase": "complete",
        "processed": data["counts"]["incoming_changes"],
        "total": data["counts"]["incoming_changes"],
        "message": "Catalog sync completed.",
    }


def _apply_manifest_catalog_sync_once(
    db,
    sync_session: SyncSession,
    data: dict,
    token: str,
) -> dict:
    progress = data["progress"]
    db.scalar(select(SyncNode).where(SyncNode.id == 1).with_for_update())
    local_node_id, local_sequence = node_identity(db)
    if sync_session.state == "ready":
        if local_sequence != sync_session.local_sequence:
            raise HTTPException(
                status_code=409,
                detail="The local catalog changed after preview; preview sync again.",
            )
        peer = db.get(SyncPeerState, sync_session.peer_node_id)
        if (peer.received_sequence if peer else 0) != progress["incoming_start"]:
            raise HTTPException(
                status_code=409,
                detail="The local peer cursor changed after preview; preview sync again.",
            )
        remote_identity = _remote_sync_identity(
            sync_session.remote_url, token, local_node_id
        )
        if (
            UUID(remote_identity["node_id"]) != sync_session.peer_node_id
            or int(remote_identity["sequence"]) != sync_session.remote_sequence
            or int(remote_identity["received_sequence"])
            != sync_session.remote_received_local_sequence
            or remote_identity.get("catalog_manifest_protocol")
            != SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
        ):
            raise HTTPException(
                status_code=409,
                detail="The peer changed after preview; preview sync again.",
            )
        resolution_count = db.scalar(
            select(func.count()).select_from(SyncSessionChange).where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "resolution",
            )
        )
        if data["counts"]["conflicts_count"] != (resolution_count or 0):
            raise HTTPException(
                status_code=422,
                detail="Choose a local or peer version for every sync conflict.",
            )
        sync_session.state = "applying_incoming"
        progress["incoming_apply_cursor"] = 0
        progress["incoming_photo_cursor"] = 0
        progress["incoming_apply_processed"] = 0
        progress["incoming_apply_total"] = data["counts"]["incoming_changes"]
        progress["merge_apply_cursor"] = 0
        progress["merge_apply_processed"] = 0
        progress["merge_apply_total"] = db.scalar(
            select(func.count()).select_from(SyncSessionChange).where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "merge",
            )
        ) or 0
        progress["apply_subphase"] = "incoming"
        progress["local_expected_sequence"] = local_sequence
        progress["remote_expected_sequence"] = sync_session.remote_sequence
        _save_sync_session_data(sync_session, data)
        db.commit()
        return _sync_apply_progress_response(sync_session, data)

    if local_sequence != progress["local_expected_sequence"]:
        raise HTTPException(
            status_code=409,
            detail="The local catalog changed during sync apply; preview sync again.",
        )

    if sync_session.state == "applying_incoming":
        incoming_photo_rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "incoming",
                SyncSessionChange.entity_key.startswith("photo:"),
                SyncSessionChange.id > progress.get("incoming_photo_cursor", 0),
            )
            .order_by(SyncSessionChange.id)
            .limit(_SYNC_APPLY_BATCH_SIZE)
        ).all()
        incoming_rows = incoming_photo_rows
        incoming_photo_batch = bool(incoming_photo_rows)
        if not incoming_rows:
            incoming_rows = db.scalars(
                select(SyncSessionChange)
                .where(
                    SyncSessionChange.session_id == sync_session.id,
                    SyncSessionChange.direction == "incoming",
                    ~SyncSessionChange.entity_key.startswith("photo:"),
                    SyncSessionChange.id > progress["incoming_apply_cursor"],
                )
                .order_by(SyncSessionChange.id)
                .limit(_SYNC_APPLY_BATCH_SIZE)
            ).all()
        if incoming_rows:
            digests = [row.entity_key_digest for row in incoming_rows]
            conflict_rows = db.scalars(
                select(SyncSessionChange).where(
                    SyncSessionChange.session_id == sync_session.id,
                    SyncSessionChange.direction == "conflict",
                    SyncSessionChange.entity_key_digest.in_(digests),
                )
            ).all()
            resolution_rows = db.scalars(
                select(SyncSessionChange).where(
                    SyncSessionChange.session_id == sync_session.id,
                    SyncSessionChange.direction == "resolution",
                    SyncSessionChange.entity_key_digest.in_(digests),
                )
            ).all()
            conflicts_by_digest = {
                row.entity_key_digest: row for row in conflict_rows
            }
            choices_by_digest = {
                row.entity_key_digest: json.loads(row.payload)["resolution"]
                for row in resolution_rows
            }
            sync_peer_id: str | None = None
            affected_photo_paths: set[str] = set()
            db.info["catalog_sync_importing"] = True
            try:
                for row in incoming_rows:
                    change = change_from_dict(json.loads(row.payload))
                    local = current_change(db, change["entity_key"])
                    relation = compare_versions(
                        local["version"] if local else {}, change["version"]
                    )
                    if row.entity_key_digest in conflicts_by_digest:
                        choice = choices_by_digest.get(row.entity_key_digest)
                        if choice is None or local is None:
                            raise HTTPException(
                                status_code=409,
                                detail="A saved sync conflict resolution is missing.",
                            )
                        if choice == "remote":
                            if (
                                change["entity_type"] == "photo"
                                and not change["deleted"]
                            ):
                                sync_peer_id = (
                                    sync_peer_id
                                    or _sync_peer_for_session(db, sync_session).id
                                )
                            _apply_synced_domain_change(
                                db, change, sync_peer_id, affected_photo_paths
                            )
                            append_resolved_change(db, change, local, change)
                            if change["entity_type"] == "photo" and not change["deleted"]:
                                row.direction = "assets"
                        else:
                            append_resolved_change(db, local, local, change)
                    elif relation == "remote":
                        if (
                            change["entity_type"] == "photo"
                            and not change["deleted"]
                        ):
                            sync_peer_id = (
                                sync_peer_id
                                or _sync_peer_for_session(db, sync_session).id
                            )
                        _apply_synced_domain_change(
                            db, change, sync_peer_id, affected_photo_paths
                        )
                        append_imported_change(db, change)
                        if change["entity_type"] == "photo" and not change["deleted"]:
                            row.direction = "assets"
                    elif relation in {"concurrent", "equal"}:
                        same_content = (
                            local is not None
                            and local["deleted"] == change["deleted"]
                            and content_digest(local) == content_digest(change)
                        )
                        if not same_content:
                            raise HTTPException(
                                status_code=409,
                                detail=(
                                    "Catalog conflict was not included in preview: "
                                    f"{change['entity_key']}"
                                ),
                            )
                        state = db.get(SyncEntityState, change["entity_key"])
                        if state is not None and local is not None:
                            state.version = json.dumps(
                                merge_version_vectors(local["version"], change["version"]),
                                separators=(",", ":"),
                                sort_keys=True,
                            )
                if incoming_photo_batch:
                    progress["incoming_photo_cursor"] = incoming_rows[-1].id
                else:
                    progress["incoming_apply_cursor"] = incoming_rows[-1].id
                progress["incoming_apply_processed"] += len(incoming_rows)
                _, progress["local_expected_sequence"] = node_identity(db)
                _save_sync_session_data(sync_session, data)
                db.commit()
                if affected_photo_paths:
                    mark_source_inventory_stale(
                        control_redis, affected_photo_paths
                    )
            finally:
                db.info.pop("catalog_sync_importing", None)
            return _sync_apply_progress_response(sync_session, data)

        merge_rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "merge",
                SyncSessionChange.id > progress["merge_apply_cursor"],
            )
            .order_by(SyncSessionChange.id)
            .limit(_SYNC_PREVIEW_BATCH_SIZE)
        ).all()
        if merge_rows:
            progress["apply_subphase"] = "versions"
        for row in merge_rows:
            merge = json.loads(row.payload)
            local = current_change(db, merge["entity_key"])
            if (
                local is None
                or local["deleted"] != merge["deleted"]
                or content_digest(local) != merge["content_digest"]
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Catalog state changed during version reconciliation: "
                        f"{merge['entity_key']}"
                    ),
                )
            state = db.get(SyncEntityState, merge["entity_key"])
            if state is not None:
                state.version = json.dumps(
                    merge_version_vectors(local["version"], merge["version"]),
                    separators=(",", ":"),
                    sort_keys=True,
                )
        if merge_rows:
            progress["merge_apply_cursor"] = merge_rows[-1].id
            progress["merge_apply_processed"] += len(merge_rows)
            _, progress["local_expected_sequence"] = node_identity(db)
            _save_sync_session_data(sync_session, data)
            db.commit()
            return _sync_apply_progress_response(sync_session, data)
        _start_sync_asset_apply(db, sync_session, progress)
        _save_sync_session_data(sync_session, data)
        db.commit()
        return _sync_apply_progress_response(sync_session, data)

    if sync_session.state == "applying_assets":
        asset_rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "assets",
                SyncSessionChange.id > progress["assets_apply_cursor"],
            )
            .order_by(SyncSessionChange.id)
            .limit(_SYNC_APPLY_BATCH_SIZE)
        ).all()
        entries = [
            change
            for row in asset_rows
            if (change := json.loads(row.payload))["entity_type"] == "photo"
            and not change["deleted"]
        ]
        if entries:
            _transfer_incoming_previews(
                sync_session.remote_url,
                token,
                _preview_mappings(entries),
                local_node_id,
            )
        if asset_rows:
            progress["assets_apply_cursor"] = asset_rows[-1].id
            progress["assets_apply_processed"] += len(asset_rows)
        if len(asset_rows) < _SYNC_APPLY_BATCH_SIZE:
            sync_session.state = "applying_outgoing"
        _save_sync_session_data(sync_session, data)
        db.commit()
        return _sync_apply_progress_response(sync_session, data)

    if sync_session.state == "applying_outgoing":
        outgoing_photo_rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "outgoing",
                SyncSessionChange.entity_key.startswith("photo:"),
                SyncSessionChange.id > progress.get("outgoing_photo_cursor", 0),
            )
            .order_by(SyncSessionChange.id)
            .limit(_SYNC_APPLY_BATCH_SIZE)
        ).all()
        outgoing_rows = outgoing_photo_rows
        outgoing_photo_batch = bool(outgoing_photo_rows)
        if not outgoing_rows:
            outgoing_rows = db.scalars(
                select(SyncSessionChange)
                .where(
                    SyncSessionChange.session_id == sync_session.id,
                    SyncSessionChange.direction == "outgoing",
                    ~SyncSessionChange.entity_key.startswith("photo:"),
                    SyncSessionChange.id > progress["outgoing_apply_cursor"],
                )
                .order_by(SyncSessionChange.id)
                .limit(_SYNC_APPLY_BATCH_SIZE)
            ).all()
        merge_rows = db.scalars(
            select(SyncSessionChange)
            .where(
                SyncSessionChange.session_id == sync_session.id,
                SyncSessionChange.direction == "merge",
                SyncSessionChange.id > progress["outgoing_merge_cursor"],
            )
            .order_by(SyncSessionChange.id)
            .limit(_SYNC_PREVIEW_BATCH_SIZE)
        ).all()
        states = [
            SyncStateSnapshot.model_validate(
                _manifest_state_snapshot(db, row.entity_key)
            )
            for row in outgoing_rows
        ]
        merges = []
        for row in merge_rows:
            merge = json.loads(row.payload)
            current = current_change(db, merge["entity_key"])
            if (
                current is None
                or current["deleted"] != merge["deleted"]
                or content_digest(current) != merge["content_digest"]
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Catalog state changed during version reconciliation: "
                        f"{merge['entity_key']}"
                    ),
                )
            merges.append(
                SyncVersionMerge(
                    entity_key=merge["entity_key"],
                    content_digest=merge["content_digest"],
                    deleted=merge["deleted"],
                    version=merge_version_vectors(current["version"], merge["version"]),
                )
            )
        if states or merges:
            conflict_digests = [row.entity_key_digest for row in outgoing_rows]
            if conflict_digests:
                conflict_rows = db.scalars(
                    select(SyncSessionChange).where(
                        SyncSessionChange.session_id == sync_session.id,
                        SyncSessionChange.direction == "conflict",
                        SyncSessionChange.entity_key_digest.in_(conflict_digests),
                    )
                ).all()
                resolution_rows = db.scalars(
                    select(SyncSessionChange).where(
                        SyncSessionChange.session_id == sync_session.id,
                        SyncSessionChange.direction == "resolution",
                        SyncSessionChange.entity_key_digest.in_(conflict_digests),
                    )
                ).all()
            else:
                conflict_rows = []
                resolution_rows = []
            conflicts_by_digest = {
                row.entity_key_digest: row for row in conflict_rows
            }
            choices_by_digest = {
                row.entity_key_digest: json.loads(row.payload)["resolution"]
                for row in resolution_rows
            }
            resolved_keys = [
                row.entity_key
                for row in outgoing_rows
                if row.entity_key_digest in conflicts_by_digest
                and choices_by_digest.get(row.entity_key_digest) == "local"
            ]
            current_state_cursor = (
                outgoing_rows[-1].id
                if outgoing_rows
                else (
                    progress.get("outgoing_photo_cursor", 0)
                    if outgoing_photo_batch
                    else progress["outgoing_apply_cursor"]
                )
            )
            next_out_cursor = current_state_cursor
            next_merge_cursor = (
                merge_rows[-1].id
                if merge_rows
                else progress["outgoing_merge_cursor"]
            )
            batch_scope = "photos" if outgoing_photo_batch else "other"
            batch_id = hashlib.sha256(
                f"{batch_scope}:{next_out_cursor}:{next_merge_cursor}".encode()
            ).hexdigest()[:32]
            batch = SyncStateApplyBatch(
                sender_node_id=local_node_id,
                session_id=sync_session.id,
                batch_id=batch_id,
                expected_sequence=progress["remote_expected_sequence"],
                states=states,
                merges=merges,
                resolved_entity_keys=resolved_keys,
            )
            try:
                result = remote_request(
                    sync_session.remote_url,
                    token,
                    "/api/sync/reconcile/apply",
                    method="POST",
                    requester_node_id=local_node_id,
                    body=batch.model_dump(mode="json"),
                )
            except Exception as error:
                raise HTTPException(
                    status_code=502,
                    detail=f"Could not reconcile peer catalog state: {error}",
                ) from error
            remote_sequence = (
                result.get("node_sequence") if isinstance(result, dict) else None
            )
            if (
                not isinstance(remote_sequence, int)
                or isinstance(remote_sequence, bool)
                or remote_sequence < progress["remote_expected_sequence"]
                or result.get("applied_states") != len(states)
                or result.get("applied_merges") != len(merges)
            ):
                raise HTTPException(
                    status_code=502,
                    detail="Peer did not acknowledge the complete state batch.",
                )
            if states:
                _send_outgoing_previews(
                    sync_session.remote_url,
                    token,
                    [state.model_dump(mode="json") for state in states],
                    local_node_id,
                )
            progress["remote_expected_sequence"] = remote_sequence
            if outgoing_rows:
                if outgoing_photo_batch:
                    progress["outgoing_photo_cursor"] = outgoing_rows[-1].id
                else:
                    progress["outgoing_apply_cursor"] = outgoing_rows[-1].id
            if merge_rows:
                progress["outgoing_merge_cursor"] = merge_rows[-1].id
            progress["outgoing_apply_processed"] += len(outgoing_rows) + len(merge_rows)
            _save_sync_session_data(sync_session, data)
            db.commit()
            if (
                outgoing_photo_batch
                or len(outgoing_rows) >= _SYNC_APPLY_BATCH_SIZE
                or len(merge_rows) >= _SYNC_PREVIEW_BATCH_SIZE
            ):
                return _sync_apply_progress_response(sync_session, data)

        return _finish_manifest_sync(
            db, sync_session, data, local_node_id, token
        )

    raise HTTPException(
        status_code=409,
        detail=f"Sync preview cannot advance from state {sync_session.state}.",
    )


def _apply_catalog_sync_once(
    session_id: UUID,
    request: SyncApplyRequest,
    token: str,
) -> dict:
    if not request.confirmed:
        raise HTTPException(
            status_code=422, detail="Explicit confirmation is required to apply sync."
        )
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state == "complete":
            return {
                "status": "complete",
                "phase": "complete",
                "message": "Sync was already applied.",
            }
        if sync_session.state not in {
            "ready",
            "applying_incoming",
            "applying_assets",
            "applying_outgoing",
        }:
            raise HTTPException(
                status_code=409,
                detail="Sync must finish preview before applying.",
            )
        data = _sync_session_data(sync_session)
        progress = data["progress"]
        try:
            local_node_id, local_sequence = node_identity(db)
            if (
                data.get("catalog_manifest_protocol")
                == SYNC_CATALOG_MANIFEST_PROTOCOL_VERSION
            ):
                return _apply_manifest_catalog_sync_once(
                    db, sync_session, data, token
                )
            if sync_session.state == "ready":
                if local_sequence != sync_session.local_sequence:
                    raise HTTPException(
                        status_code=409,
                        detail="The local catalog changed after preview; preview sync again.",
                    )
                peer = db.get(SyncPeerState, sync_session.peer_node_id)
                if (peer.received_sequence if peer else 0) != progress[
                    "incoming_start"
                ]:
                    raise HTTPException(
                        status_code=409,
                        detail="The local peer cursor changed after preview; preview sync again.",
                    )
                remote_identity = _remote_sync_identity(
                    sync_session.remote_url, token, local_node_id
                )
                if (
                    UUID(remote_identity["node_id"]) != sync_session.peer_node_id
                    or int(remote_identity["sequence"]) != sync_session.remote_sequence
                    or int(remote_identity["received_sequence"])
                    != sync_session.remote_received_local_sequence
                ):
                    raise HTTPException(
                        status_code=409,
                        detail="The peer changed after preview; preview sync again.",
                    )
                conflict_count = data["counts"]["conflicts_count"]
                resolution_count = db.scalar(
                    select(func.count()).select_from(SyncSessionChange).where(
                        SyncSessionChange.session_id == session_id,
                        SyncSessionChange.direction == "resolution",
                    )
                )
                if conflict_count != (resolution_count or 0):
                    raise HTTPException(
                        status_code=422,
                        detail="Choose a local or peer version for every sync conflict.",
                    )
                sync_session.state = "applying_incoming"
                progress["incoming_apply_cursor"] = 0
                progress["assets_apply_cursor"] = 0
                progress["outgoing_apply_cursor"] = (
                    sync_session.remote_received_local_sequence
                )
                progress["incoming_apply_processed"] = 0
                progress["incoming_apply_total"] = data["counts"][
                    "incoming_changes"
                ]
                progress["assets_apply_processed"] = 0
                progress["assets_apply_total"] = 0
                progress["outgoing_apply_processed"] = 0
                progress["outgoing_apply_total"] = 0
                if peer is None:
                    peer = SyncPeerState(
                        node_id=sync_session.peer_node_id,
                        received_sequence=progress["incoming_start"],
                        sent_sequence=sync_session.remote_received_local_sequence,
                    )
                    db.add(peer)
                else:
                    peer.sent_sequence = max(
                        peer.sent_sequence,
                        sync_session.remote_received_local_sequence,
                    )
                _save_sync_session_data(sync_session, data)
                db.commit()

            if sync_session.state == "applying_incoming":
                incoming_rows = db.scalars(
                    select(SyncSessionChange)
                    .where(
                        SyncSessionChange.session_id == session_id,
                        SyncSessionChange.direction == "incoming",
                        SyncSessionChange.id > progress["incoming_apply_cursor"],
                    )
                    .order_by(SyncSessionChange.id)
                    .limit(_SYNC_APPLY_BATCH_SIZE)
                ).all()
                if not incoming_rows:
                    _start_sync_asset_apply(db, sync_session, progress)
                    _save_sync_session_data(sync_session, data)
                    db.commit()
                else:
                    digests = [row.entity_key_digest for row in incoming_rows]
                    conflict_rows = db.scalars(
                        select(SyncSessionChange).where(
                            SyncSessionChange.session_id == session_id,
                            SyncSessionChange.direction == "conflict",
                            SyncSessionChange.entity_key_digest.in_(digests),
                        )
                    ).all()
                    resolution_rows = db.scalars(
                        select(SyncSessionChange).where(
                            SyncSessionChange.session_id == session_id,
                            SyncSessionChange.direction == "resolution",
                            SyncSessionChange.entity_key_digest.in_(digests),
                        )
                    ).all()
                    conflicts_by_digest = {
                        row.entity_key_digest: row for row in conflict_rows
                    }
                    resolutions_by_digest = {
                        row.entity_key_digest: json.loads(row.payload)["resolution"]
                        for row in resolution_rows
                    }
                    sync_peer_id: str | None = None
                    affected_photo_paths: set[str] = set()
                    db.info["catalog_sync_importing"] = True
                    try:
                        for row in incoming_rows:
                            change = json.loads(row.payload)
                            local = current_change(db, change["entity_key"])
                            relation = compare_versions(
                                local["version"] if local else {},
                                change["version"],
                            )
                            conflict = conflicts_by_digest.get(
                                row.entity_key_digest
                            )
                            if conflict is not None:
                                choice = resolutions_by_digest.get(
                                    row.entity_key_digest
                                )
                                if choice is None:
                                    raise HTTPException(
                                        status_code=422,
                                        detail="A sync conflict has no saved resolution.",
                                    )
                                selected = change if choice == "remote" else local
                                if selected is None:
                                    raise HTTPException(
                                        status_code=409,
                                        detail=(
                                            "Local conflict state disappeared: "
                                            f"{change['entity_key']}"
                                        ),
                                    )
                                if choice == "remote":
                                    if (
                                        change["entity_type"] == "photo"
                                        and not change["deleted"]
                                    ):
                                        sync_peer_id = (
                                            sync_peer_id
                                            or _sync_peer_for_session(
                                                db, sync_session
                                            ).id
                                        )
                                    _apply_synced_domain_change(
                                        db,
                                        change,
                                        sync_peer_id,
                                        affected_photo_paths,
                                    )
                                    row.direction = "assets"
                                elif (
                                    change["entity_type"] == "photo"
                                    and content_digest(local)
                                    == content_digest(change)
                                ):
                                    row.direction = "assets"
                                append_resolved_change(
                                    db, selected, local, change
                                )
                            elif relation == "remote":
                                if (
                                    change["entity_type"] == "photo"
                                    and not change["deleted"]
                                ):
                                    sync_peer_id = (
                                        sync_peer_id
                                        or _sync_peer_for_session(
                                            db, sync_session
                                        ).id
                                    )
                                _apply_synced_domain_change(
                                    db,
                                    change,
                                    sync_peer_id,
                                    affected_photo_paths,
                                )
                                append_imported_change(db, change)
                                if (
                                    change["entity_type"] == "photo"
                                    and not change["deleted"]
                                ):
                                    row.direction = "assets"
                            elif relation == "concurrent" and local is not None:
                                append_resolved_change(
                                    db, local, local, change
                                )
                        progress["incoming_apply_cursor"] = incoming_rows[-1].id
                        progress["incoming_apply_processed"] += len(incoming_rows)
                        if len(incoming_rows) < _SYNC_APPLY_BATCH_SIZE:
                            _start_sync_asset_apply(db, sync_session, progress)
                        _save_sync_session_data(sync_session, data)
                        db.commit()
                        if affected_photo_paths:
                            mark_source_inventory_stale(
                                control_redis, affected_photo_paths
                            )
                    finally:
                        db.info.pop("catalog_sync_importing", None)
            elif sync_session.state == "applying_assets":
                asset_rows = db.scalars(
                    select(SyncSessionChange)
                    .where(
                        SyncSessionChange.session_id == session_id,
                        SyncSessionChange.direction == "assets",
                        SyncSessionChange.id > progress["assets_apply_cursor"],
                    )
                    .order_by(SyncSessionChange.id)
                    .limit(_SYNC_APPLY_BATCH_SIZE)
                ).all()
                entries = [
                    change
                    for row in asset_rows
                    if (change := json.loads(row.payload))["entity_type"] == "photo"
                    and not change["deleted"]
                ]
                if entries:
                    _transfer_incoming_previews(
                        sync_session.remote_url,
                        token,
                        _preview_mappings(entries),
                        local_node_id,
                    )
                if asset_rows:
                    progress["assets_apply_cursor"] = asset_rows[-1].id
                    progress["assets_apply_processed"] += len(asset_rows)
                if len(asset_rows) < _SYNC_APPLY_BATCH_SIZE:
                    sync_session.state = "applying_outgoing"
                _save_sync_session_data(sync_session, data)
                db.commit()
            elif sync_session.state == "applying_outgoing":
                peer = db.get(SyncPeerState, sync_session.peer_node_id)
                if peer is None:
                    raise RuntimeError("Sync peer state disappeared during apply")
                outgoing_cursor = progress["outgoing_apply_cursor"]
                outgoing_snapshot = sync_session.outgoing_through_sequence or 0
                outgoing = read_change_page(
                    db,
                    outgoing_cursor,
                    _SYNC_APPLY_BATCH_SIZE,
                    sync_session.outgoing_through_sequence,
                )
                if outgoing:
                    expected_sequence = outgoing_cursor + 1
                    for change in outgoing:
                        if change["sequence"] != expected_sequence:
                            raise HTTPException(
                                status_code=500,
                                detail="Local sync journal has a sequence gap.",
                            )
                        expected_sequence += 1
                elif outgoing_cursor < outgoing_snapshot:
                    raise HTTPException(
                        status_code=500,
                        detail="Local sync journal ended before the snapshot cursor.",
                    )
                through_sequence = (
                    max(change["sequence"] for change in outgoing)
                    if outgoing
                    else outgoing_snapshot
                )
                if outgoing or peer.sent_sequence < through_sequence:
                    if not outgoing and peer.sent_sequence < through_sequence:
                        raise HTTPException(
                            status_code=500,
                            detail="Local sync send cursor is behind its journal.",
                        )
                    resolved_states_by_key: dict[str, SyncResolvedState] = {}
                    if outgoing:
                        digests = [
                            entity_key_digest(change["entity_key"])
                            for change in outgoing
                        ]
                        conflicts = db.scalars(
                            select(SyncSessionChange).where(
                                SyncSessionChange.session_id == session_id,
                                SyncSessionChange.direction == "conflict",
                                SyncSessionChange.entity_key_digest.in_(digests),
                            )
                        ).all()
                        resolutions = db.scalars(
                            select(SyncSessionChange).where(
                                SyncSessionChange.session_id == session_id,
                                SyncSessionChange.direction == "resolution",
                                SyncSessionChange.entity_key_digest.in_(digests),
                            )
                        ).all()
                        conflicts_by_digest = {
                            row.entity_key_digest: row for row in conflicts
                        }
                        resolutions_by_digest = {
                            row.entity_key_digest: row for row in resolutions
                        }
                        for change in outgoing:
                            entity_key = change["entity_key"]
                            digest = entity_key_digest(entity_key)
                            conflict = conflicts_by_digest.get(digest)
                            if conflict is None:
                                continue
                            if conflict.entity_key != entity_key:
                                raise RuntimeError("Sync entity-key digest collision")
                            if digest not in resolutions_by_digest:
                                raise HTTPException(
                                    status_code=422,
                                    detail=(
                                        "A sync conflict has no saved resolution."
                                    ),
                                )
                            resolved = current_change(db, entity_key)
                            if resolved is None:
                                raise HTTPException(
                                    status_code=409,
                                    detail=(
                                        "Resolved conflict state disappeared: "
                                        f"{entity_key}"
                                    ),
                                )
                            if content_digest(resolved) == content_digest(change):
                                continue
                            resolved_states_by_key[entity_key] = SyncResolvedState(
                                entity_key=entity_key,
                                entity_type=resolved["entity_type"],
                                payload=resolved["payload"],
                                version=resolved["version"],
                                deleted=resolved["deleted"],
                            )
                    result = remote_request(
                        sync_session.remote_url,
                        token,
                        "/api/sync/receive",
                        method="POST",
                        requester_node_id=local_node_id,
                        body={
                            "sender_node_id": str(local_node_id),
                            "through_sequence": through_sequence,
                            "changes": outgoing,
                            "resolved_states": [
                                state.model_dump(mode="json")
                                for state in resolved_states_by_key.values()
                            ],
                        },
                    )
                    acknowledged_sequence = result.get("received_sequence")
                    if (
                        not isinstance(acknowledged_sequence, int)
                        or isinstance(acknowledged_sequence, bool)
                        or acknowledged_sequence < through_sequence
                    ):
                        raise HTTPException(
                            status_code=502,
                            detail="Peer did not acknowledge the complete sync batch.",
                        )
                    _send_outgoing_previews(
                        sync_session.remote_url,
                        token,
                        outgoing,
                        local_node_id,
                    )
                    peer.sent_sequence = max(
                        peer.sent_sequence, acknowledged_sequence
                    )
                    progress["outgoing_apply_cursor"] = peer.sent_sequence
                    progress["outgoing_apply_processed"] += len(outgoing)
                if (
                    not outgoing
                    or through_sequence
                    >= (sync_session.outgoing_through_sequence or 0)
                ):
                    peer.received_sequence = max(
                        peer.received_sequence, sync_session.remote_sequence
                    )
                    sync_session.state = "complete"
                    data["completed_at"] = utc_now().isoformat()
                _save_sync_session_data(sync_session, data)
                db.commit()
                if sync_session.state == "complete":
                    return {
                        "status": "complete",
                        "phase": "complete",
                        "processed": data["counts"]["incoming_changes"],
                        "total": data["counts"]["incoming_changes"],
                        "message": "Catalog sync completed.",
                    }
            return _sync_apply_progress_response(sync_session, data)
        except HTTPException:
            raise
        except Exception as error:
            raise HTTPException(
                status_code=502, detail=f"Catalog sync did not finish: {error}"
            ) from error


def _run_catalog_sync_apply(
    session_id: UUID, request: SyncApplyRequest, token: str
) -> dict:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        is_complete = sync_session.state == "complete"
    if is_complete:
        _change_sync_session_lease(session_id, "release")
    else:
        _require_sync_session_lease(session_id)
    deadline = monotonic() + _SYNC_ADVANCE_TIME_BUDGET_SECONDS
    progress = _apply_catalog_sync_once(session_id, request, token)
    for _ in range(1, _SYNC_ADVANCE_STEPS_PER_REQUEST):
        if progress["status"] == "complete" or monotonic() >= deadline:
            break
        _require_sync_session_lease(session_id)
        progress = _apply_catalog_sync_once(session_id, request, token)
    if progress["status"] == "complete":
        _change_sync_session_lease(session_id, "release")
    return progress


@app.post("/api/sync/{session_id}/apply")
def apply_catalog_sync(
    session_id: UUID,
    request: SyncApplyRequest,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        token = _sync_peer_for_session(db, sync_session).token.get_secret_value()
    return _run_catalog_sync_apply(session_id, request, token)


@app.post("/api/sync/{session_id}/lease-renew")
def renew_sync_session_lease(
    session_id: UUID,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    _require_sync_session_lease(session_id)
    return {"renewed": True}


@app.post("/api/sync/{session_id}/cancel")
def cancel_catalog_sync(
    session_id: UUID,
    _token: str = Depends(_require_sync_control_token),
) -> dict:
    with SessionLocal() as db:
        sync_session = db.get(SyncSession, session_id)
        if sync_session is None:
            raise HTTPException(status_code=404, detail="Sync preview not found")
        if sync_session.state.startswith("applying_"):
            raise HTTPException(
                status_code=409,
                detail="An apply already in progress cannot be cancelled.",
            )
        if sync_session.state == "complete":
            return {"status": "complete"}
        sync_session.state = "cancelled"
        db.commit()
    _change_sync_session_lease(session_id, "release")
    return {"status": "cancelled"}


@app.get("/api/settings/exclusions", response_model=ExclusionPatternSettings)
def get_exclusions() -> ExclusionPatternSettings:
    with SessionLocal() as db:
        return ExclusionPatternSettings(patterns=_get_exclusion_patterns(db))


@app.put("/api/settings/exclusions", response_model=ExclusionPatternSettings)
def update_exclusions(request: ExclusionPatterns) -> ExclusionPatternSettings:
    with SessionLocal() as db:
        setting = db.get(AppSetting, EXCLUSION_SETTING_KEY)
        value = "\n".join(request.patterns)
        if setting is None:
            setting = AppSetting(key=EXCLUSION_SETTING_KEY, value=value)
            db.add(setting)
        else:
            setting.value = value
        db.commit()
        return ExclusionPatternSettings(patterns=value.splitlines() if value else [])


@app.post("/api/scans", response_model=ScanResult, status_code=202)
def start_scan() -> ScanResult:
    with SessionLocal() as db:
        active_scan = db.scalar(
            select(Scan)
            .where(Scan.status.in_(("queued", "scanning")))
            .order_by(Scan.created_at.desc())
            .limit(1)
        )
        if active_scan is not None:
            try:
                result = _scan_result(active_scan)
            except Exception as error:
                raise HTTPException(
                    status_code=503, detail=f"Could not inspect library scan task: {error}"
                ) from error
            detail = (
                f"Scan {active_scan.id} is marked {active_scan.status} "
                f"({active_scan.jobs_finished}/{active_scan.jobs_total} photo jobs finished; "
                f"task {result.task_state or 'not reported'}"
            )
            if result.active_stage:
                detail += f", stage: {result.active_stage}"
            if result.current_path:
                detail += f", current file: {result.current_path}"
            if result.recovery_available:
                detail += "). No queued or active worker task was found. "
                detail += "Use the recovery action to mark it interrupted and start a new scan."
            else:
                detail += ")."
            raise HTTPException(status_code=409, detail=detail)
        try:
            return _scan_result(_enqueue_library_scan(db))
        except HTTPException:
            raise
        except Exception as error:
            raise HTTPException(
                status_code=503, detail=f"Could not inspect or enqueue library scan: {error}"
            ) from error


@app.post("/api/scans/folder", response_model=ScanResult, status_code=202)
def start_folder_scan(request: FolderScanRequest) -> ScanResult:
    scope_path, path = _validate_library_folder(request.folder)
    with SessionLocal() as db:
        patterns = _get_exclusion_patterns(db)
        if scope_path and is_excluded(scope_path, patterns, is_directory=True):
            raise HTTPException(status_code=409, detail="This folder is excluded from scans")
        try:
            return _scan_result(_enqueue_library_scan(db, scope_path or None))
        except HTTPException:
            raise
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not enqueue folder scan for {path}: {error}",
            ) from error


@app.get("/api/scans", response_model=list[ScanResult])
def list_scans() -> list[ScanResult]:
    try:
        with SessionLocal() as db:
            scans = db.scalars(select(Scan).order_by(Scan.created_at.desc()).limit(20)).all()
            return [_scan_result(scan) for scan in scans]
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Could not inspect library scans: {error}") from error


@app.post("/api/scans/{scan_id}/recover", response_model=ScanResult, status_code=202)
def recover_library_scan(scan_id: UUID) -> ScanResult:
    with SessionLocal() as db:
        scan = db.get(Scan, scan_id)
        if scan is None:
            raise HTTPException(status_code=404, detail="Scan not found")
        queue_was_cleared = scan.error == TRAVERSAL_QUEUE_CLEARED_ERROR
        if scan.status not in {"queued", "scanning"} and not (
            queue_was_cleared and scan.status == "failed"
        ):
            raise HTTPException(status_code=409, detail="This scan is not active")
        try:
            task = _library_scan_task(scan.id)
        except Exception as error:
            raise HTTPException(
                status_code=503, detail=f"Could not inspect library scan task: {error}"
            ) from error
        if task and (
            queue_was_cleared or task["task_state"] != "stale_queue"
        ):
            stage = f", stage: {task['stage']}" if task.get("stage") else ""
            current_path = (
                f", current file: {task['current_path']}"
                if task.get("current_path")
                else ""
            )
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Scan {scan.id} still has a {task['task_state']} worker task"
                    f"{stage}{current_path}."
                ),
            )
        if task.get("task_state") == "stale_queue":
            try:
                control_redis.delete(_queued_library_scan_key(scan.id))
            except Exception as error:
                raise HTTPException(
                    status_code=503,
                    detail=f"Could not clear stale library scan queue marker: {error}",
                ) from error
        age_start = scan.created_at
        if age_start.tzinfo is None:
            age_start = age_start.replace(tzinfo=timezone.utc)
        if (
            not queue_was_cleared
            and utc_now() - age_start < timedelta(minutes=15)
        ):
            raise HTTPException(
                status_code=409,
                detail="This scan has not reported a worker task, but it is less than 15 minutes old. "
                "Wait for the worker before recovering it.",
            )
        scan.status = "failed"
        scan.error = (
            "Scan was marked interrupted because no queued or active worker task was found."
        )
        scan.finished_at = utc_now()
        db.execute(
            delete(ScanPhotoContribution).where(
                ScanPhotoContribution.scan_id == scan.id
            )
        )
        db.execute(
            delete(ScanSourceCount).where(ScanSourceCount.scan_id == scan.id)
        )
        db.execute(
            delete(ScanExternalPath).where(ScanExternalPath.scan_id == scan.id)
        )
        scope_path = scan.scope_path
        db.commit()
        message = f"Marked interrupted scan {scan.id} failed and started a replacement scan."
        return _scan_result(_enqueue_library_scan(db, scope_path), message=message)


@app.post("/api/scans/{scan_id}/confirm-empty", response_model=ScanResult)
def confirm_empty_scan(scan_id: UUID) -> ScanResult:
    with SessionLocal() as db:
        scan = db.get(Scan, scan_id)
        if scan is None:
            raise HTTPException(status_code=404, detail="Scan not found")
        if scan.status == "confirm_empty":
            raise HTTPException(
                status_code=409,
                detail=EMPTY_SCAN_UNAVAILABLE_ERROR,
            )
        raise HTTPException(status_code=409, detail="This scan is not waiting for confirmation")


@app.get("/api/library")
def library_status() -> dict[str, str | None]:
    root = str(settings.photo_root.resolve())
    with SessionLocal() as db:
        source = db.scalar(select(Source).where(Source.root_path == root))
        return {
            "root": root,
            "status": source.status if source else "not_scanned",
            "last_scan_at": source.last_scan_at.isoformat() if source and source.last_scan_at else None,
        }


def _build_library_source_summary(
    source_id: UUID, root: Path, folder: str = ""
) -> dict:
    folder_counts: dict[str, dict[str, int]] = {}
    folders: dict[str, str] = {}
    source_counts = {
        "cataloged_photos": 0,
        "processing_incomplete": 0,
        "preview_unavailable": 0,
        "exact_fingerprint_missing": 0,
        "visual_fingerprint_missing": 0,
    }
    root_prefix = f"{root.as_posix().rstrip('/')}/"
    folder_prefix = f"{folder}/" if folder else ""
    photo_prefix = f"{root_prefix}{folder_prefix}"
    first_folder_depth = len(folder.split("/")) if folder else 1
    zero_counts = {key: 0 for key in source_counts}
    with SessionLocal() as db:
        photo_conditions = [
            Photo.source_id == source_id,
            func.substr(Photo.file_path, 1, len(root_prefix)) == root_prefix,
        ]
        if folder:
            photo_conditions.append(
                func.substr(Photo.file_path, 1, len(photo_prefix)) == photo_prefix
            )
        photos = db.execute(
            select(
                Photo.id,
                Photo.file_path,
                Photo.processing_status,
                Photo.is_video,
                PhotoFingerprint.sha256,
                PhotoFingerprint.visual_hash,
                PhotoFingerprint.visual_color_hash,
            )
            .outerjoin(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
            .where(*photo_conditions)
            .execution_options(yield_per=1000)
        )
        for row in photos:
            relative_path = _relative_catalog_path(row.file_path, root)
            if relative_path is None:
                continue
            preview_available = library_preview_path(
                settings.preview_root, row.id
            ).is_file()
            photo_counts = {
                "processing_incomplete": int(row.processing_status != "complete"),
                "preview_unavailable": int(not preview_available),
                "exact_fingerprint_missing": int(not row.sha256),
                "visual_fingerprint_missing": int(
                    not row.is_video
                    and (not row.visual_hash or not row.visual_color_hash)
                ),
            }
            source_counts["cataloged_photos"] += 1
            for key, value in photo_counts.items():
                source_counts[key] += value
            folder_parts = relative_path.split("/")[:-1]
            for index in range(first_folder_depth, len(folder_parts) + 1):
                folder_path = "/".join(folder_parts[:index])
                folders.setdefault(folder_path, folder_parts[index - 1])
                counts = folder_counts.setdefault(
                    folder_path, {key: 0 for key in source_counts}
                )
                counts["cataloged_photos"] += 1
                for key, value in photo_counts.items():
                    counts[key] += value

        unsupported_conditions = [UnsupportedFile.location == "library"]
        if folder:
            unsupported_conditions.append(
                func.substr(
                    UnsupportedFile.relative_path, 1, len(folder_prefix)
                )
                == folder_prefix
            )
        unsupported_paths = db.scalars(
            select(UnsupportedFile.relative_path).where(*unsupported_conditions)
        ).yield_per(1000)
        for relative_path in unsupported_paths:
            folder_parts = relative_path.split("/")[:-1]
            for index in range(first_folder_depth, len(folder_parts) + 1):
                folder_path = "/".join(folder_parts[:index])
                folders.setdefault(folder_path, folder_parts[index - 1])

    if folder:
        folders.setdefault(folder, PurePosixPath(folder).name)
        folder_counts.setdefault(folder, zero_counts.copy())

    summary = {
        "library_counts_known": not bool(folder),
        "source_counts": source_counts,
        "folder_counts": folder_counts,
        "folders": folders,
    }
    return summary


def _merge_library_source_summary(
    saved: dict | None, refreshed: dict, folder: str
) -> dict:
    if not folder:
        return refreshed
    result = {
        "library_counts_known": bool(
            saved and saved.get("library_counts_known", False)
        ),
        "source_counts": dict(saved.get("source_counts", {})) if saved else {},
        "folder_counts": dict(saved.get("folder_counts", {})) if saved else {},
        "folders": dict(saved.get("folders", {})) if saved else {},
    }
    prefix = f"{folder}/"
    for path in list(result["folder_counts"]):
        if path == folder or path.startswith(prefix):
            del result["folder_counts"][path]
    for path in list(result["folders"]):
        if path == folder or path.startswith(prefix):
            del result["folders"][path]
    result["folder_counts"].update(refreshed["folder_counts"])
    result["folders"].update(refreshed["folders"])
    return result


def _refresh_library_source_summary(
    source_id: UUID,
    root: Path,
    generation: str,
    token: str,
    folder: str,
) -> None:
    source_id_value = str(source_id)
    try:
        saved = get_source_inventory_summary(control_redis, source_id_value)
        refreshed = _build_library_source_summary(source_id, root, folder)
        summary = _merge_library_source_summary(saved, refreshed, folder)
        if not set_source_inventory_summary(
            control_redis, source_id_value, summary, generation
        ):
            finish_source_inventory_refresh(
                control_redis,
                source_id_value,
                generation,
                token,
                "Could not save the refreshed Library Source summary.",
            )
            return
        if not folder or "/" not in folder:
            clear_source_inventory_stale_folders(
                control_redis, folder if folder else None
            )
        finish_source_inventory_refresh(
            control_redis, source_id_value, generation, token
        )
    except Exception as error:
        logger.exception("Could not refresh the Library Source summary")
        finish_source_inventory_refresh(
            control_redis,
            source_id_value,
            generation,
            token,
            "Could not refresh the Library Source summary: "
            f"{truncate_error_message(str(error))}",
        )


def _schedule_library_source_summary_refresh(
    background_tasks: BackgroundTasks,
    source_id: UUID,
    root: Path,
    folder: str,
) -> tuple[bool, bool]:
    generation = source_inventory_generation(control_redis)
    token, pending = claim_source_inventory_refresh(
        control_redis, str(source_id), generation
    )
    if token is None:
        return False, pending
    background_tasks.add_task(
        _refresh_library_source_summary,
        source_id,
        root,
        generation,
        token,
        folder,
    )
    return True, False


@app.post("/api/library/source/counts", status_code=202)
def refresh_library_source_counts(
    background_tasks: BackgroundTasks,
    folder: str = Query(default=""),
) -> dict[str, str]:
    normalized_folder = _normalized_library_folder(folder)
    root = settings.photo_root.resolve()
    with SessionLocal() as db:
        source = db.scalar(select(Source).where(Source.root_path == str(root)))
        active_scan = (
            db.scalar(
                select(Scan.id)
                .where(
                    Scan.source_id == source.id,
                    Scan.status.in_(("queued", "scanning")),
                )
                .limit(1)
            )
            if source is not None
            else None
        )
    if source is None:
        raise HTTPException(
            status_code=409,
            detail="Scan the Library before calculating Source counts.",
        )
    if active_scan is not None:
        raise HTTPException(
            status_code=409,
            detail="Source counts are updating during an active Library scan.",
        )
    scheduled, pending = _schedule_library_source_summary_refresh(
        background_tasks, source.id, root, normalized_folder
    )
    if not scheduled:
        if pending:
            raise HTTPException(
                status_code=409,
                detail="A Library Source count calculation is already running.",
            )
        raise HTTPException(
            status_code=503,
            detail="Could not start the Library Source count calculation.",
        )
    return {
        "folder": normalized_folder,
        "message": (
            "Calculating whole-Library Source counts."
            if not normalized_folder
            else f"Calculating Source counts for {normalized_folder}."
        ),
    }


@app.get("/api/library/source", response_model=LibrarySourceInventory)
def library_source_inventory(
    background_tasks: BackgroundTasks,
    folder: str = Query(default=""),
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    processing_incomplete_filter: Literal["all", "present", "missing"] = Query(
        default="all"
    ),
    preview_unavailable_filter: Literal["all", "present", "missing"] = Query(
        default="all"
    ),
    exact_fingerprint_missing_filter: Literal["all", "present", "missing"] = Query(
        default="all"
    ),
    visual_fingerprint_missing_filter: Literal["all", "present", "missing"] = Query(
        default="all"
    ),
) -> LibrarySourceInventory:
    normalized_folder = _normalized_library_folder(folder)
    root = settings.photo_root.resolve()
    root_available = _library_folder_is_accessible(root, "")
    folder_available = root_available and _library_folder_is_accessible(
        root, normalized_folder
    )
    folder_prefix = f"{normalized_folder}/" if normalized_folder else ""
    file_path_prefix = (
        f"{root.as_posix().rstrip('/')}/{folder_prefix}"
        if folder_prefix
        else f"{root.as_posix().rstrip('/')}/"
    )
    with SessionLocal() as db:
        source = db.scalar(select(Source).where(Source.root_path == str(root)))
        exclusion_patterns = _get_exclusion_patterns(db)
        source_id = source.id if source else None
        source_status = source.status if source else "not_scanned"
        last_scan_at = source.last_scan_at if source else None
        active_scan = (
            db.scalar(
                select(Scan)
                .where(
                    Scan.source_id == source_id,
                    Scan.status.in_(("queued", "scanning")),
                )
                .order_by(
                    case((Scan.status == "scanning", 0), else_=1),
                    Scan.created_at.desc(),
                )
                .limit(1)
            )
            if source_id is not None
            else None
        )
        scan_count_rows = (
            {
                row.folder_path: row
                for row in db.scalars(
                    select(ScanSourceCount).where(
                        ScanSourceCount.scan_id == active_scan.id
                    )
                ).all()
            }
            if active_scan is not None
            else {}
        )

    generation = source_inventory_generation(control_redis)
    summary_cached = False
    if source_id is None:
        summary = {
            "source_counts": {
                "cataloged_photos": 0,
                "processing_incomplete": 0,
                "preview_unavailable": 0,
                "exact_fingerprint_missing": 0,
                "visual_fingerprint_missing": 0,
            },
            "folder_counts": {},
            "folders": {},
        }
    else:
        summary = get_source_inventory_summary(control_redis, str(source_id))
        summary_cached = summary is not None
        if summary is None:
            summary = {
                "source_counts": {
                    "cataloged_photos": 0,
                    "processing_incomplete": 0,
                    "preview_unavailable": 0,
                    "exact_fingerprint_missing": 0,
                    "visual_fingerprint_missing": 0,
                },
                "folder_counts": {},
                "folders": {},
            }

    folders = {
        folder_path: name
        for folder_path, name in summary["folders"].items()
        if folder_path.startswith(folder_prefix)
        and "/" not in folder_path[len(folder_prefix) :]
    }
    folder_counts: dict[str, dict[str, int]] = summary["folder_counts"]
    live_current_counts = scan_count_rows.get(normalized_folder)
    if live_current_counts is not None:
        current_counts = json.loads(live_current_counts.counts)
    elif not normalized_folder:
        current_counts = summary["source_counts"]
    else:
        current_counts = folder_counts.get(
            normalized_folder,
            {
                "cataloged_photos": 0,
                "processing_incomplete": 0,
                "preview_unavailable": 0,
                "exact_fingerprint_missing": 0,
                "visual_fingerprint_missing": 0,
            },
        )
    saved_folder_paths = set(summary["folders"])
    counts_known = bool(
        (
            active_scan is not None
            and live_current_counts is not None
            and live_current_counts.counts_known
        )
        or (
            source_id is not None
            and summary_cached
            and (
                summary.get("library_counts_known", False)
                if not normalized_folder
                else normalized_folder in saved_folder_paths
            )
        )
    )
    folder_is_new = bool(
        normalized_folder
        and folder_available
        and summary_cached
        and normalized_folder not in saved_folder_paths
    )
    discovered_folder_paths: set[str] = set()
    discovered_file_metadata: dict[str, tuple[int, datetime]] = {}
    if folder_available:
        current_path = root.joinpath(*PurePosixPath(normalized_folder).parts)
        resolved_current = current_path.resolve(strict=True)
        allowed_roots = (root,) + tuple(
            Path(configured_root).resolve()
            for configured_root in (
                settings.photo_library_symlink_root,
                settings.photo_library_symlink_root_2,
            )
            if configured_root
        )
        try:
            with os.scandir(resolved_current) as entries:
                for entry in entries:
                    child_path = f"{folder_prefix}{entry.name}".rstrip("/")
                    if not is_excluded(child_path, exclusion_patterns):
                        try:
                            if entry.is_symlink():
                                resolved_entry = Path(entry.path).resolve(strict=True)
                                if not any(
                                    resolved_entry == allowed
                                    or allowed in resolved_entry.parents
                                    for allowed in allowed_roots
                                ):
                                    continue
                                file_stat = resolved_entry.stat()
                            else:
                                file_stat = entry.stat(follow_symlinks=False)
                            if stat.S_ISREG(file_stat.st_mode):
                                discovered_file_metadata[child_path] = (
                                    file_stat.st_size,
                                    datetime.fromtimestamp(
                                        file_stat.st_mtime, timezone.utc
                                    ),
                                )
                        except (OSError, RuntimeError):
                            pass
                    if is_excluded(
                        child_path, exclusion_patterns, is_directory=True
                    ):
                        continue
                    try:
                        if not entry.is_dir(follow_symlinks=True):
                            continue
                        resolved_child = Path(entry.path).resolve(strict=True)
                    except (OSError, RuntimeError):
                        continue
                    if not any(
                        resolved_child == allowed or allowed in resolved_child.parents
                        for allowed in allowed_roots
                    ):
                        continue
                    if entry.is_symlink() and (
                        resolved_child == resolved_current
                        or resolved_child in resolved_current.parents
                    ):
                        continue
                    folders.setdefault(child_path, entry.name)
                    if summary_cached and child_path not in saved_folder_paths:
                        discovered_folder_paths.add(child_path)
        except OSError:
            pass

    if not folder_available and source_id is not None:
        with SessionLocal() as db:
            photo_relative_path = func.substr(
                Photo.file_path, len(root.as_posix()) + 2
            )
            photo_remainder = func.substr(
                Photo.file_path, len(file_path_prefix) + 1
            )
            saved_photo_paths = db.scalars(
                select(photo_relative_path).where(
                    Photo.source_id == source_id,
                    func.substr(Photo.file_path, 1, len(file_path_prefix))
                    == file_path_prefix,
                    photo_remainder.like("%/%"),
                )
            ).all()
            unsupported_remainder = func.substr(
                UnsupportedFile.relative_path, len(folder_prefix) + 1
            )
            saved_unsupported_paths = db.scalars(
                select(UnsupportedFile.relative_path).where(
                    UnsupportedFile.location == "library",
                    func.substr(
                        UnsupportedFile.relative_path, 1, len(folder_prefix)
                    )
                    == folder_prefix,
                    unsupported_remainder.like("%/%"),
                )
            ).all()
        for saved_path in (*saved_photo_paths, *saved_unsupported_paths):
            remainder = saved_path[len(folder_prefix) :]
            child_name = remainder.split("/", 1)[0]
            if child_name:
                folders.setdefault(f"{folder_prefix}{child_name}", child_name)

    files: list[LibrarySourceFile] = []
    total = 0
    photo_filters_by_metric = {
        "processing_incomplete": processing_incomplete_filter,
        "preview_unavailable": preview_unavailable_filter,
        "exact_fingerprint_missing": exact_fingerprint_missing_filter,
        "visual_fingerprint_missing": visual_fingerprint_missing_filter,
    }
    photo_filters_active = any(
        value != "all" for value in photo_filters_by_metric.values()
    )
    if folder_available or source_id is not None:
        photo_relative_path = func.substr(
            Photo.file_path, len(root.as_posix()) + 2
        )
        photo_remainder = func.substr(
            Photo.file_path, len(file_path_prefix) + 1
        )
        photo_filters = (
            Photo.source_id == source_id,
            func.substr(Photo.file_path, 1, len(file_path_prefix))
            == file_path_prefix,
            photo_remainder.not_like("%/%"),
        )
        unsupported_remainder = func.substr(
            UnsupportedFile.relative_path, len(folder_prefix) + 1
        )
        unsupported_filters = (
            UnsupportedFile.location == "library",
            func.substr(
                UnsupportedFile.relative_path, 1, len(folder_prefix)
            )
            == folder_prefix,
            unsupported_remainder.not_like("%/%"),
        )
        with SessionLocal() as db:
            saved_total = 0
            known_paths: set[str] = set()
            page: list[tuple] = []
            if source_id is not None:
                if not photo_filters_active:
                    saved_total = (
                        db.scalar(
                            select(func.count())
                            .select_from(Photo)
                            .where(*photo_filters)
                        )
                        or 0
                    ) + (
                        db.scalar(
                            select(func.count())
                            .select_from(UnsupportedFile)
                            .where(*unsupported_filters)
                        )
                        or 0
                    )
                relative_paths = list(discovered_file_metadata)
                for start in range(0, len(relative_paths), 400):
                    path_batch = relative_paths[start : start + 400]
                    absolute_to_relative = {
                        root.joinpath(*PurePosixPath(path).parts).as_posix(): path
                        for path in path_batch
                    }
                    known_path_query = union_all(
                        select(Photo.file_path.label("path")).where(
                            Photo.source_id == source_id,
                            Photo.file_path.in_(absolute_to_relative),
                        ),
                        select(UnsupportedFile.relative_path.label("path")).where(
                            UnsupportedFile.location == "library",
                            UnsupportedFile.relative_path.in_(path_batch),
                        ),
                    )
                    known_paths.update(
                        absolute_to_relative.get(path, path)
                        for path in db.scalars(known_path_query)
                    )

            new_rows = sorted(
                (
                    (
                        "new",
                        None,
                        relative_path,
                        file_size,
                        modified_at,
                    )
                    for relative_path, (file_size, modified_at) in discovered_file_metadata.items()
                    if relative_path not in known_paths
                ),
                key=lambda row: row[2].lower(),
            )
            if source_id is not None:
                if photo_filters_active:
                    filtered_photo_conditions = list(photo_filters)
                    if processing_incomplete_filter == "present":
                        filtered_photo_conditions.append(
                            Photo.processing_status == "complete"
                        )
                    elif processing_incomplete_filter == "missing":
                        filtered_photo_conditions.append(
                            Photo.processing_status != "complete"
                        )
                    if exact_fingerprint_missing_filter == "present":
                        filtered_photo_conditions.append(
                            and_(
                                PhotoFingerprint.sha256.is_not(None),
                                PhotoFingerprint.sha256 != "",
                            )
                        )
                    elif exact_fingerprint_missing_filter == "missing":
                        filtered_photo_conditions.append(
                            or_(
                                PhotoFingerprint.sha256.is_(None),
                                PhotoFingerprint.sha256 == "",
                            )
                        )
                    if visual_fingerprint_missing_filter == "present":
                        filtered_photo_conditions.append(
                            or_(
                                Photo.is_video.is_(True),
                                and_(
                                    PhotoFingerprint.visual_hash.is_not(None),
                                    PhotoFingerprint.visual_hash != "",
                                    PhotoFingerprint.visual_color_hash.is_not(None),
                                    PhotoFingerprint.visual_color_hash != "",
                                ),
                            )
                        )
                    elif visual_fingerprint_missing_filter == "missing":
                        filtered_photo_conditions.append(
                            and_(
                                Photo.is_video.is_(False),
                                or_(
                                    PhotoFingerprint.visual_hash.is_(None),
                                    PhotoFingerprint.visual_hash == "",
                                    PhotoFingerprint.visual_color_hash.is_(None),
                                    PhotoFingerprint.visual_color_hash == "",
                                ),
                            )
                        )
                    photo_rows = db.execute(
                        select(
                            Photo.id,
                            photo_relative_path,
                            Photo.processing_status,
                            Photo.is_video,
                            PhotoFingerprint.sha256,
                            PhotoFingerprint.visual_hash,
                            PhotoFingerprint.visual_color_hash,
                        )
                        .outerjoin(
                            PhotoFingerprint,
                            PhotoFingerprint.photo_id == Photo.id,
                        )
                        .where(*filtered_photo_conditions)
                        .order_by(func.lower(photo_relative_path), Photo.id)
                        .execution_options(yield_per=1000)
                    )

                    def matching_photo_rows():
                        for row in photo_rows:
                            status_present = {
                                "processing_incomplete": row.processing_status
                                == "complete",
                                "preview_unavailable": (
                                    library_preview_path(
                                        settings.preview_root, row.id
                                    ).is_file()
                                    if preview_unavailable_filter != "all"
                                    else True
                                ),
                                "exact_fingerprint_missing": bool(row.sha256),
                                "visual_fingerprint_missing": bool(
                                    row.is_video
                                    or (row.visual_hash and row.visual_color_hash)
                                ),
                            }
                            if all(
                                selected == "all"
                                or status_present[key]
                                == (selected == "present")
                                for key, selected in photo_filters_by_metric.items()
                            ):
                                yield ("photo", row.id, row[1], None, None)

                    unsupported_rows = db.execute(
                        select(
                            UnsupportedFile.id,
                            UnsupportedFile.relative_path,
                        )
                        .where(*unsupported_filters)
                        .order_by(
                            func.lower(UnsupportedFile.relative_path),
                            UnsupportedFile.id,
                        )
                        .execution_options(yield_per=1000)
                    )
                    saved_rows = merge_sorted(
                        matching_photo_rows(),
                        (
                            ("unsupported", row.id, row.relative_path, None, None)
                            for row in unsupported_rows
                        ),
                        key=lambda row: row[2].lower(),
                    )
                    filtered_rows = chain(new_rows, saved_rows)
                    for row_index, row in enumerate(filtered_rows):
                        total = row_index + 1
                        if offset <= row_index < offset + limit:
                            page.append(row)
                else:
                    total = saved_total + len(new_rows)
                    if offset < len(new_rows):
                        page = new_rows[offset : offset + limit]
                        saved_offset = 0
                        saved_limit = limit - len(page)
                    else:
                        saved_offset = offset - len(new_rows)
                        saved_limit = limit

                    if saved_limit > 0:
                        page_keys = union_all(
                            select(
                                literal("photo").label("kind"),
                                Photo.id.label("record_id"),
                                photo_relative_path.label("relative_path"),
                            ).where(*photo_filters),
                            select(
                                literal("unsupported").label("kind"),
                                UnsupportedFile.id.label("record_id"),
                                UnsupportedFile.relative_path.label("relative_path"),
                            ).where(*unsupported_filters),
                        ).subquery()
                        saved_page = db.execute(
                            select(
                                page_keys.c.kind,
                                page_keys.c.record_id,
                                page_keys.c.relative_path,
                            )
                            .order_by(
                                func.lower(page_keys.c.relative_path),
                                page_keys.c.kind,
                            )
                            .offset(saved_offset)
                            .limit(saved_limit)
                        ).all()
                        page.extend(
                            (kind, record_id, relative_path, None, None)
                            for kind, record_id, relative_path in saved_page
                        )
            else:
                total = len(new_rows)
                page = new_rows[offset : offset + limit]
            photo_ids = [
                record_id for kind, record_id, *_ in page if kind == "photo"
            ]
            unsupported_ids = [
                record_id for kind, record_id, *_ in page if kind == "unsupported"
            ]
            photos_by_id = {
                photo.id: (photo, fingerprint)
                for photo, fingerprint in db.execute(
                    select(Photo, PhotoFingerprint)
                    .outerjoin(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
                    .where(Photo.id.in_(photo_ids))
                )
            } if photo_ids else {}
            unsupported_by_id = {
                item.id: item
                for item in db.scalars(
                    select(UnsupportedFile).where(
                        UnsupportedFile.id.in_(unsupported_ids)
                    )
                )
            } if unsupported_ids else {}

        for kind, record_id, relative_path, file_size, modified_at in page:
            if kind == "new":
                files.append(
                    LibrarySourceFile(
                        kind="new",
                        relative_path=relative_path,
                        file_name=Path(relative_path).name,
                        file_size=file_size,
                        modified_at=modified_at,
                        extension=Path(relative_path).suffix.lower() or None,
                    )
                )
            elif kind == "photo":
                photo, fingerprint = photos_by_id[record_id]
                preview_available = library_preview_path(
                    settings.preview_root, photo.id
                ).is_file()
                files.append(
                    LibrarySourceFile(
                        kind="photo",
                        relative_path=relative_path,
                        file_name=photo.file_name,
                        file_size=photo.file_size,
                        is_video=photo.is_video,
                        video_duration_seconds=photo.video_duration_seconds,
                        video_codec=photo.video_codec,
                        video_frame_count=photo.video_frame_count,
                        modified_at=photo.modified_at,
                        extension=Path(relative_path).suffix.lower() or None,
                        photo_id=photo.id,
                        availability=photo.availability,
                        sync_verification_pending=photo.sync_verification_pending,
                        sync_verification_peer=_sync_peer_display_name(
                            photo.sync_verification_peer_id
                        ),
                        processing_status=photo.processing_status,
                        processing_error=photo.processing_error,
                        captured_at=photo.captured_at,
                        camera_make=photo.camera_make,
                        camera_model=photo.camera_model,
                        lens_model=photo.lens_model,
                        width=photo.width,
                        height=photo.height,
                        latitude=photo.latitude,
                        longitude=photo.longitude,
                        preview_available=preview_available,
                        exact_fingerprint_available=bool(
                            fingerprint and fingerprint.sha256
                        ),
                        visual_fingerprint_available=bool(
                            fingerprint
                            and fingerprint.visual_hash
                            and fingerprint.visual_color_hash
                        ),
                    )
                )
            else:
                item = unsupported_by_id[record_id]
                files.append(
                    LibrarySourceFile(
                        kind="unsupported",
                        relative_path=relative_path,
                        file_name=Path(relative_path).name,
                        file_size=item.file_size,
                        modified_at=datetime.fromtimestamp(
                            item.modified_ns / 1_000_000_000, timezone.utc
                        ),
                        extension=item.extension,
                    )
                )

    refresh_pending = False
    refresh_error = None
    stale_folders = get_source_inventory_stale_folders(control_redis)
    folder_stale = (
        "*" in stale_folders
        or (
            bool(normalized_folder)
            and normalized_folder.split("/", 1)[0] in stale_folders
        )
    )
    library_counts_stale = (
        "*" in stale_folders or LIBRARY_STALE_MARKER in stale_folders
    )
    counts_stale = folder_stale if normalized_folder else library_counts_stale
    if source_id is not None:
        refresh_pending, refresh_error = get_source_inventory_refresh_state(
            control_redis, str(source_id), generation
        )
    if (
        source_id is not None
        and counts_stale
        and not refresh_pending
        and active_scan is None
        and not refresh_error
    ):
        refresh_folder = (
            "" if not normalized_folder else normalized_folder.split("/", 1)[0]
        )
        scheduled, pending = _schedule_library_source_summary_refresh(
            background_tasks, source_id, root, refresh_folder
        )
        if not scheduled and not pending:
            refresh_error = "Could not start the automatic Library Source count refresh."
        refresh_pending, stored_refresh_error = get_source_inventory_refresh_state(
            control_redis, str(source_id), generation
        )
        if stored_refresh_error:
            refresh_error = stored_refresh_error
    return LibrarySourceInventory(
        root=str(root),
        source_status=source_status,
        last_scan_at=last_scan_at,
        refresh_pending=refresh_pending,
        counts_stale=counts_stale,
        refresh_error=refresh_error,
        scan_active=active_scan is not None,
        scan_scope_path=active_scan.scope_path if active_scan else None,
        folder=normalized_folder,
        folder_available=folder_available,
        folder_is_new=folder_is_new,
        counts_known=counts_known,
        counts=LibrarySourceCounts(**current_counts),
        folders=[
            LibrarySourceFolder(
                name=name,
                relative_path=relative_path,
                available=None,
                is_new=relative_path in discovered_folder_paths,
                counts_known=(
                    (
                        relative_path in scan_count_rows
                        and scan_count_rows[relative_path].counts_known
                    )
                    or relative_path in saved_folder_paths
                ),
                counts_stale=(
                    "*" in stale_folders
                    or relative_path.split("/", 1)[0] in stale_folders
                ),
                counts=LibrarySourceCounts(
                    **(
                        json.loads(scan_count_rows[relative_path].counts)
                        if relative_path in scan_count_rows
                        else folder_counts.get(
                            relative_path,
                            {
                                "cataloged_photos": 0,
                                "processing_incomplete": 0,
                                "preview_unavailable": 0,
                                "exact_fingerprint_missing": 0,
                                "visual_fingerprint_missing": 0,
                            },
                        )
                    )
                ),
            )
            for relative_path, name in sorted(
                folders.items(), key=lambda item: item[1].casefold()
            )
        ],
        total=total,
        offset=offset,
        limit=limit,
        files=files,
    )


@app.post("/api/inbox/scans", response_model=InboxScanResult, status_code=202)
def start_inbox_scan() -> InboxScanResult:
    with SessionLocal() as db:
        active_scan = db.scalar(
            select(InboxScan).where(InboxScan.status.in_(("queued", "scanning"))).limit(1)
        )
        if active_scan is not None:
            try:
                active_result = _inbox_scan_result(db, active_scan)
            except Exception as error:
                raise HTTPException(
                    status_code=503,
                    detail=f"Could not inspect active Inbox scan: {error}",
                ) from error
            detail = "An Inbox scan is already in progress."
            if active_result.recovery_available:
                detail += " No queued or active task was found; use the recovery action."
            raise HTTPException(status_code=409, detail=detail)
        active_file_action = db.scalar(
            select(InboxFileAction.id)
            .where(InboxFileAction.status.in_(("moving", "restoring")))
            .limit(1)
        )
        if active_file_action is not None:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Wait for the active Inbox Trash or restore action to finish "
                    "before scanning."
                ),
            )
        try:
            settings.trash_root.mkdir(parents=True, exist_ok=True)
        except OSError as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not inspect Trash folder: {error}",
            ) from error
        trash_root = _resolve_directory(settings.trash_root, "Trash")
        _archive_trash_contents(trash_root)

        previous_items = db.scalars(select(InboxItem)).all()
        previous_item_ids = [item.id for item in previous_items]
        for item_id in previous_item_ids:
            preview_path = inbox_preview_path(settings.preview_root, item_id)
            try:
                preview_path.unlink(missing_ok=True)
            except OSError as error:
                raise HTTPException(
                    status_code=503,
                    detail=f"Could not clear previous Inbox previews: {error}",
                ) from error
        if previous_item_ids:
            db.execute(
                delete(InboxMatch).where(
                    InboxMatch.inbox_item_id.in_(previous_item_ids)
                )
            )
            db.execute(
                delete(InboxFileAction).where(
                    InboxFileAction.inbox_item_id.in_(previous_item_ids)
                )
            )
            db.execute(
                delete(InboxItem).where(InboxItem.id.in_(previous_item_ids))
            )

        scan = InboxScan(status="queued")
        db.add(scan)
        db.flush()
        patterns = _get_exclusion_patterns(db)
        db.add(
            ScanExclusion(
                scan_type="inbox",
                scan_id=scan.id,
                patterns="\n".join(patterns),
            )
        )
        db.commit()
        db.refresh(scan)
        try:
            scan_inbox.apply_async(args=[str(scan.id)])
        except Exception as error:
            scan.status = "failed"
            scan.error = f"Could not enqueue inbox scan: {error}"
            scan.finished_at = utc_now()
            db.commit()
            raise HTTPException(status_code=503, detail=scan.error) from error
        return _inbox_scan_result(db, scan)


@app.post(
    "/api/inbox/scans/{scan_id}/recover",
    response_model=InboxScanResult,
    status_code=202,
)
def recover_inbox_scan(scan_id: UUID) -> InboxScanResult:
    with SessionLocal() as db:
        scan = db.scalar(
            select(InboxScan).where(InboxScan.id == scan_id).with_for_update()
        )
        if scan is None:
            raise HTTPException(status_code=404, detail="Inbox scan not found")
        queue_was_cleared = scan.error == TRAVERSAL_QUEUE_CLEARED_ERROR
        if scan.status not in {"queued", "scanning"} and not (
            queue_was_cleared and scan.status == "failed"
        ):
            raise HTTPException(status_code=409, detail="This Inbox scan is not active")
        try:
            result = _inbox_scan_result(db, scan)
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not inspect Inbox scan task: {error}",
            ) from error
        if not result.recovery_available:
            raise HTTPException(
                status_code=409,
                detail="This Inbox scan still has an active task or is less than 15 minutes old.",
            )

        scan.status = "failed"
        scan.error = (
            "Inbox scan was marked interrupted because no queued or active worker task was found."
        )
        scan.finished_at = utc_now()

        replacement = InboxScan(status="queued")
        db.add(replacement)
        db.flush()
        patterns = _get_exclusion_patterns(db)
        db.add(
            ScanExclusion(
                scan_type="inbox",
                scan_id=replacement.id,
                patterns="\n".join(patterns),
            )
        )
        db.commit()
        db.refresh(replacement)
        try:
            scan_inbox.apply_async(args=[str(replacement.id)])
        except Exception as error:
            replacement.status = "failed"
            replacement.error = f"Could not enqueue replacement Inbox scan: {error}"
            replacement.finished_at = utc_now()
            db.commit()
            raise HTTPException(status_code=503, detail=replacement.error) from error
        return _inbox_scan_result(db, replacement)


@app.get("/api/inbox/scans", response_model=list[InboxScanResult])
def list_inbox_scans() -> list[InboxScanResult]:
    try:
        with SessionLocal() as db:
            scans = db.scalars(
                select(InboxScan)
                .order_by(InboxScan.created_at.desc())
                .limit(20)
            ).all()
            return [_inbox_scan_result(db, scan) for scan in scans]
    except Exception as error:
        raise HTTPException(
            status_code=503, detail=f"Could not inspect Inbox scans: {error}"
        ) from error


@app.get("/api/inbox", response_model=InboxResult)
def inbox_items(
    limit: int = Query(default=200, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    scan_id: UUID | None = None,
    status: Literal[
        "exact_duplicate", "possible_match", "unmatched", "damaged"
    ] | None = None,
) -> InboxResult:
    with SessionLocal() as db:
        _reconcile_inbox_items(db)
        scan = (
            db.get(InboxScan, scan_id)
            if scan_id is not None
            else db.scalar(
                select(InboxScan).order_by(InboxScan.created_at.desc()).limit(1)
            )
        )
        if scan is None:
            if scan_id is not None:
                raise HTTPException(status_code=404, detail="Inbox scan not found")
            return InboxResult(scan=None, items=[])
        active_item_ids = InboxItem.id.not_in(
            select(InboxFileAction.inbox_item_id).where(
                InboxFileAction.status.in_(("moving", "trashed", "restoring"))
            )
        )
        items_query = (
            select(InboxItem)
            .where(InboxItem.scan_id == scan.id, active_item_ids)
            .order_by(InboxItem.relative_path)
        )
        if status is not None:
            items_query = items_query.where(InboxItem.status == status)
        items = db.scalars(items_query.offset(offset).limit(limit)).all()
        item_ids = [item.id for item in items]
        matches_by_item: dict[UUID, list[PhotoResult]] = {}
        visual_matches_by_item: dict[UUID, list[VisualMatchResult]] = {}
        if item_ids:
            matches = db.execute(
                select(
                    InboxMatch.inbox_item_id,
                    InboxMatch.match_type,
                    InboxMatch.distance,
                    Photo,
                )
                .join(Photo, Photo.id == InboxMatch.photo_id)
                .where(InboxMatch.inbox_item_id.in_(item_ids))
                .order_by(InboxMatch.match_type, InboxMatch.distance, Photo.file_path)
            ).all()
            for item_id, match_type, distance, photo in matches:
                photo_result = PhotoResult.model_validate(photo, from_attributes=True)
                if match_type == "visual" and distance is not None:
                    visual_matches_by_item.setdefault(item_id, []).append(
                        VisualMatchResult(photo=photo_result, distance=distance)
                    )
                else:
                    matches_by_item.setdefault(item_id, []).append(photo_result)
        status_counts = dict(
            db.execute(
                select(InboxItem.status, func.count())
                .where(InboxItem.scan_id == scan.id, active_item_ids)
                .group_by(InboxItem.status)
            ).all()
        )
        try:
            scan_result = _inbox_scan_result(db, scan).model_copy(
                update={
                    "total_items": sum(status_counts.values()),
                    "exact_matches": status_counts.get("exact_duplicate", 0),
                    "possible_matches": status_counts.get("possible_match", 0),
                    "unmatched": status_counts.get("unmatched", 0),
                    "damaged": status_counts.get("damaged", 0),
                }
            )
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not inspect Inbox scan task: {error}",
            ) from error
        return InboxResult(
            scan=scan_result,
            items=[
                InboxItemResult(
                    id=item.id,
                    relative_path=item.relative_path,
                    file_name=item.file_name,
                    file_size=item.file_size,
                    is_video=item.is_video,
                    video_duration_seconds=item.video_duration_seconds,
                    video_codec=item.video_codec,
                    video_frame_count=item.video_frame_count,
                    status=item.status,
                    error=truncate_error_message(item.error),
                    thumbnail_available=bool(
                        item.thumbnail_path
                        and inbox_preview_path(settings.preview_root, item.id).is_file()
                    ),
                    captured_at=item.captured_at,
                    camera_make=item.camera_make,
                    camera_model=item.camera_model,
                    lens_model=item.lens_model,
                    width=item.width,
                    height=item.height,
                    latitude=item.latitude,
                    longitude=item.longitude,
                    matches=matches_by_item.get(item.id, []),
                    visual_matches=visual_matches_by_item.get(item.id, []),
                )
                for item in items
            ],
        )


def _prepare_inbox_match_retry(db, item: InboxItem) -> ScanItem:
    if item.status not in {"unmatched", "possible_match"}:
        raise HTTPException(
            status_code=409,
            detail=f"Inbox item is {item.status}, not eligible for re-matching.",
        )
    if not item.sha256:
        raise HTTPException(
            status_code=409,
            detail="Inbox image has no saved analysis. Scan the Inbox again before retrying.",
        )

    try:
        inbox_root = settings.inbox_root.resolve(strict=True)
        path = (inbox_root / PurePosixPath(item.relative_path)).resolve(strict=True)
        path.relative_to(inbox_root)
        file_stat = path.stat()
        if not stat.S_ISREG(file_stat.st_mode):
            raise OSError("Inbox path is not a regular file")
    except (OSError, ValueError) as error:
        raise HTTPException(
            status_code=409,
            detail=f"Cannot retry matching because the Inbox file is unavailable: {error}",
        ) from error

    if (file_stat.st_size, file_stat.st_mtime_ns) != (
        item.file_size,
        item.modified_ns,
    ):
        raise HTTPException(
            status_code=409,
            detail="Inbox file changed since analysis. Scan the Inbox again before retrying.",
        )

    original_match = db.scalar(
        select(ScanItem)
        .where(
            ScanItem.scan_type == "inbox",
            ScanItem.scan_id == item.scan_id,
            ScanItem.item_kind == "match",
            ScanItem.relative_path == item.relative_path,
        )
        .with_for_update()
    )
    if original_match is None or original_match.status != "complete":
        raise HTTPException(
            status_code=409,
            detail="The original Library matching task is not complete.",
        )
    scan_item = db.scalar(
        select(ScanItem)
        .where(
            ScanItem.scan_type == "inbox",
            ScanItem.scan_id == item.scan_id,
            ScanItem.item_kind == "match_retry",
            ScanItem.relative_path == item.relative_path,
        )
        .with_for_update()
    )
    if scan_item is None:
        scan_item = ScanItem(
            scan_type="inbox",
            scan_id=item.scan_id,
            item_kind="match_retry",
            relative_path=item.relative_path,
            file_path=str(path),
        )
        db.add(scan_item)
        db.flush()
    elif scan_item.status in {"queued", "processing"}:
        raise HTTPException(
            status_code=409,
            detail="A matching retry for this Inbox item is already queued or processing.",
        )
    elif scan_item.status not in {"complete", "failed"}:
        raise HTTPException(
            status_code=409,
            detail=f"The previous matching retry is {scan_item.status} and cannot be repeated.",
        )
    else:
        scan_item.file_path = str(path)
        scan_item.created_at = utc_now()

    scan = db.scalar(
        select(InboxScan).where(InboxScan.id == item.scan_id).with_for_update()
    )
    if scan is None:
        raise HTTPException(status_code=404, detail="Inbox scan not found")
    scan.items_total += 1
    scan_item.status = "queued"
    scan_item.error = None
    item.status = "matching"
    item.error = None
    db.commit()
    return scan_item


def _enqueue_inbox_match_retry(scan_item: ScanItem) -> None:
    try:
        process_inbox_match.apply_async(
            args=[str(scan_item.id), str(scan_item.scan_id)],
            task_id=str(scan_item.id),
            priority=INBOX_MATCH_PRIORITY,
        )
    except Exception as error:
        with SessionLocal() as db:
            item = db.scalar(
                select(InboxItem).where(
                    InboxItem.scan_id == scan_item.scan_id,
                    InboxItem.relative_path == scan_item.relative_path,
                )
            )
            if item is not None:
                item.status = _saved_inbox_match_status(db, item.id)
                item.error = f"Could not enqueue Library match retry: {error}"
                db.commit()
        _finish_scan_item(scan_item.id, error)
        raise


def _saved_inbox_match_status(db, item_id: UUID) -> str:
    match_types = set(
        db.scalars(
            select(InboxMatch.match_type).where(
                InboxMatch.inbox_item_id == item_id
            )
        ).all()
    )
    if "exact" in match_types:
        return "exact_duplicate"
    if "visual" in match_types:
        return "possible_match"
    return "unmatched"


@app.post(
    "/api/inbox/items/{item_id}/retry-match",
    response_model=InboxMatchRetryResult,
    status_code=202,
)
def retry_inbox_item_match(item_id: UUID) -> InboxMatchRetryResult:
    with SessionLocal() as db:
        item = db.scalar(select(InboxItem).where(InboxItem.id == item_id).with_for_update())
        if item is None:
            raise HTTPException(status_code=404, detail="Inbox item not found")
        scan_item = _prepare_inbox_match_retry(db, item)
        try:
            _enqueue_inbox_match_retry(scan_item)
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not queue matching retry: {error}",
            ) from error
        return InboxMatchRetryResult(
            queued=True,
            message=f"Matching retry queued for {item.relative_path}.",
        )


@app.post(
    "/api/inbox/scans/{scan_id}/retry-unmatched",
    response_model=InboxMatchRetryBatchResult,
    status_code=202,
)
def retry_unmatched_inbox_items(scan_id: UUID) -> InboxMatchRetryBatchResult:
    with SessionLocal() as db:
        if db.get(InboxScan, scan_id) is None:
            raise HTTPException(status_code=404, detail="Inbox scan not found")
        active_actions = select(InboxFileAction.inbox_item_id).where(
            InboxFileAction.status.in_(("moving", "trashed", "restoring"))
        )
        item_ids = list(
            db.scalars(
                select(InboxItem.id)
                .where(
                    InboxItem.scan_id == scan_id,
                    InboxItem.status == "unmatched",
                    InboxItem.id.not_in(active_actions),
                )
                .order_by(InboxItem.relative_path)
            )
        )

        queued_items: list[ScanItem] = []
        errors: list[str] = []
        skipped = 0
        for candidate_id in item_ids:
            item = db.scalar(
                select(InboxItem)
                .where(InboxItem.id == candidate_id)
                .with_for_update()
            )
            if item is None or item.status != "unmatched":
                skipped += 1
                continue
            try:
                queued_items.append(_prepare_inbox_match_retry(db, item))
            except HTTPException as error:
                errors.append(f"{item.relative_path}: {error.detail}")
        queued = 0
        for scan_item in queued_items:
            try:
                _enqueue_inbox_match_retry(scan_item)
                queued += 1
            except Exception as error:
                errors.append(f"{scan_item.relative_path}: Could not queue retry: {error}")
        return InboxMatchRetryBatchResult(
            queued=queued,
            skipped=skipped,
            errors=errors,
        )


@app.post(
    "/api/inbox/items/{item_id}/trash",
    response_model=TrashItemResult,
    status_code=201,
)
def move_inbox_item_to_trash(item_id: UUID) -> TrashItemResult:
    with SessionLocal() as db:
        item = db.get(InboxItem, item_id)
        if item is None:
            raise HTTPException(status_code=404, detail="Inbox item not found")
        if item.status not in {"exact_duplicate", "possible_match"}:
            raise HTTPException(
                status_code=409,
                detail="Only reviewed duplicate candidates can be moved to trash",
            )
        action = _move_inbox_item_file(
            db, item, trash_relative_path=item.relative_path
        )
        return _trash_result(action, item)


@app.post(
    "/api/inbox/scans/{scan_id}/exact/trash",
    response_model=InboxExactTrashResult,
)
def move_exact_inbox_items_to_trash(
    scan_id: UUID, request: InboxExactTrashRequest
) -> InboxExactTrashResult:
    with SessionLocal() as db:
        moved = 0
        failures: list[InboxExactTrashFailure] = []
        seen_ids: set[UUID] = set()
        for item_id in request.item_ids:
            if item_id in seen_ids:
                continue
            seen_ids.add(item_id)
            item = db.scalar(
                select(InboxItem)
                .where(InboxItem.id == item_id)
                .with_for_update()
            )
            if item is None:
                failures.append(
                    InboxExactTrashFailure(
                        inbox_item_id=item_id,
                        relative_path=str(item_id),
                        error="Inbox item no longer exists",
                    )
                )
                continue
            if item.scan_id != scan_id or item.status != "exact_duplicate":
                failures.append(
                    InboxExactTrashFailure(
                        inbox_item_id=item.id,
                        relative_path=item.relative_path,
                        error="Item is not an exact match in this Inbox scan",
                    )
                )
                continue
            try:
                _move_inbox_item_file(
                    db, item, trash_relative_path=item.relative_path
                )
            except HTTPException as error:
                failures.append(
                    InboxExactTrashFailure(
                        inbox_item_id=item.id,
                        relative_path=item.relative_path,
                        error=str(error.detail),
                    )
                )
            else:
                moved += 1
        return InboxExactTrashResult(moved=moved, failed=failures)


@app.post(
    "/api/inbox/damaged/trash",
    response_model=DamagedTrashResult,
)
def move_damaged_inbox_items_to_trash() -> DamagedTrashResult:
    with SessionLocal() as db:
        active_actions = select(InboxFileAction.inbox_item_id).where(
            InboxFileAction.status.in_(("moving", "trashed", "restoring"))
        )
        items = db.scalars(
            select(InboxItem)
            .where(
                InboxItem.status == "damaged",
                InboxItem.id.not_in(active_actions),
            )
            .order_by(InboxItem.relative_path)
        ).all()
        results = []
        for item in items:
            trash_relative_path = f"damaged/{item.relative_path}"
            try:
                action = _move_inbox_item_file(
                    db, item, trash_relative_path=trash_relative_path
                )
                results.append(
                    DamagedTrashFileResult(
                        inbox_item_id=item.id,
                        relative_path=item.relative_path,
                        trash_relative_path=trash_relative_path,
                        status="trashed",
                        error=None,
                    )
                )
            except HTTPException as error:
                results.append(
                    DamagedTrashFileResult(
                        inbox_item_id=item.id,
                        relative_path=item.relative_path,
                        trash_relative_path=None,
                        status="failed",
                        error=str(error.detail),
                    )
                )
        return DamagedTrashResult(results=results)


@app.get("/api/trash", response_model=TrashInventory)
def list_trash(
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
    check_files: bool = Query(default=False),
) -> TrashInventory:
    with SessionLocal() as db:
        trash_root = _resolve_directory(settings.trash_root, "Trash")
        _cleanup_empty_trash_records(db, trash_root)
        if check_files:
            active_action = db.scalar(
                select(InboxFileAction.id)
                .where(InboxFileAction.status.in_(("moving", "restoring")))
                .limit(1)
            )
            if active_action is None:
                actions = db.scalars(
                    select(InboxFileAction).where(
                        InboxFileAction.status == "trashed"
                    )
                ).all()
                stale_action_ids = [
                    action.id
                    for action in actions
                    if not _regular_file_exists(
                        trash_root, _trash_relative_path(action), "Trash"
                    )
                ]
                if stale_action_ids:
                    db.execute(
                        delete(InboxFileAction).where(
                            InboxFileAction.id.in_(stale_action_ids)
                        )
                    )
                    db.commit()
                _cleanup_empty_trash_records(db, trash_root)
        total = db.scalar(
            select(func.count())
            .select_from(InboxFileAction)
            .join(InboxItem, InboxItem.id == InboxFileAction.inbox_item_id)
            .where(InboxFileAction.status == "trashed")
        ) or 0
        rows = db.execute(
            select(InboxFileAction, InboxItem)
            .join(InboxItem, InboxItem.id == InboxFileAction.inbox_item_id)
            .where(InboxFileAction.status == "trashed")
            .order_by(
                InboxFileAction.created_at.desc(),
                InboxFileAction.id.desc(),
            )
            .offset(offset)
            .limit(limit)
        ).all()
        return TrashInventory(
            items=[_trash_result(action, item) for action, item in rows],
            total=total,
            offset=offset,
            limit=limit,
        )


@app.post("/api/trash/{action_id}/restore", response_model=TrashItemResult)
def restore_trash_item(action_id: UUID) -> TrashItemResult:
    with SessionLocal() as db:
        action = db.get(InboxFileAction, action_id)
        if action is None:
            raise HTTPException(status_code=404, detail="Trash action not found")
        if action.status != "trashed":
            raise HTTPException(status_code=409, detail="This file is not currently in trash")
        item = db.get(InboxItem, action.inbox_item_id)
        if item is None:
            raise HTTPException(status_code=409, detail="The associated inbox record is missing")
        try:
            inbox_root, trash_root = _move_roots()
        except FileNotFoundError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except OSError as error:
            raise HTTPException(
                status_code=500,
                detail=f"Could not access inbox or trash: {error}",
            ) from error

        try:
            source = _safe_file_path(
                trash_root, _trash_relative_path(action), create_parents=False
            )
            source_stat = source.lstat()
        except FileNotFoundError as error:
            if not _cleanup_empty_trash_records(db, trash_root):
                _remove_stale_trash_action(db, action)
            raise HTTPException(
                status_code=409,
                detail="The trashed file is no longer available.",
            ) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except OSError as error:
            raise HTTPException(
                status_code=500,
                detail=f"Could not inspect trashed file: {error}",
            ) from error

        if source.is_symlink() or not stat.S_ISREG(source_stat.st_mode):
            if not _cleanup_empty_trash_records(db, trash_root):
                _remove_stale_trash_action(db, action)
            raise HTTPException(
                status_code=409,
                detail="The trashed path is no longer a regular file.",
            )

        try:
            destination = _safe_file_path(
                inbox_root, action.relative_path, create_parents=True
            )
            if destination.exists() or destination.is_symlink():
                raise FileExistsError("A file already exists at the original inbox path")
        except FileExistsError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except FileNotFoundError as error:
            raise HTTPException(status_code=409, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        except OSError as error:
            raise HTTPException(
                status_code=500,
                detail=f"Could not access inbox or trash: {error}",
            ) from error

        action.status = "restoring"
        action.error = None
        db.commit()
        try:
            _move_file_no_overwrite(source, destination)
        except (OSError, ValueError) as error:
            action.status = "trashed"
            action.error = str(error)
            db.commit()
            if isinstance(error, FileExistsError):
                raise HTTPException(status_code=409, detail=str(error)) from error
            if isinstance(error, FileNotFoundError):
                raise HTTPException(status_code=409, detail=str(error)) from error
            raise HTTPException(
                status_code=500,
                detail=f"Could not restore file to inbox: {error}",
            ) from error
        action.status = "restored"
        action.restored_at = utc_now()
        db.commit()
        return _trash_result(action, item)


@app.get("/api/inbox/items/{item_id}/thumbnail")
def inbox_thumbnail(item_id: UUID) -> FileResponse:
    with SessionLocal() as db:
        item = db.get(InboxItem, item_id)
        if item is None or not item.thumbnail_path:
            raise HTTPException(status_code=404, detail="Inbox preview is not available")
    path = inbox_preview_path(settings.preview_root, item_id)
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Inbox preview is not available")
    return FileResponse(path, media_type="image/jpeg")


@app.get("/api/inbox/items/{item_id}/storyboard/{frame_index}")
def inbox_storyboard_frame(item_id: UUID, frame_index: int) -> FileResponse:
    with SessionLocal() as db:
        item = db.get(InboxItem, item_id)
        if (
            item is None
            or not item.is_video
            or frame_index < 0
            or frame_index >= item.video_frame_count
        ):
            raise HTTPException(status_code=404, detail="Video storyboard frame not found")
    path = inbox_storyboard_preview_path(
        settings.preview_root, item_id, frame_index
    )
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Video storyboard frame not found")
    return FileResponse(path, media_type="image/jpeg")


@app.get("/api/workers", response_model=WorkerState)
def worker_state() -> WorkerState:
    worker_roles: dict[str, str] = {}
    worker_assignments: dict[str, tuple[str, ...]] = {}
    try:
        paused = control_redis.get("workers:paused") == "1"
        worker_rows: list[tuple[str, datetime, list[dict[str, str]]]] = []
        for key in control_redis.scan_iter("workers:heartbeat:*"):
            hostname = key.rsplit(":", 1)[-1]
            heartbeat = control_redis.hgetall(key)
            if not heartbeat.get("heartbeat_at"):
                continue
            worker_roles[hostname] = heartbeat.get("role", "processing")
            assignment = control_redis.get(f"workers:queues:{hostname}")
            worker_assignments[hostname] = (
                tuple(json.loads(assignment)) if assignment else ()
            )
            heartbeat_at = datetime.fromisoformat(heartbeat["heartbeat_at"])
            if heartbeat_at.tzinfo is None:
                heartbeat_at = heartbeat_at.replace(tzinfo=timezone.utc)
            if utc_now() - heartbeat_at > timedelta(minutes=30):
                continue
            active_tasks: list[dict[str, str]] = []
            legacy_active = control_redis.hgetall(f"workers:active:{hostname}")
            if legacy_active.get("task_id"):
                active_tasks.append(legacy_active)
            for active_key in control_redis.scan_iter(f"workers:active:{hostname}:*"):
                active = control_redis.hgetall(active_key)
                if active.get("task_id") and all(
                    task["task_id"] != active["task_id"] for task in active_tasks
                ):
                    active_tasks.append(active)
            worker_rows.append((hostname, heartbeat_at, active_tasks))
        live_photo_task_ids = _live_photo_task_ids()
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Worker control unavailable: {error}") from error
    with SessionLocal() as db:
        pending = db.scalar(
            select(func.count()).select_from(PhotoJob).where(PhotoJob.status == "queued")
        )
        processing = db.scalar(
            select(func.count()).select_from(PhotoJob).where(PhotoJob.status == "processing")
        )
        recent_rows = db.execute(
            select(PhotoJob, Photo.file_path)
            .join(Photo, Photo.id == PhotoJob.photo_id)
            .order_by(PhotoJob.created_at.desc())
            .limit(50)
        ).all()
        recent_jobs = [
            RecentJob(
                id=job.id,
                scan_id=job.scan_id,
                photo_id=job.photo_id,
                file_path=file_path,
                status=job.status,
                error=job.error,
                created_at=job.created_at,
            )
            for job, file_path in recent_rows
        ]
        recent_inbox_processing = [
            RecentInboxTask.model_validate(item, from_attributes=True)
            for item in db.scalars(
                select(ScanItem)
                .where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.item_kind == "file",
                )
                .order_by(ScanItem.created_at.desc())
                .limit(50)
            ).all()
        ]
        recent_inbox_matching = [
            RecentInboxTask.model_validate(item, from_attributes=True)
            for item in db.scalars(
                select(ScanItem)
                .where(
                    ScanItem.scan_type == "inbox",
                    ScanItem.item_kind.in_(("match", "match_retry")),
                )
                .order_by(ScanItem.created_at.desc())
                .limit(50)
            ).all()
        ]
        active_library_scans = set(
            db.scalars(
                select(Scan.id).where(Scan.status.in_(("queued", "scanning")))
            )
        )
        active_inbox_scans = set(
            db.scalars(
                select(InboxScan.id).where(
                    InboxScan.status.in_(("queued", "scanning"))
                )
            )
        )
        active_library_item_ids: set[UUID] = set()
        active_inbox_item_ids: set[UUID] = set()
        active_photo_job_ids: list[UUID] = []
        for _, _, active_tasks in worker_rows:
            for active in active_tasks:
                task_id = active.get("task_id", "")
                task_name = active.get("task_name")
                if task_name == "app.process_photo":
                    try:
                        active_photo_job_ids.append(UUID(task_id))
                    except ValueError:
                        continue
                elif task_name == "app.process_library_item":
                    try:
                        active_library_item_ids.add(UUID(task_id))
                    except ValueError:
                        continue
                elif task_name in {
                    "app.process_inbox_item",
                    "app.process_inbox_match",
                }:
                    try:
                        active_inbox_item_ids.add(UUID(task_id))
                    except ValueError:
                        continue

        visible_photo_job_ids = {
            str(job_id)
            for job_id in db.scalars(
                select(PhotoJob.id).where(
                    PhotoJob.id.in_(active_photo_job_ids),
                    PhotoJob.status.in_(("processing", "complete", "failed")),
                )
            )
        } if active_photo_job_ids else set()
        visible_library_items: set[str] = set()
        if active_library_item_ids and active_library_scans:
            visible_library_items = {
                str(item_id)
                for item_id in db.scalars(
                    select(ScanItem.id).where(
                        ScanItem.id.in_(active_library_item_ids),
                        ScanItem.scan_type == "library",
                        ScanItem.scan_id.in_(active_library_scans),
                        ScanItem.status.in_(("processing", "complete", "failed")),
                    )
                )
            }
        visible_inbox_items: set[str] = set()
        if active_inbox_item_ids and active_inbox_scans:
            visible_inbox_items = {
                str(item_id)
                for item_id in db.scalars(
                    select(ScanItem.id).where(
                        ScanItem.id.in_(active_inbox_item_ids),
                        ScanItem.scan_type == "inbox",
                        ScanItem.scan_id.in_(active_inbox_scans),
                        ScanItem.status.in_(("processing", "complete", "failed")),
                    )
                )
            }
        valid_active_scan_ids = {
            str(scan_id) for scan_id in active_library_scans | active_inbox_scans
        }
        for index, (hostname, heartbeat_at, active_tasks) in enumerate(worker_rows):
            filtered_tasks = []
            for active in active_tasks:
                task_name = active.get("task_name")
                if task_name == "app.process_photo":
                    try:
                        UUID(active.get("task_id", ""))
                    except ValueError:
                        is_active = True
                    else:
                        is_active = active.get("task_id") in visible_photo_job_ids
                elif task_name == "app.process_library_item":
                    is_active = active.get("task_id") in visible_library_items
                elif task_name in {
                    "app.process_inbox_item",
                    "app.process_inbox_match",
                }:
                    is_active = active.get("task_id") in visible_inbox_items
                elif task_name in {"app.scan_library", "app.scan_inbox"}:
                    is_active = active.get("scan_id") in valid_active_scan_ids
                else:
                    is_active = True
                if is_active:
                    filtered_tasks.append(active)
            worker_rows[index] = (hostname, heartbeat_at, filtered_tasks)

        active_scan_conditions = []
        if active_library_scans:
            active_scan_conditions.append(
                (ScanItem.scan_type == "library")
                & ScanItem.scan_id.in_(active_library_scans)
            )
        if active_inbox_scans:
            active_scan_conditions.append(
                (ScanItem.scan_type == "inbox")
                & ScanItem.scan_id.in_(active_inbox_scans)
            )
        scan_item_counts = {
            "library_scan_items_queued": 0,
            "library_scan_items_processing": 0,
            "inbox_analysis_items_queued": 0,
            "inbox_analysis_items_processing": 0,
            "inbox_matching_items_queued": 0,
            "inbox_matching_items_processing": 0,
        }
        if active_scan_conditions:
            grouped_scan_items = db.execute(
                select(
                    ScanItem.scan_type,
                    ScanItem.item_kind,
                    ScanItem.status,
                    func.count(),
                )
                .where(
                    or_(*active_scan_conditions),
                    ScanItem.status.in_(("queued", "processing")),
                )
                .group_by(
                    ScanItem.scan_type,
                    ScanItem.item_kind,
                    ScanItem.status,
                )
            )
            for scan_type, item_kind, status, count in grouped_scan_items:
                state = "queued" if status == "queued" else "processing"
                if scan_type == "library":
                    count_key = f"library_scan_items_{state}"
                elif item_kind in {"match", "match_retry"}:
                    count_key = f"inbox_matching_items_{state}"
                else:
                    count_key = f"inbox_analysis_items_{state}"
                scan_item_counts[count_key] += count
        queued_scan_items = (
            scan_item_counts["library_scan_items_queued"]
            + scan_item_counts["inbox_analysis_items_queued"]
            + scan_item_counts["inbox_matching_items_queued"]
        )
        processing_scan_items = (
            scan_item_counts["library_scan_items_processing"]
            + scan_item_counts["inbox_analysis_items_processing"]
            + scan_item_counts["inbox_matching_items_processing"]
        )
        active_job_ids: list[UUID] = []
        active_scan_ids: list[UUID] = []
        for _, heartbeat_at, active_tasks in worker_rows:
            if utc_now() - heartbeat_at > timedelta(seconds=30):
                continue
            for active in active_tasks:
                try:
                    task_id = UUID(active["task_id"])
                except (KeyError, ValueError):
                    continue
                if active.get("task_name") == "app.process_photo":
                    active_job_ids.append(task_id)
                elif active.get("task_name") in {
                    "app.scan_library",
                    "app.process_library_item",
                }:
                    try:
                        active_scan_ids.append(UUID(active["scan_id"]))
                    except (KeyError, ValueError):
                        continue

        live_photo_job_ids: set[UUID] = set()
        for task_id in live_photo_task_ids:
            try:
                live_photo_job_ids.add(UUID(task_id))
            except ValueError:
                continue
        live_photo_ids = (
            set(
                db.scalars(
                    select(PhotoJob.photo_id).where(
                        PhotoJob.id.in_(live_photo_job_ids)
                    )
                )
            )
            if live_photo_job_ids
            else set()
        )
        active_processing_conditions = []
        if live_photo_job_ids:
            active_processing_conditions.append(
                PhotoJob.id.in_(live_photo_job_ids)
            )
        if live_photo_ids:
            active_processing_conditions.append(PhotoJob.photo_id.in_(live_photo_ids))
        active_processing_jobs = 0
        if active_processing_conditions:
            active_processing_jobs = db.scalar(
                select(func.count())
                .select_from(PhotoJob)
                .where(
                    PhotoJob.status == "processing",
                    or_(*active_processing_conditions),
                )
            ) or 0
        active_job_details = {
            str(job_id): (file_path, finished, total, status)
            for job_id, file_path, finished, total, status in db.execute(
                select(
                    PhotoJob.id,
                    Photo.file_path,
                    Scan.jobs_finished,
                    Scan.jobs_total,
                    Scan.status,
                )
                .join(Photo, Photo.id == PhotoJob.photo_id)
                .join(Scan, Scan.id == PhotoJob.scan_id)
                .where(PhotoJob.id.in_(active_job_ids))
            )
        } if active_job_ids else {}
        active_scan_progress = {
            str(scan_id): (finished, total, status)
            for scan_id, finished, total, status in db.execute(
                select(Scan.id, Scan.jobs_finished, Scan.jobs_total, Scan.status)
                .where(Scan.id.in_(active_scan_ids))
            )
        } if active_scan_ids else {}

    workers = []
    for hostname, heartbeat_at, active_tasks in worker_rows:
        role = worker_roles.get(hostname, "processing")
        role = (
            role
            if role in {"traversal", "processing", "matching", "video"}
            else "processing"
        )
        assigned_queues = worker_assignments.get(hostname, ())
        worker_queue = next(
            (
                queue_role
                for queue_name, queue_role in WORKER_STATUS_QUEUE_ORDER
                if queue_name in assigned_queues
            ),
            role,
        )
        online = (utc_now() - heartbeat_at) <= timedelta(seconds=30)
        task_results = []
        for active in active_tasks:
            active_task_id = active.get("task_id", "")
            job_details = active_job_details.get(active_task_id)
            scan_progress = active_scan_progress.get(active.get("scan_id", ""))
            if job_details:
                job_photo_path, jobs_finished, jobs_total, scan_status = job_details
            elif scan_progress:
                job_photo_path = None
                jobs_finished, jobs_total, scan_status = scan_progress
            else:
                job_photo_path = None
                jobs_finished = jobs_total = scan_status = None
            active_photo_path = active.get("current_path") or job_photo_path
            try:
                active_started_at = datetime.fromisoformat(active["started_at"])
                if active_started_at.tzinfo is None:
                    active_started_at = active_started_at.replace(tzinfo=timezone.utc)
            except (KeyError, ValueError):
                active_started_at = None

            def active_count(name: str) -> int | None:
                value = active.get(name)
                return int(value) if value and value.isdecimal() else None

            task_results.append(
                WorkerTaskInfo(
                    task_id=active_task_id,
                    task_name=active.get("task_name", "Unknown task"),
                    scan_id=active.get("scan_id"),
                    active_photo_path=active_photo_path,
                    active_stage=active.get("stage"),
                    active_started_at=active_started_at,
                    active_scan_status=scan_status,
                    active_scan_jobs_finished=jobs_finished,
                    active_scan_jobs_total=jobs_total,
                    active_library_files_discovered=active_count(
                        "library_files_discovered"
                    ),
                    active_library_jobs_queued=active_count("library_jobs_queued"),
                    active_inbox_catalog_photos_checked=active_count(
                        "inbox_catalog_photos_checked"
                    ),
                    active_inbox_catalog_photos_total=active_count(
                        "inbox_catalog_photos_total"
                    ),
                    active_inbox_visual_candidates_checked=active_count(
                        "inbox_visual_candidates_checked"
                    ),
                    active_inbox_visual_candidates_total=active_count(
                        "inbox_visual_candidates_total"
                    ),
                    active_inbox_items_checked=active_count("inbox_items_checked"),
                    active_inbox_exact_matches=active_count("inbox_exact_matches"),
                    active_inbox_possible_matches=active_count(
                        "inbox_possible_matches"
                    ),
                    active_inbox_unmatched=active_count("inbox_unmatched"),
                    active_inbox_damaged=active_count("inbox_damaged"),
                )
            )
        workers.append(
            WorkerInfo(
                name=hostname,
                queue=worker_queue,
                online=online,
                heartbeat_at=heartbeat_at,
                active_tasks=task_results,
            )
        )
    return WorkerState(
        paused=paused,
        pending_jobs=pending or 0,
        processing_jobs=processing or 0,
        live_processing_jobs=active_processing_jobs,
        queued_scan_items=queued_scan_items,
        processing_scan_items=processing_scan_items,
        **scan_item_counts,
        orphaned_processing_jobs=max((processing or 0) - active_processing_jobs, 0),
        workers=workers,
        recent_jobs=recent_jobs,
        recent_inbox_processing=recent_inbox_processing,
        recent_inbox_matching=recent_inbox_matching,
    )


def _active_or_reserved_task_ids() -> set[str]:
    task_ids: set[str] = set()
    for pattern in ("workers:active:*", "workers:reserved:*"):
        for key in control_redis.scan_iter(pattern):
            task_id = control_redis.hget(key, "task_id")
            if task_id:
                task_ids.add(task_id)
    return task_ids


WORKER_SLOT_LIMIT = 10
WORKER_QUEUE_ROLE = {
    "traversal": "traversal",
    "processing": "processing",
    "matching": "matching",
    "video": "video",
}
WORKER_QUEUE_NAME = {
    "traversal": TRAVERSAL_QUEUE,
    "processing": WORKER_QUEUE,
    "matching": MATCHING_QUEUE,
    "video": VIDEO_QUEUE,
}


def _configured_queue_capacities() -> dict[str, int]:
    capacities = DEFAULT_WORKER_CAPACITIES.copy()
    for queue, value in control_redis.hgetall(WORKER_CAPACITIES_KEY).items():
        if queue not in capacities:
            raise ValueError(f"Unknown worker queue capacity setting: {queue}")
        try:
            capacity = int(value)
        except ValueError as error:
            raise ValueError(
                f"Invalid configured capacity for queue {queue}: {value}"
            ) from error
        if capacity < 1 or capacity > 7:
            raise ValueError(
                f"Configured capacity for queue {queue} is out of range: {capacity}"
            )
        capacities[queue] = capacity
    capacities[TRAVERSAL_QUEUE] = 1
    if sum(capacities.values()) > WORKER_SLOT_LIMIT:
        raise ValueError("Configured worker capacities exceed the combined slot limit")
    return capacities


def _worker_heartbeat_for_queue(queue: str) -> dict[str, str] | None:
    expected_role = WORKER_QUEUE_ROLE[queue]
    for key in control_redis.scan_iter("workers:heartbeat:*"):
        heartbeat = control_redis.hgetall(key)
        if heartbeat.get("role") != expected_role:
            continue
        try:
            heartbeat_at = datetime.fromisoformat(heartbeat["heartbeat_at"])
        except (KeyError, ValueError):
            continue
        if heartbeat_at.tzinfo is None:
            heartbeat_at = heartbeat_at.replace(tzinfo=timezone.utc)
        if utc_now() - heartbeat_at <= timedelta(seconds=30):
            return heartbeat
    return None


def _effective_queue_capacities(
    configured_capacities: dict[str, int],
) -> dict[str, int]:
    effective_capacities = {}
    for queue, configured_capacity in configured_capacities.items():
        heartbeat = _worker_heartbeat_for_queue(queue)
        reported_capacity = (
            int(heartbeat["current_capacity"])
            if heartbeat and heartbeat.get("current_capacity", "").isdecimal()
            else configured_capacity
        )
        effective_capacities[queue] = max(configured_capacity, reported_capacity)
    return effective_capacities


def _worker_queue_info(
    queue: str,
    label: str,
    pending: int,
    configured_capacity: int,
    maximum_capacity: int,
) -> WorkerQueueInfo:
    heartbeat = _worker_heartbeat_for_queue(queue)
    current_capacity = (
        int(heartbeat["current_capacity"])
        if heartbeat and heartbeat.get("current_capacity", "").isdecimal()
        else None
    )
    capacity_error = (
        heartbeat.get("capacity_error") if heartbeat else None
    ) or (
        None
        if heartbeat
        else f"No live {WORKER_QUEUE_ROLE[queue]} worker is reporting."
    )
    if heartbeat is None:
        capacity_status = "unavailable"
    elif capacity_error:
        capacity_status = "error"
    elif current_capacity is None:
        capacity_status = "adjusting"
    elif current_capacity > configured_capacity:
        capacity_status = "draining"
    elif current_capacity < configured_capacity:
        capacity_status = "adjusting"
    else:
        capacity_status = "ready"
    return WorkerQueueInfo(
        queue=queue,
        label=label,
        pending=pending,
        current_capacity=current_capacity,
        configured_capacity=configured_capacity,
        minimum_capacity=1,
        maximum_capacity=maximum_capacity,
        capacity_status=capacity_status,
        capacity_error=capacity_error,
    )


@app.get("/api/queues", response_model=WorkerQueueInventory)
def worker_queue_inventory() -> WorkerQueueInventory:
    try:
        paused = control_redis.get("workers:paused") == "1"
        active_or_reserved = len(_active_or_reserved_task_ids())
        capacities = _configured_queue_capacities()
        effective_capacities = _effective_queue_capacities(capacities)
        queue_labels = {
            "traversal": "Library and Inbox traversal",
            "processing": "Library files, Inbox analysis, and photo processing",
            "matching": "Inbox matching",
            "video": "Video analysis and processing",
        }
        queue_items = [
            _worker_queue_info(
                queue,
                queue_labels[queue],
                _broker_queue_depth(WORKER_QUEUE_NAME[queue]),
                capacities[queue],
                1
                if queue == "traversal"
                else min(
                    7,
                    max(
                        1,
                        WORKER_SLOT_LIMIT
                        - sum(effective_capacities.values())
                        + effective_capacities[queue],
                    ),
                ),
            )
            for queue in ("traversal", "processing", "matching", "video")
        ]
    except Exception as error:
        raise HTTPException(
            status_code=503, detail=f"Could not inspect worker queues: {error}"
        ) from error
    return WorkerQueueInventory(
        paused=paused,
        active_or_reserved_tasks=active_or_reserved,
        clear_ready=paused and active_or_reserved == 0,
        queues=queue_items,
    )


@app.put("/api/queues/capacity", response_model=WorkerQueueInventory)
def set_worker_queue_capacity(
    request: WorkerQueueCapacityRequest,
) -> WorkerQueueInventory:
    lock_key = "workers:capacity:lock"
    lock_token = str(uuid4())
    try:
        if not control_redis.set(lock_key, lock_token, nx=True, ex=30):
            raise HTTPException(
                status_code=409,
                detail="Another worker-capacity change is already in progress.",
            )
        if _worker_heartbeat_for_queue(request.queue) is None:
            raise HTTPException(
                status_code=503,
                detail=f"No live {WORKER_QUEUE_ROLE[request.queue]} worker is reporting.",
            )
        capacities = _configured_queue_capacities()
        updated_capacities = {**capacities, request.queue: request.capacity}
        effective_capacities = _effective_queue_capacities(updated_capacities)
        total_capacity = sum(effective_capacities.values())
        if (
            request.capacity > capacities[request.queue]
            and total_capacity > WORKER_SLOT_LIMIT
        ):
            raise HTTPException(
                status_code=409,
                detail=(
                    f"This change would require up to {total_capacity} worker slots "
                    "while existing pools drain; "
                    f"the combined limit is {WORKER_SLOT_LIMIT}."
                ),
            )
        control_redis.hset(
            WORKER_CAPACITIES_KEY,
            mapping={request.queue: request.capacity},
        )
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not update worker capacity: {error}",
        ) from error
    finally:
        try:
            control_redis.eval(
                "if redis.call('get', KEYS[1]) == ARGV[1] then "
                "return redis.call('del', KEYS[1]) else return 0 end",
                1,
                lock_key,
                lock_token,
            )
        except Exception:
            logger.exception("Could not release worker capacity lock")
    return worker_queue_inventory()


def _mark_queued_scan_items_interrupted(
    *, queue: Literal["processing", "matching", "video"]
) -> tuple[int, set[UUID]]:
    error_message = f"Queued work was cleared from the {queue} queue."
    with SessionLocal() as db:
        queued_items = db.scalars(
            select(ScanItem).where(
                ScanItem.status == "queued",
                ScanItem.scan_type.in_(("library", "inbox")),
            )
        ).all()
        selected_items = []
        for item in queued_items:
            is_video = Path(item.file_path).suffix.lower() in VIDEO_EXTENSIONS
            matches_queue = (
                queue == "matching"
                and item.scan_type == "inbox"
                and item.item_kind in {"match", "match_retry"}
            )
            processing_queue = (
                queue == "processing"
                and (
                    item.scan_type == "library"
                    or (
                        item.scan_type == "inbox"
                        and item.item_kind not in {"match", "match_retry"}
                        and not is_video
                    )
                )
            )
            video_queue = (
                queue == "video"
                and item.scan_type == "inbox"
                and item.item_kind not in {"match", "match_retry"}
                and is_video
            )
            if matches_queue or processing_queue or video_queue:
                selected_items.append(item)
                if item.scan_type == "inbox":
                    inbox_item = db.scalar(
                        select(InboxItem).where(
                            InboxItem.scan_id == item.scan_id,
                            InboxItem.relative_path == item.relative_path,
                        )
                    )
                    if inbox_item is not None:
                        inbox_item.status = (
                            "unmatched" if matches_queue else "interrupted"
                        )
                        inbox_item.error = error_message
        selected_ids = [item.id for item in selected_items]
        scan_ids = {item.scan_id for item in selected_items}
        db.commit()
    for item_id in selected_ids:
        _finish_scan_item(item_id, RuntimeError(error_message))
    return len(selected_ids), scan_ids


def _fail_queued_photo_jobs(*, is_video: bool) -> tuple[int, set[UUID]]:
    error_message = (
        "Queued video work was cleared from its queue."
        if is_video
        else "Queued photo work was cleared from its queue."
    )
    with SessionLocal() as db:
        rows = db.execute(
            select(PhotoJob, Photo)
            .join(Photo, Photo.id == PhotoJob.photo_id)
            .where(
                PhotoJob.status == "queued",
                Photo.is_video.is_(is_video),
            )
        ).all()
        scan_ids: set[UUID] = set()
        for job, photo in rows:
            job.status = "failed"
            job.error = error_message
            photo.processing_status = "failed"
            photo.processing_error = error_message
            scan = db.get(Scan, job.scan_id)
            if scan is not None:
                scan.jobs_finished += 1
                scan.status = "failed"
                scan.error = scan.error or error_message
                scan.finished_at = utc_now()
                scan_ids.add(scan.id)
        if scan_ids:
            db.execute(
                delete(ScanPhotoContribution).where(
                    ScanPhotoContribution.scan_id.in_(scan_ids)
                )
            )
            db.execute(
                delete(ScanSourceCount).where(
                    ScanSourceCount.scan_id.in_(scan_ids)
                )
            )
            db.execute(
                delete(ScanExternalPath).where(
                    ScanExternalPath.scan_id.in_(scan_ids)
                )
            )
        db.commit()
    return len(rows), scan_ids


def _interrupt_traversal_descendants(
    library_scan_ids: set[UUID], inbox_scan_ids: set[UUID]
) -> tuple[int, int]:
    if not library_scan_ids and not inbox_scan_ids:
        return 0, 0

    error_message = (
        "Queued work was interrupted because its traversal task was cleared."
    )
    with SessionLocal() as db:
        scan_items = db.scalars(
            select(ScanItem).where(
                ScanItem.status == "queued",
                or_(
                    and_(
                        ScanItem.scan_type == "library",
                        ScanItem.scan_id.in_(library_scan_ids),
                    ),
                    and_(
                        ScanItem.scan_type == "inbox",
                        ScanItem.scan_id.in_(inbox_scan_ids),
                    ),
                ),
            )
        ).all()
        for item in scan_items:
            if item.scan_type == "inbox":
                inbox_item = db.scalar(
                    select(InboxItem).where(
                        InboxItem.scan_id == item.scan_id,
                        InboxItem.relative_path == item.relative_path,
                    )
                )
                if inbox_item is not None:
                    inbox_item.status = (
                        "unmatched"
                        if item.item_kind in {"match", "match_retry"}
                        else "interrupted"
                    )
                    inbox_item.error = error_message

        photo_jobs = db.execute(
            select(PhotoJob, Photo)
            .join(Photo, Photo.id == PhotoJob.photo_id)
            .where(
                PhotoJob.status == "queued",
                PhotoJob.scan_id.in_(library_scan_ids),
            )
        ).all()
        for job, photo in photo_jobs:
            job.status = "failed"
            job.error = error_message
            photo.processing_status = "failed"
            photo.processing_error = error_message
            scan = db.get(Scan, job.scan_id)
            if scan is not None:
                scan.jobs_finished += 1
                scan.error = scan.error or error_message
        item_ids = [item.id for item in scan_items]
        db.commit()

    for item_id in item_ids:
        _finish_scan_item(item_id, RuntimeError(error_message))
    return len(item_ids), len(photo_jobs)


@app.post(
    "/api/queues/clear",
    response_model=WorkerQueueClearResult,
)
def clear_worker_queue(request: WorkerQueueClearRequest) -> WorkerQueueClearResult:
    try:
        if control_redis.get("workers:paused") != "1":
            raise HTTPException(
                status_code=409,
                detail="Pause workers before clearing a queue.",
            )
        active_tasks = _active_or_reserved_task_ids()
        if active_tasks:
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Wait for {len(active_tasks)} active or reserved task(s) to finish "
                    "before clearing a queue."
                ),
            )
        queue_name = {
            "traversal": TRAVERSAL_QUEUE,
            "processing": WORKER_QUEUE,
            "matching": MATCHING_QUEUE,
            "video": VIDEO_QUEUE,
        }[request.queue]
        with celery_app.connection_for_write() as connection:
            channel = connection.channel()
            purged_messages = (
                celery_app.amqp.queues[queue_name].bind(channel).purge()
            )

        interrupted_scans = 0
        failed_items = 0
        failed_photo_jobs = 0
        if request.queue == "traversal":
            with SessionLocal() as db:
                scans = db.scalars(
                    select(Scan).where(
                        Scan.status.in_(("queued", "scanning")),
                        Scan.traversal_complete.is_(False),
                    )
                ).all()
                inbox_scans = db.scalars(
                    select(InboxScan).where(
                        InboxScan.status.in_(("queued", "scanning")),
                        InboxScan.traversal_complete.is_(False),
                    )
                ).all()
                for scan in scans:
                    scan.status = "failed"
                    scan.error = TRAVERSAL_QUEUE_CLEARED_ERROR
                    scan.finished_at = utc_now()
                if scans:
                    scan_ids = [scan.id for scan in scans]
                    db.execute(
                        delete(ScanPhotoContribution).where(
                            ScanPhotoContribution.scan_id.in_(scan_ids)
                        )
                    )
                    db.execute(
                        delete(ScanSourceCount).where(
                            ScanSourceCount.scan_id.in_(scan_ids)
                        )
                    )
                    db.execute(
                        delete(ScanExternalPath).where(
                            ScanExternalPath.scan_id.in_(scan_ids)
                        )
                    )
                for scan in inbox_scans:
                    scan.status = "failed"
                    scan.error = TRAVERSAL_QUEUE_CLEARED_ERROR
                    scan.finished_at = utc_now()
                db.commit()
                interrupted_scans = len(scans) + len(inbox_scans)
                library_scan_ids = {scan.id for scan in scans}
                inbox_scan_ids = {scan.id for scan in inbox_scans}
            failed_items, failed_photo_jobs = _interrupt_traversal_descendants(
                library_scan_ids, inbox_scan_ids
            )
            for scan in scans:
                control_redis.delete(_queued_library_scan_key(scan.id))
        elif request.queue == "processing":
            failed_items, item_scans = _mark_queued_scan_items_interrupted(
                queue="processing"
            )
            failed_photo_jobs, photo_scans = _fail_queued_photo_jobs(is_video=False)
            interrupted_scans = len(item_scans | photo_scans)
        elif request.queue == "matching":
            failed_items, item_scans = _mark_queued_scan_items_interrupted(
                queue="matching"
            )
            interrupted_scans = len(item_scans)
        else:
            failed_items, item_scans = _mark_queued_scan_items_interrupted(
                queue="video"
            )
            failed_photo_jobs, photo_scans = _fail_queued_photo_jobs(is_video=True)
            interrupted_scans = len(item_scans | photo_scans)
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            status_code=503, detail=f"Could not clear worker queue: {error}"
        ) from error
    return WorkerQueueClearResult(
        queue=request.queue,
        purged_messages=purged_messages,
        interrupted_scans=interrupted_scans,
        failed_items=failed_items,
        failed_photo_jobs=failed_photo_jobs,
    )


@app.get("/api/reports/library", response_model=LibraryReport)
def library_report() -> LibraryReport:
    groups: dict[str, defaultdict[str, list[int]]] = {
        name: defaultdict(lambda: [0, 0])
        for name in (
            "by_root_folder",
            "by_year",
            "by_year_month",
            "by_camera",
            "by_location",
            "by_file_type",
        )
    }
    total_photos = 0
    total_bytes = 0
    root = settings.photo_root.resolve()
    with SessionLocal() as db:
        rows = db.execute(
            select(
                Photo.file_path,
                Photo.file_size,
                Photo.captured_at,
                Photo.camera_make,
                Photo.camera_model,
                Photo.latitude,
                Photo.longitude,
            )
        ).yield_per(2000)
        for file_path, file_size, captured_at, make, model, latitude, longitude in rows:
            total_photos += 1
            size = file_size or 0
            total_bytes += size
            relative = _relative_catalog_path(file_path, root)
            if relative is None:
                first_component = "(outside library root)"
            elif len(Path(relative).parts) > 1:
                first_component = Path(relative).parts[0]
            else:
                first_component = "(library root)"
            year = str(captured_at.year) if captured_at else "Unknown"
            year_month = captured_at.strftime("%Y-%m") if captured_at else "Unknown"
            camera = " ".join(part.strip() for part in (make, model) if part and part.strip())
            location = "GPS present" if latitude is not None and longitude is not None else "GPS missing"
            file_type = Path(file_path).suffix.lower() or "Unknown"
            for name, value in (
                ("by_root_folder", first_component),
                ("by_year", year),
                ("by_year_month", year_month),
                ("by_camera", camera or "Unknown"),
                ("by_location", location),
                ("by_file_type", file_type),
            ):
                bucket = groups[name][value]
                bucket[0] += 1
                bucket[1] += size

    def to_buckets(name: str) -> list[ReportBucket]:
        return [
            ReportBucket(name=label, photos=values[0], bytes=values[1])
            for label, values in sorted(
                groups[name].items(), key=lambda item: (-item[1][0], item[0].lower())
            )
        ]

    return LibraryReport(
        total_photos=total_photos,
        total_bytes=total_bytes,
        by_root_folder=to_buckets("by_root_folder"),
        by_year=to_buckets("by_year"),
        by_year_month=to_buckets("by_year_month"),
        by_camera=to_buckets("by_camera"),
        by_location=to_buckets("by_location"),
        by_file_type=to_buckets("by_file_type"),
    )


def _preview_issue_rows(db, active_task_ids: set[str]) -> list[PreviewIssue]:
    active_jobs: dict[UUID, list[tuple[UUID, str]]] = defaultdict(list)
    for job_id, photo_id, status in db.execute(
        select(PhotoJob.id, PhotoJob.photo_id, PhotoJob.status).where(
            PhotoJob.status.in_(("queued", "processing"))
        )
    ):
        active_jobs[photo_id].append((job_id, status))

    issues: list[PreviewIssue] = []
    photos = db.execute(
        select(
            Photo.id,
            Photo.file_name,
            Photo.file_path,
            Photo.processing_status,
            Photo.processing_error,
        ).order_by(Photo.file_path, Photo.id)
    ).yield_per(2000)
    for photo_id, file_name, file_path, processing_status, processing_error in photos:
        preview_path = library_preview_path(settings.preview_root, photo_id)
        if processing_status == "complete" and preview_path.is_file():
            continue

        jobs = active_jobs.get(photo_id, [])
        if any(status == "queued" for _, status in jobs):
            retry_state = "queued"
        elif any(str(job_id) in active_task_ids for job_id, _ in jobs):
            retry_state = "processing"
        else:
            original_path = Path(file_path)
            retry_state = (
                "ready"
                if original_path.is_file() and os.access(original_path, os.R_OK)
                else "unavailable"
            )
        issues.append(
            PreviewIssue(
                id=photo_id,
                file_name=file_name,
                file_path=file_path,
                processing_status=processing_status,
                processing_error=processing_error,
                retry_state=retry_state,
            )
        )
    return issues


@app.get("/api/reports/library/preview-issues", response_model=PreviewIssueReport)
def library_preview_issues(
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> PreviewIssueReport:
    try:
        active_task_ids = _live_photo_task_ids()
    except Exception as error:
        raise HTTPException(
            status_code=503, detail=f"Could not inspect active photo jobs: {error}"
        ) from error
    with SessionLocal() as db:
        issues = _preview_issue_rows(db, active_task_ids)
        return PreviewIssueReport(
            total=len(issues),
            retryable=sum(issue.retry_state == "ready" for issue in issues),
            offset=offset,
            limit=limit,
            items=issues[offset : offset + limit],
        )


@app.post(
    "/api/reports/library/preview-issues/retry",
    response_model=PreviewRetryResult,
)
def retry_library_preview_issues() -> PreviewRetryResult:
    try:
        active_task_ids = _live_photo_task_ids()
    except Exception as error:
        raise HTTPException(
            status_code=503, detail=f"Could not inspect active photo jobs: {error}"
        ) from error

    enqueue: list[tuple[PhotoJob, Photo, Scan]] = []
    skipped_unavailable = 0
    skipped_active = 0
    enqueue_errors: list[str] = []
    queued = 0
    scans_by_source: dict[UUID, Scan] = {}
    with SessionLocal() as db:
        issues = _preview_issue_rows(db, active_task_ids)
        sources = {
            source.id: source
            for source in db.scalars(select(Source)).all()
        }
        for issue in issues:
            if issue.retry_state in {"queued", "processing"}:
                skipped_active += 1
                continue
            if issue.retry_state == "unavailable":
                skipped_unavailable += 1
                continue
            photo = db.get(Photo, issue.id)
            if photo is None:
                skipped_unavailable += 1
                continue
            source = sources.get(photo.source_id)
            if source is None:
                skipped_unavailable += 1
                continue
            scan = scans_by_source.get(source.id)
            if scan is None:
                scan = Scan(source_id=source.id, status="queued")
                scans_by_source[source.id] = scan
                db.add(scan)
                db.flush()
            old_processing_jobs = db.scalars(
                select(PhotoJob).where(
                    PhotoJob.photo_id == photo.id,
                    PhotoJob.status == "processing",
                )
            ).all()
            for old_job in old_processing_jobs:
                if str(old_job.id) not in active_task_ids:
                    old_job.status = "failed"
                    old_job.error = (
                        "Superseded by retry after its worker task was no longer active."
                    )
            job = PhotoJob(scan_id=scan.id, photo_id=photo.id)
            db.add(job)
            scan.jobs_total += 1
            photo.processing_status = "queued"
            enqueue.append((job, photo, scan))

        db.commit()
        scan_ids = [scan.id for scan in scans_by_source.values()]
        for job, photo, scan in enqueue:
            try:
                enqueue_photo_job(job, photo)
            except Exception as error:
                job.status = "failed"
                job.error = str(error)
                photo.processing_status = "failed"
                photo.processing_error = f"Could not enqueue preview retry: {error}"
                scan_error = f"Could not enqueue {photo.file_name}: {error}"
                db.execute(
                    update(Scan)
                    .where(Scan.id == scan.id)
                    .values(
                        jobs_finished=Scan.jobs_finished + 1,
                        error=func.coalesce(Scan.error, scan_error),
                        status=case(
                            (Scan.jobs_finished + 1 >= Scan.jobs_total, "failed"),
                            else_=Scan.status,
                        ),
                        finished_at=case(
                            (Scan.jobs_finished + 1 >= Scan.jobs_total, utc_now()),
                            else_=Scan.finished_at,
                        ),
                    ),
                    execution_options={"synchronize_session": False},
                )
                enqueue_errors.append(f"{photo.file_path}: {error}")
                db.commit()
                continue
            queued += 1

    if enqueue:
        relative_paths = [
            _relative_catalog_path(photo.file_path, settings.photo_root.resolve())
            for _, photo, _ in enqueue
        ]
        mark_source_inventory_stale(
            control_redis,
            None if any(path is None for path in relative_paths) else relative_paths,
        )

    return PreviewRetryResult(
        queued=queued,
        skipped_unavailable=skipped_unavailable,
        skipped_active=skipped_active,
        scan_ids=scan_ids,
        enqueue_errors=enqueue_errors,
    )


@app.post(
    "/api/library/videos/reprocess-fingerprints",
    response_model=VideoFingerprintReprocessResult,
)
def reprocess_library_video_fingerprints() -> VideoFingerprintReprocessResult:
    enqueue: list[tuple[PhotoJob, Photo, Scan]] = []
    scans_by_source: dict[UUID, Scan] = {}
    queued = 0
    deferred_unavailable = 0
    skipped_active = 0
    skipped_outside_roots = 0
    enqueue_errors: list[str] = []
    changed_paths: list[str] = []
    allowed_roots = (settings.photo_root.resolve(),) + tuple(
        Path(configured_root).resolve()
        for configured_root in (
            settings.photo_library_symlink_root,
            settings.photo_library_symlink_root_2,
        )
        if configured_root
    )

    with SessionLocal() as db:
        first_run = db.get(AppSetting, VIDEO_FINGERPRINT_REPROCESS_SETTING) is None
        if first_run:
            db.add(
                AppSetting(
                    key=VIDEO_FINGERPRINT_REPROCESS_SETTING,
                    value="started",
                )
            )

        photos = db.scalars(
            select(Photo).where(Photo.is_video.is_(True)).order_by(Photo.file_path)
        ).all()
        active_photo_ids = set(
            db.scalars(
                select(PhotoJob.photo_id).where(
                    PhotoJob.status.in_(("queued", "processing"))
                )
            ).all()
        )
        sources = {
            source.id: source for source in db.scalars(select(Source)).all()
        }

        for photo in photos:
            fingerprint = db.get(PhotoFingerprint, photo.id)
            if (
                not first_run
                and fingerprint is not None
                and video_storyboard_fingerprints_current(
                    fingerprint.storyboard_fingerprints
                )
            ):
                continue
            if fingerprint is not None:
                fingerprint.storyboard_fingerprints = None
            changed_paths.append(photo.file_path)

            if photo.id in active_photo_ids:
                skipped_active += 1
                continue

            try:
                resolved_path = Path(photo.file_path).resolve(strict=True)
            except OSError:
                deferred_unavailable += 1
                continue

            if not any(
                resolved_path == allowed or allowed in resolved_path.parents
                for allowed in allowed_roots
            ):
                skipped_outside_roots += 1
                logger.warning(
                    "Deferring video fingerprint reprocessing outside configured "
                    "Library roots: %s",
                    photo.file_path,
                )
                continue
            if not resolved_path.is_file() or not os.access(resolved_path, os.R_OK):
                deferred_unavailable += 1
                continue

            source = sources.get(photo.source_id)
            if source is None:
                raise ValueError(f"Source for video {photo.id} no longer exists")
            scan = scans_by_source.get(source.id)
            if scan is None:
                scan = Scan(
                    source_id=source.id,
                    status="queued",
                    traversal_complete=True,
                )
                scans_by_source[source.id] = scan
                db.add(scan)
                db.flush()
                db.add(
                    ScanExclusion(
                        scan_type="library",
                        scan_id=scan.id,
                        patterns="\n".join(_get_exclusion_patterns(db)),
                    )
                )
            job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
            db.add(job)
            scan.jobs_total += 1
            photo.processing_status = "queued"
            photo.processing_error = None
            enqueue.append((job, photo, scan))

        db.commit()
        for job, photo, scan in enqueue:
            try:
                enqueue_photo_job(job, photo)
                queued += 1
            except Exception as error:
                job.status = "failed"
                job.error = str(error)
                photo.processing_status = "failed"
                photo.processing_error = (
                    f"Could not enqueue video fingerprint reprocess: {error}"
                )
                scan.jobs_finished += 1
                scan.status = (
                    "failed" if scan.jobs_finished >= scan.jobs_total else "queued"
                )
                scan.error = scan.error or (
                    f"Could not enqueue {photo.file_name}: {error}"
                )
                if scan.jobs_finished >= scan.jobs_total:
                    scan.finished_at = utc_now()
                enqueue_errors.append(f"{photo.file_path}: {error}")
                db.commit()

        scan_ids = [scan.id for scan in scans_by_source.values()]

    if changed_paths:
        relative_paths = [
            relative_path
            for path in changed_paths
            if (
                relative_path := _relative_catalog_path(
                    path, settings.photo_root.resolve()
                )
            )
        ]
        mark_source_inventory_stale(
            control_redis,
            relative_paths or None,
        )

    return VideoFingerprintReprocessResult(
        queued=queued,
        deferred_unavailable=deferred_unavailable,
        skipped_active=skipped_active,
        skipped_outside_roots=skipped_outside_roots,
        scan_ids=scan_ids,
        enqueue_errors=enqueue_errors,
    )


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@app.get(
    "/api/jobs/orphaned-processing",
    response_model=OrphanedPhotoJobPage,
)
def orphaned_processing_photo_jobs(
    limit: int = Query(50, ge=1, le=100),
    offset: int = Query(0, ge=0),
    folder: str | None = Query(None, min_length=1, max_length=255),
    scan_scope: str | None = Query(None, max_length=1024),
    scan_id: UUID | None = Query(None),
) -> OrphanedPhotoJobPage:
    if folder is not None and (
        folder in {".", ".."} or "/" in folder or "\\" in folder
    ):
        raise HTTPException(
            status_code=422,
            detail="Folder filter must be one top-level folder name",
        )
    try:
        live_task_ids = _live_photo_task_ids()
    except Exception as error:
        raise HTTPException(
            status_code=503,
            detail=f"Could not inspect live photo jobs: {error}",
        ) from error
    live_job_ids: set[UUID] = set()
    for task_id in live_task_ids:
        try:
            live_job_ids.add(UUID(task_id))
        except ValueError:
            continue

    with SessionLocal() as db:
        live_photo_ids = (
            set(
                db.scalars(
                    select(PhotoJob.photo_id).where(PhotoJob.id.in_(live_job_ids))
                )
            )
            if live_job_ids
            else set()
        )
        filters = [PhotoJob.status == "processing"]
        if live_job_ids:
            filters.append(PhotoJob.id.not_in(live_job_ids))
        if live_photo_ids:
            filters.append(PhotoJob.photo_id.not_in(live_photo_ids))
        if scan_id is not None:
            filters.append(PhotoJob.scan_id == scan_id)
        if scan_scope:
            try:
                filters.append(Scan.id == UUID(scan_scope))
            except ValueError:
                filters.append(
                    Scan.scope_path.ilike(
                        f"%{_escape_like(scan_scope)}%",
                        escape="\\",
                    )
                )
        if folder is not None:
            folder_conditions = []
            for source_id, root_path in db.execute(
                select(Source.id, Source.root_path)
            ):
                root = str(Path(root_path))
                root = root.rstrip(os.sep) or os.sep
                prefix = os.path.join(root, folder, "")
                folder_conditions.append(
                    and_(
                        Photo.source_id == source_id,
                        func.substr(Photo.file_path, 1, len(prefix)) == prefix,
                    )
                )
            filters.append(or_(*folder_conditions) if folder_conditions else literal(False))

        from_clause = (
            select(
                PhotoJob,
                Photo.file_path,
                Scan.scope_path,
                Scan.status,
                Scan.error,
                Source.root_path,
            )
            .join(Photo, Photo.id == PhotoJob.photo_id)
            .join(Scan, Scan.id == PhotoJob.scan_id)
            .join(Source, Source.id == Photo.source_id)
            .where(*filters)
        )
        total = db.scalar(
            select(func.count())
            .select_from(PhotoJob)
            .join(Photo, Photo.id == PhotoJob.photo_id)
            .join(Scan, Scan.id == PhotoJob.scan_id)
            .join(Source, Source.id == Photo.source_id)
            .where(*filters)
        ) or 0
        rows = db.execute(
            from_clause
            .order_by(PhotoJob.created_at, PhotoJob.id)
            .offset(offset)
            .limit(limit)
        ).all()
        items = []
        for job, file_path, scope_path, scan_status, scan_error, root_path in rows:
            try:
                relative = Path(file_path).relative_to(Path(root_path))
            except ValueError:
                relative = None
            items.append(
                OrphanedPhotoJob(
                    id=job.id,
                    scan_id=job.scan_id,
                    photo_id=job.photo_id,
                    file_path=file_path,
                    folder=relative.parts[0] if relative and len(relative.parts) > 1 else None,
                    scan_scope_path=scope_path,
                    scan_status=scan_status,
                    scan_error=truncate_error_message(scan_error),
                    status=job.status,
                    error=truncate_error_message(job.error),
                    created_at=job.created_at,
                )
            )
        return OrphanedPhotoJobPage(
            items=items,
            total=total,
            offset=offset,
            limit=limit,
        )


@app.post(
    "/api/jobs/recover-processing",
    response_model=PhotoJobRecoveryResult,
)
def recover_processing_photo_jobs() -> PhotoJobRecoveryResult:
    return _recover_processing_photo_jobs()


@app.post(
    "/api/jobs/recover-selected",
    response_model=PhotoJobRecoveryResult,
)
def recover_selected_photo_jobs(
    request: PhotoJobRecoveryRequest,
) -> PhotoJobRecoveryResult:
    return _recover_processing_photo_jobs(set(request.job_ids))


def _recover_processing_photo_jobs(
    selected_job_ids: set[UUID] | None = None,
) -> PhotoJobRecoveryResult:
    queued_jobs: list[tuple[PhotoJob, Photo, Scan]] = []
    scan_ids: list[UUID] = []
    scan_counts: dict[UUID, int] = defaultdict(int)
    reused = 0
    skipped_active = 0
    skipped_not_orphaned = 0
    skipped_unavailable = 0
    enqueue_errors: list[str] = []

    with SessionLocal() as db:
        stale_jobs_query = (
            select(PhotoJob)
            .where(PhotoJob.status == "processing")
            .order_by(PhotoJob.created_at, PhotoJob.id)
            .with_for_update(skip_locked=True)
        )
        if selected_job_ids is not None:
            stale_jobs_query = stale_jobs_query.where(
                PhotoJob.id.in_(selected_job_ids)
            )
        stale_jobs = db.scalars(stale_jobs_query).all()
        if selected_job_ids is not None:
            skipped_not_orphaned = len(selected_job_ids) - len(stale_jobs)
        if not stale_jobs:
            return PhotoJobRecoveryResult(
                stale_jobs_found=0,
                reused=0,
                queued=0,
                skipped_active=0,
                skipped_not_orphaned=skipped_not_orphaned,
                skipped_unavailable=0,
                scan_ids=[],
                enqueue_errors=[],
            )

        try:
            active_task_ids = _live_photo_task_ids()
        except Exception as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not inspect active photo jobs: {error}",
            ) from error
        active_job_ids: set[UUID] = set()
        for task_id in active_task_ids:
            try:
                active_job_ids.add(UUID(task_id))
            except ValueError:
                continue
        active_job_photo_ids = {
            photo_id
            for photo_id in db.scalars(
                select(PhotoJob.photo_id).where(PhotoJob.id.in_(active_job_ids))
            ).all()
        } if active_job_ids else set()
        candidate_jobs = [
            job
            for job in stale_jobs
            if str(job.id) not in active_task_ids
            and job.photo_id not in active_job_photo_ids
        ]
        skipped_active = len(stale_jobs) - len(candidate_jobs)
        if not candidate_jobs:
            return PhotoJobRecoveryResult(
                stale_jobs_found=len(stale_jobs),
                reused=0,
                queued=0,
                skipped_active=skipped_active,
                skipped_not_orphaned=skipped_not_orphaned,
                skipped_unavailable=0,
                scan_ids=[],
                enqueue_errors=[],
            )

        candidate_photo_ids = {job.photo_id for job in candidate_jobs}
        photos = {
            photo.id: photo
            for photo in db.scalars(
                select(Photo).where(Photo.id.in_(candidate_photo_ids))
            ).all()
        }
        queued_photo_ids = set(
            db.scalars(
                select(PhotoJob.photo_id).where(
                    PhotoJob.photo_id.in_(candidate_photo_ids),
                    PhotoJob.status == "queued",
                )
            ).all()
        )
        grouped_jobs: dict[UUID, list[PhotoJob]] = defaultdict(list)
        for job in candidate_jobs:
            grouped_jobs[job.photo_id].append(job)

        sources = {
            source.id: source
            for source in db.scalars(select(Source)).all()
        }
        scans_by_source: dict[UUID, Scan] = {}
        queued_count = 0

        for photo_id, jobs in grouped_jobs.items():
            photo = photos.get(photo_id)
            if photo is None:
                skipped_unavailable += len(jobs)
                continue
            if photo_id in queued_photo_ids:
                for job in jobs:
                    job.status = "failed"
                    job.error = "Superseded by an already queued photo job."
                    scan_counts[job.scan_id] += 1
                skipped_active += len(jobs)
                continue

            path = Path(photo.file_path)
            try:
                file_stat = path.stat()
                if not path.is_file() or not os.access(path, os.R_OK):
                    raise OSError("Original is not a readable regular file")
            except OSError:
                error_message = (
                    "Original unavailable during interrupted-job recovery. "
                    "Make the source available, then retry from Preview issues."
                )
                for job in jobs:
                    job.status = "failed"
                    job.error = error_message
                    scan_counts[job.scan_id] += 1
                photo.processing_status = "failed"
                photo.processing_error = error_message
                skipped_unavailable += len(jobs)
                continue

            fingerprint = db.get(PhotoFingerprint, photo_id)
            preview_path = library_preview_path(settings.preview_root, photo_id)
            has_verified_result = (
                photo.processing_status == "complete"
                and preview_path.is_file()
                and fingerprint is not None
                and fingerprint.file_size == file_stat.st_size
                and fingerprint.modified_ns == file_stat.st_mtime_ns
            )
            if has_verified_result:
                for job in jobs:
                    job.status = "complete"
                    job.error = None
                    scan_counts[job.scan_id] += 1
                reused += len(jobs)
                continue

            source = sources.get(photo.source_id)
            if source is None:
                error_message = (
                    "Photo source is unavailable during interrupted-job recovery. "
                    "Restore the source, then retry from Preview issues."
                )
                for job in jobs:
                    job.status = "failed"
                    job.error = error_message
                    scan_counts[job.scan_id] += 1
                photo.processing_status = "failed"
                photo.processing_error = error_message
                skipped_unavailable += len(jobs)
                continue
            scan = scans_by_source.get(source.id)
            if scan is None:
                scan = Scan(source_id=source.id, status="queued")
                scans_by_source[source.id] = scan
                db.add(scan)
                db.flush()
                scan_ids.append(scan.id)
            new_job = PhotoJob(scan_id=scan.id, photo_id=photo.id)
            db.add(new_job)
            db.flush()
            scan.jobs_total += 1
            photo.processing_status = "queued"
            photo.processing_error = None
            for job in jobs:
                job.status = "failed"
                job.error = f"Superseded by recovery job {new_job.id}."
                scan_counts[job.scan_id] += 1
            queued_jobs.append((new_job, photo, scan))

        for scan_id, count in scan_counts.items():
            scan = db.get(Scan, scan_id)
            if scan is not None:
                scan.jobs_finished += count
        db.commit()
        if candidate_jobs:
            relative_paths = [
                _relative_catalog_path(photo.file_path, settings.photo_root.resolve())
                for _, photo, _ in queued_jobs
            ]
            mark_source_inventory_stale(
                control_redis,
                None
                if any(path is None for path in relative_paths)
                else relative_paths,
            )

        for job, photo, scan in queued_jobs:
            try:
                enqueue_photo_job(job, photo)
                queued_count += 1
            except Exception as error:
                job.status = "failed"
                job.error = str(error)
                photo.processing_status = "failed"
                photo.processing_error = f"Could not enqueue recovery job: {error}"
                scan.error = scan.error or f"Could not enqueue {photo.file_name}: {error}"
                scan.jobs_finished += 1
                if scan.jobs_finished >= scan.jobs_total:
                    scan.status = "failed"
                    scan.finished_at = utc_now()
                enqueue_errors.append(f"{photo.file_path}: {error}")
                db.commit()

    return PhotoJobRecoveryResult(
        stale_jobs_found=len(stale_jobs),
        reused=reused,
        queued=queued_count,
        skipped_active=skipped_active,
        skipped_not_orphaned=skipped_not_orphaned,
        skipped_unavailable=skipped_unavailable,
        scan_ids=scan_ids,
        enqueue_errors=enqueue_errors,
    )


@app.get("/api/unsupported-files", response_model=UnsupportedFileInventory)
def unsupported_file_inventory(
    location: Literal["library", "inbox"] | None = Query(None),
    extension: str | None = Query(None),
    no_extension: bool = Query(False),
    limit: int = Query(100, ge=1, le=500),
    offset: int = Query(0, ge=0),
) -> UnsupportedFileInventory:
    if (extension is not None or no_extension) and location is None:
        raise HTTPException(
            status_code=422,
            detail="Select a location before filtering unsupported files by extension",
        )
    if extension is not None and no_extension:
        raise HTTPException(
            status_code=422,
            detail="Choose either an extension or extensionless files",
        )

    with SessionLocal() as db:
        grouped = db.execute(
            select(
                UnsupportedFile.location,
                UnsupportedFile.extension,
                func.count(),
                func.coalesce(func.sum(UnsupportedFile.file_size), 0),
            ).group_by(UnsupportedFile.location, UnsupportedFile.extension)
        ).all()
        buckets = [
            UnsupportedFileBucket(
                location=group_location,
                extension=group_extension,
                files=file_count,
                bytes=file_bytes,
            )
            for group_location, group_extension, file_count, file_bytes in sorted(
                grouped,
                key=lambda row: (
                    row[0],
                    -(row[2]),
                    row[1] is None,
                    row[1] or "",
                ),
            )
        ]
        conditions = []
        if location is not None:
            conditions.append(UnsupportedFile.location == location)
        if extension is not None:
            conditions.append(UnsupportedFile.extension == extension.lower())
        elif no_extension:
            conditions.append(UnsupportedFile.extension.is_(None))
        total = (
            db.scalar(
                select(func.count())
                .select_from(UnsupportedFile)
                .where(*conditions)
            )
            if location is not None
            else 0
        )
        rows = (
            db.scalars(
                select(UnsupportedFile)
                .where(*conditions)
                .order_by(UnsupportedFile.relative_path)
                .offset(offset)
                .limit(limit)
            ).all()
            if location is not None
            else []
        )

    return UnsupportedFileInventory(
        buckets=buckets,
        selected_location=location,
        selected_extension=extension.lower() if extension is not None else None,
        no_extension=no_extension,
        total=total or 0,
        offset=offset,
        limit=limit,
        items=[
            UnsupportedFileEntry(
                relative_path=row.relative_path,
                extension=row.extension,
                file_size=row.file_size,
                modified_at=datetime.fromtimestamp(
                    row.modified_ns / 1_000_000_000, timezone.utc
                ),
            )
            for row in rows
        ],
    )


@app.post("/api/workers/pause", response_model=WorkerState)
def pause_workers() -> WorkerState:
    try:
        control_redis.set("workers:paused", "1")
        for queue in WORKER_QUEUES:
            celery_app.control.cancel_consumer(queue)
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Could not pause workers: {error}") from error
    return worker_state()


@app.post("/api/workers/resume", response_model=WorkerState)
def resume_workers() -> WorkerState:
    try:
        if remove_legacy_matching_queue_binding():
            control_redis.delete("workers:migrate:legacy-matches:complete")
        migrate_legacy_matching_tasks()
        migrate_misrouted_matching_tasks()
        for key in control_redis.scan_iter("workers:heartbeat:*"):
            hostname = key.rsplit(":", 1)[-1]
            control_redis.delete(f"workers:queues:{hostname}")
            for queue in worker_queues_for_hostname(hostname):
                celery_app.control.add_consumer(queue, destination=[hostname])
        control_redis.delete("workers:paused")
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Could not resume workers: {error}") from error
    return worker_state()


@app.get("/api/photos", response_model=list[PhotoResult])
def search_photos(
    q: str | None = None,
    camera: str | None = None,
    camera_bucket: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    capture_date_unknown: bool = False,
    root_folder: str | None = None,
    file_type: str | None = None,
    gps: Literal["present", "missing"] | None = None,
    include_missing: bool = False,
    random_sample: bool = False,
    limit: int = Query(default=100, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> list[PhotoResult]:
    statement = select(Photo)
    if not include_missing:
        statement = statement.where(Photo.availability == "available")
    if q:
        pattern = f"%{q}%"
        statement = statement.where(
            or_(
                Photo.file_name.ilike(pattern),
                Photo.camera_make.ilike(pattern),
                Photo.camera_model.ilike(pattern),
                Photo.lens_model.ilike(pattern),
            )
        )
    if camera:
        statement = statement.where(
            or_(Photo.camera_make.ilike(f"%{camera}%"), Photo.camera_model.ilike(f"%{camera}%"))
        )
    if camera_bucket is not None:
        camera_value = func.nullif(
            func.trim(
                func.trim(func.coalesce(Photo.camera_make, ""))
                + " "
                + func.trim(func.coalesce(Photo.camera_model, ""))
            ),
            "",
        )
        if camera_bucket == "Unknown":
            statement = statement.where(camera_value.is_(None))
        else:
            statement = statement.where(camera_value == camera_bucket)
    if date_from:
        statement = statement.where(Photo.captured_at >= datetime.combine(date_from, time.min))
    if date_to:
        statement = statement.where(
            Photo.captured_at < datetime.combine(date_to + timedelta(days=1), time.min)
        )
    if capture_date_unknown:
        statement = statement.where(Photo.captured_at.is_(None))
    if root_folder is not None:
        root_prefix = f"{settings.photo_root.resolve().as_posix().rstrip('/')}/"
        path_in_library = (
            func.substr(Photo.file_path, 1, len(root_prefix)) == root_prefix
        )
        if root_folder == "(outside library root)":
            statement = statement.where(not_(path_in_library))
        elif root_folder == "(library root)":
            slash_count = func.length(Photo.file_path) - func.length(
                func.replace(Photo.file_path, "/", "")
            )
            root_slash_count = root_prefix.count("/")
            statement = statement.where(
                path_in_library,
                slash_count == root_slash_count,
            )
        else:
            folder_prefix = f"{root_prefix}{root_folder}/"
            statement = statement.where(
                func.substr(Photo.file_path, 1, len(folder_prefix)) == folder_prefix
            )
    if gps == "present":
        statement = statement.where(
            Photo.latitude.is_not(None), Photo.longitude.is_not(None)
        )
    elif gps == "missing":
        statement = statement.where(
            or_(Photo.latitude.is_(None), Photo.longitude.is_(None))
        )
    if random_sample:
        statement = statement.order_by(func.random())
    else:
        statement = statement.order_by(Photo.captured_at.desc().nullslast(), Photo.file_name)
    with SessionLocal() as db:
        if file_type is not None:
            photos = [
                photo
                for photo in db.scalars(statement).all()
                if (Path(photo.file_path).suffix.lower() or "Unknown") == file_type
            ][offset : offset + limit]
        else:
            photos = db.scalars(statement.offset(offset).limit(limit)).all()
        return [PhotoResult.model_validate(photo, from_attributes=True) for photo in photos]


@app.get("/api/photos/{photo_id}", response_model=PhotoResult)
def get_photo(photo_id: UUID) -> PhotoResult:
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        if photo is None:
            raise HTTPException(status_code=404, detail="Photo not found")
        return PhotoResult.model_validate(photo, from_attributes=True)


@app.delete("/api/photos/{photo_id}", response_model=PhotoRemovalResult)
def remove_photo_from_library(photo_id: UUID) -> PhotoRemovalResult:
    with SessionLocal() as db:
        photo = db.scalar(
            select(Photo).where(Photo.id == photo_id).with_for_update()
        )
        if photo is None:
            raise HTTPException(status_code=404, detail="Photo not found")

        active_job = db.scalar(
            select(PhotoJob.id)
            .where(
                PhotoJob.photo_id == photo.id,
                PhotoJob.status.in_(("queued", "processing")),
            )
            .limit(1)
        )
        if active_job is not None:
            raise HTTPException(
                status_code=409,
                detail="Wait for this photo's processing work to finish before removing it.",
            )

        root = settings.photo_root.resolve()
        relative_path = _relative_catalog_path(photo.file_path, root)
        scan_item_path_conditions = [ScanItem.file_path == photo.file_path]
        if relative_path is not None:
            scan_item_path_conditions.append(
                ScanItem.relative_path == relative_path
            )
        active_scan_item = db.scalar(
            select(ScanItem.id)
            .where(
                ScanItem.scan_type == "library",
                ScanItem.status.in_(("queued", "processing")),
                or_(*scan_item_path_conditions),
            )
            .limit(1)
        )
        if active_scan_item is not None:
            raise HTTPException(
                status_code=409,
                detail="Wait for queued or active Library item work covering this photo to finish before removing it.",
            )

        active_scans = db.scalars(
            select(Scan).where(
                Scan.source_id == photo.source_id,
                Scan.status.in_(("queued", "scanning")),
            )
        ).all()
        if any(
            scan.scope_path is None
            or relative_path is None
            or relative_path == scan.scope_path
            or relative_path.startswith(f"{scan.scope_path}/")
            for scan in active_scans
        ):
            raise HTTPException(
                status_code=409,
                detail="Wait for the active Library scan covering this photo to finish before removing it.",
            )

        try:
            remove_photo_catalog_record(
                db,
                photo,
                settings.preview_root,
                VIDEO_FRAME_COUNT,
            )
        except OSError as error:
            raise HTTPException(
                status_code=503,
                detail=f"Could not remove managed preview for {photo.file_name}: {error}",
            ) from error
        db.commit()

    mark_source_inventory_stale(
        control_redis, [relative_path] if relative_path is not None else None
    )
    return PhotoRemovalResult(
        photo_id=photo_id,
        message=(
            "Removed the catalog entry and managed previews. "
            "The original file was not changed; a later Library scan can add it again."
        ),
    )


@app.post("/api/photos/{photo_id}/rescan", response_model=ScanResult, status_code=202)
def rescan_photo(photo_id: UUID) -> ScanResult:
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        if photo is None:
            raise HTTPException(status_code=404, detail="Photo not found")
        source = db.get(Source, photo.source_id)
        if source is None:
            raise HTTPException(status_code=409, detail="Photo source is not available")
        active_job = db.scalar(
            select(PhotoJob.id)
            .where(
                PhotoJob.photo_id == photo.id,
                PhotoJob.status.in_(("queued", "processing")),
            )
            .limit(1)
        )
        if active_job is not None:
            raise HTTPException(status_code=409, detail="Photo already has active processing work")
        photo_path = Path(photo.file_path)
        try:
            resolved_path = photo_path.resolve(strict=True)
        except OSError as error:
            raise HTTPException(
                status_code=409, detail=f"Original file is unavailable: {error}"
            ) from error
        library_roots = (settings.photo_root.resolve(),) + tuple(
            Path(configured_root).resolve()
            for configured_root in (
                settings.photo_library_symlink_root,
                settings.photo_library_symlink_root_2,
            )
            if configured_root
        )
        if not any(
            resolved_path == allowed or allowed in resolved_path.parents
            for allowed in library_roots
        ) or not resolved_path.is_file():
            raise HTTPException(
                status_code=409, detail="Original file is outside the configured Library roots"
            )
        scan = Scan(
            source_id=source.id,
            status="queued",
            jobs_total=1,
            traversal_complete=True,
        )
        db.add(scan)
        db.flush()
        job = PhotoJob(scan_id=scan.id, photo_id=photo.id, status="queued")
        db.add(job)
        photo.availability = "available"
        photo.sync_verification_pending = False
        photo.sync_verification_peer_id = None
        photo.processing_status = "queued"
        photo.processing_error = None
        db.add(
            ScanExclusion(
                scan_type="library",
                scan_id=scan.id,
                patterns="\n".join(_get_exclusion_patterns(db)),
            )
        )
        db.commit()
        db.refresh(scan)
        relative_path = _relative_catalog_path(
            photo.file_path, settings.photo_root.resolve()
        )
        mark_source_inventory_stale(
            control_redis, [relative_path] if relative_path else None
        )
        try:
            enqueue_photo_job(job, photo)
        except Exception as error:
            job.status = "failed"
            job.error = str(error)
            photo.processing_status = "failed"
            photo.processing_error = f"Could not enqueue file rescan: {error}"
            scan.status = "failed"
            scan.error = f"Could not enqueue {photo.file_name}: {error}"
            scan.jobs_finished = 1
            scan.finished_at = utc_now()
            db.commit()
            raise HTTPException(
                status_code=503, detail=f"Could not enqueue file rescan: {error}"
            ) from error
        return _scan_result(scan)


@app.get("/api/photos/{photo_id}/thumbnail")
def photo_thumbnail(photo_id: UUID) -> FileResponse:
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        if photo is None:
            raise HTTPException(status_code=404, detail="Photo not found")
        if not photo.thumbnail_path:
            raise HTTPException(status_code=404, detail="Preview is not available")
    path = library_preview_path(settings.preview_root, photo_id)
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Preview is not available")
    return FileResponse(path, media_type="image/jpeg")


@app.get("/api/photos/{photo_id}/storyboard/{frame_index}")
def photo_storyboard_frame(photo_id: UUID, frame_index: int) -> FileResponse:
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        if (
            photo is None
            or not photo.is_video
            or frame_index < 0
            or frame_index >= photo.video_frame_count
        ):
            raise HTTPException(status_code=404, detail="Video storyboard frame not found")
    path = storyboard_preview_path(settings.preview_root, photo_id, frame_index)
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Video storyboard frame not found")
    return FileResponse(path, media_type="image/jpeg")
