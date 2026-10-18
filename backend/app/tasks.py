import hashlib
import logging
import os
import stat as stat_module
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

from celery import Celery
from celery.signals import task_postrun, task_prerun, worker_ready, worker_shutdown
from redis import Redis
from sqlalchemy import case, delete, func, or_, select, update

from app.config import get_settings
from app.db import SessionLocal
from app.exclusions import is_excluded
from app.models import (
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoFingerprint,
    PhotoJob,
    PhotoVisualBucket,
    Scan,
    ScanExclusion,
    Source,
    UnsupportedFile,
    utc_now,
)
from app.processing import (
    SUPPORTED_EXTENSIONS,
    create_thumbnail,
    extract_metadata,
    visual_fingerprint,
    visual_hash_bands,
    visual_hash_distance,
)

settings = get_settings()
celery_app = Celery(
    "photo_master",
    broker=settings.redis_url,
    backend=settings.redis_url,
)
celery_app.conf.update(
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
)
control_redis = Redis.from_url(settings.control_redis_url, decode_responses=True)
logger = logging.getLogger(__name__)
_worker_heartbeat_threads: dict[str, threading.Event] = {}


def _worker_key(hostname: str, kind: str) -> str:
    return f"workers:{kind}:{hostname}"


def _active_task_key(hostname: str, task_id: str) -> str:
    return f"{_worker_key(hostname, 'active')}:{task_id}"


def _start_worker_heartbeat(sender, **_: object) -> None:
    hostname = sender.hostname
    if hostname in _worker_heartbeat_threads:
        return
    stop_event = threading.Event()
    _worker_heartbeat_threads[hostname] = stop_event

    def heartbeat() -> None:
        heartbeat_key = _worker_key(hostname, "heartbeat")
        while not stop_event.is_set():
            try:
                control_redis.hset(heartbeat_key, "heartbeat_at", utc_now().isoformat())
                control_redis.expire(heartbeat_key, 7 * 24 * 60 * 60)
            except Exception:
                logger.exception("Could not publish heartbeat for worker %s", hostname)
            stop_event.wait(10)

    threading.Thread(target=heartbeat, name=f"heartbeat-{hostname}", daemon=True).start()


def _stop_worker_heartbeat(sender, **_: object) -> None:
    hostname = sender.hostname
    stop_event = _worker_heartbeat_threads.pop(hostname, None)
    if stop_event is not None:
        stop_event.set()


@task_prerun.connect
def _record_active_task(task_id: str, task, **_: object) -> None:
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        key = _active_task_key(hostname, task_id)
        control_redis.delete(key)
        active_task = {
            "task_id": task_id,
            "task_name": task.name,
            "started_at": utc_now().isoformat(),
            "stage": "Starting task",
        }
        task_args = task.request.args
        if task.name in {"app.scan_library", "app.scan_inbox"} and task_args:
            active_task["scan_id"] = str(task_args[0])
        control_redis.hset(
            key,
            mapping=active_task,
        )
        control_redis.expire(key, 4 * 60 * 60)
        if task.name == "app.scan_library" and task_args:
            control_redis.delete(f"scans:queued:library:{task_args[0]}")
    except Exception:
        logger.exception("Could not record active task %s", task_id)


def _set_active_task_stage(task_id: str, task, stage: str) -> None:
    _update_active_task(task_id, task, stage=stage)


def _update_active_task(task_id: str, task, **updates: str | int) -> None:
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        key = _active_task_key(hostname, task_id)
        if control_redis.hget(key, "task_id") == task_id:
            control_redis.hset(key, mapping=updates)
            control_redis.expire(key, 4 * 60 * 60)
    except Exception:
        logger.exception("Could not update active task %s", task_id)


@task_postrun.connect
def _clear_active_task(task_id: str, task, **_: object) -> None:
    hostname = task.request.hostname
    if not hostname:
        return
    try:
        key = _active_task_key(hostname, task_id)
        if control_redis.hget(key, "task_id") == task_id:
            control_redis.delete(key)
    except Exception:
        logger.exception("Could not clear active task %s", task_id)


worker_ready.connect(_start_worker_heartbeat)
worker_shutdown.connect(_stop_worker_heartbeat)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _index_visual_fingerprint(db, photo_id: UUID, value: str) -> None:
    db.execute(delete(PhotoVisualBucket).where(PhotoVisualBucket.photo_id == photo_id))
    db.add_all(
        PhotoVisualBucket(photo_id=photo_id, band=band, value=bucket)
        for band, bucket in visual_hash_bands(value)
    )


def _visual_candidates(db, value: str) -> list[tuple[Photo, int]]:
    values_by_band: dict[int, set[int]] = {}
    for band, bucket in visual_hash_bands(value):
        values_by_band.setdefault(band, set()).add(bucket)
    candidate_ids = db.scalars(
        select(PhotoVisualBucket.photo_id)
        .join(Photo, Photo.id == PhotoVisualBucket.photo_id)
        .where(
            Photo.availability == "available",
            or_(
                *[
                    (PhotoVisualBucket.band == band)
                    & (PhotoVisualBucket.value.in_(values))
                    for band, values in values_by_band.items()
                ]
            ),
        )
        .distinct()
    ).all()
    if not candidate_ids:
        return []
    rows = db.execute(
        select(Photo, PhotoFingerprint.visual_hash)
        .join(PhotoFingerprint, PhotoFingerprint.photo_id == Photo.id)
        .where(Photo.id.in_(candidate_ids))
    ).all()
    candidates = []
    for photo, fingerprint in rows:
        if fingerprint is None:
            continue
        distance = visual_hash_distance(value, fingerprint)
        if distance <= 3:
            candidates.append((photo, distance))
    return sorted(candidates, key=lambda candidate: (candidate[1], candidate[0].file_path))[:5]


def _scan_exclusion_patterns(db, scan_type: str, scan_id: UUID) -> list[str]:
    snapshot = db.scalar(
        select(ScanExclusion).where(
            ScanExclusion.scan_type == scan_type,
            ScanExclusion.scan_id == scan_id,
        )
    )
    return snapshot.patterns.splitlines() if snapshot and snapshot.patterns else []


def _relative_catalog_path(path: str, root: Path) -> str | None:
    try:
        return Path(path).relative_to(root).as_posix()
    except ValueError:
        return None


def _unsupported_file_records(db, location: str) -> dict[str, UnsupportedFile]:
    return {
        record.relative_path: record
        for record in db.scalars(
            select(UnsupportedFile).where(UnsupportedFile.location == location)
        ).all()
    }


def _record_unsupported_file(
    db,
    records: dict[str, UnsupportedFile],
    *,
    location: str,
    relative_path: str,
    path: Path,
    file_stat: os.stat_result,
    scan_id: UUID,
) -> None:
    record = records.get(relative_path)
    if record is None:
        record = UnsupportedFile(location=location, relative_path=relative_path)
        records[relative_path] = record
        db.add(record)
    record.extension = path.suffix.lower() or None
    record.file_size = file_stat.st_size
    record.modified_ns = file_stat.st_mtime_ns
    record.last_seen_scan_id = scan_id


def _reconcile_unsupported_files(
    db,
    *,
    location: str,
    scan_id: UUID,
    records: dict[str, UnsupportedFile],
    patterns: list[str],
) -> None:
    for record in records.values():
        if is_excluded(record.relative_path, patterns):
            record.last_seen_scan_id = scan_id
    db.flush()
    db.execute(
        delete(UnsupportedFile).where(
            UnsupportedFile.location == location,
            UnsupportedFile.last_seen_scan_id != scan_id,
        )
    )


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return True
    except ValueError:
        return False


def _external_library_roots() -> tuple[Path, ...]:
    return tuple(
        Path(root).resolve()
        for root in (
            settings.photo_library_symlink_root,
            settings.photo_library_symlink_root_2,
        )
        if root
    )


def _resolve_library_symlink(
    link_path: Path, root: Path, external_roots: tuple[Path, ...]
) -> Path:
    try:
        target = link_path.resolve(strict=True)
    except OSError as error:
        raise OSError(f"Library symlink is unavailable: {link_path}: {error}") from error
    if not _is_within(target, root) and not any(
        _is_within(target, external_root) for external_root in external_roots
    ):
        raise OSError(
            f"Library symlink target is outside the configured library roots: {link_path}"
        )
    return target


def _configured_external_symlink_target(
    link_path: Path, external_roots: tuple[Path, ...]
) -> Path | None:
    try:
        link_target = Path(os.readlink(link_path))
        if not link_target.is_absolute():
            link_target = link_path.parent / link_target
        target = link_target.resolve()
    except OSError:
        return None
    if any(_is_within(target, external_root) for external_root in external_roots):
        return target
    return None


def _path_matches_prefix(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(f"{prefix}/")


def _preserve_library_prefixes(
    root: Path,
    scan_id: UUID,
    photo_records: list[Photo],
    unsupported_records: dict[str, UnsupportedFile],
    prefixes: set[str],
    patterns: list[str],
) -> None:
    for photo in photo_records:
        relative_path = _relative_catalog_path(photo.file_path, root)
        if (
            relative_path is not None
            and not is_excluded(relative_path, patterns)
            and any(_path_matches_prefix(relative_path, prefix) for prefix in prefixes)
        ):
            photo.last_seen_scan_id = scan_id
    for record in unsupported_records.values():
        if any(
            _path_matches_prefix(record.relative_path, prefix)
            for prefix in prefixes
        ):
            record.last_seen_scan_id = scan_id


@celery_app.task(bind=True, name="app.scan_library", max_retries=0)
def scan_library(self, scan_id: str, source_id: str) -> None:
    scan_uuid = UUID(scan_id)
    source_uuid = UUID(source_id)
    root = settings.photo_root.resolve()
    external_roots = _external_library_roots()
    discovered_jobs = 0
    _set_active_task_stage(self.request.id or scan_id, self, "Scanning library files")

    with SessionLocal() as db:
        scan = db.get(Scan, scan_uuid)
        source = db.get(Source, source_uuid)
        if scan is None or source is None:
            raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
        patterns = _scan_exclusion_patterns(db, "library", scan_uuid)
        scan.status = "scanning"
        source.root_path = str(root)
        db.commit()

    if not root.is_dir():
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan and source:
                source.status = "offline"
                scan.status = "failed"
                scan.error = f"Photo folder is unavailable: {root}"
                scan.finished_at = utc_now()
                db.commit()
        return

    try:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan is None or source is None:
                raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
            previous_photos = db.scalars(
                select(Photo).where(Photo.source_id == source_uuid)
            ).all()
            unsupported_records = _unsupported_file_records(db, "library")
            previous_photo_count = 0
            for photo in previous_photos:
                relative_path = _relative_catalog_path(photo.file_path, root)
                if relative_path is None or not is_excluded(relative_path, patterns):
                    previous_photo_count += 1
            discovered_files = 0
            unsupported_files = 0
            visited_directories: set[Path] = set()
            external_link_prefixes: set[str] = set()
            external_prefix_file_counts: dict[str, int] = {}
            preserved_prefixes: set[str] = set()
            unavailable_paths: set[str] = set()

            def report_unavailable_link(link_path: Path) -> bool:
                target = _configured_external_symlink_target(link_path, external_roots)
                if target is None:
                    return False
                relative_link = link_path.relative_to(root).as_posix()
                preserved_prefixes.add(relative_link)
                unavailable_paths.add(relative_link)
                return True

            def on_walk_error(error: OSError) -> None:
                failed_path = Path(error.filename) if error.filename else None
                if failed_path is not None:
                    matching_prefixes = [
                        prefix
                        for prefix in external_link_prefixes
                        if _path_matches_prefix(
                            failed_path.relative_to(root).as_posix()
                            if _is_within(failed_path, root)
                            else "",
                            prefix,
                        )
                    ]
                    if matching_prefixes:
                        prefix = sorted(matching_prefixes, key=len)[-1]
                        unavailable_paths.add(prefix)
                        preserved_prefixes.add(prefix)
                        return
                    if report_unavailable_link(failed_path):
                        return
                raise error

            for directory, dirnames, filenames in os.walk(
                root, topdown=True, onerror=on_walk_error, followlinks=True
            ):
                directory_path = Path(directory)
                resolved_directory = directory_path.resolve(strict=True)
                if resolved_directory in visited_directories:
                    dirnames[:] = []
                    continue
                if not _is_within(resolved_directory, root) and not any(
                    _is_within(resolved_directory, external_root)
                    for external_root in external_roots
                ):
                    raise OSError(
                        f"Library directory is outside the configured roots: {directory_path}"
                    )
                visited_directories.add(resolved_directory)
                if directory_path != root:
                    relative_directory = directory_path.relative_to(root).as_posix()
                    if is_excluded(relative_directory, patterns, is_directory=True):
                        dirnames[:] = []
                        continue
                included_directories = []
                for dirname in dirnames:
                    child_path = directory_path / dirname
                    relative_child = child_path.relative_to(root).as_posix()
                    if is_excluded(relative_child, patterns, is_directory=True):
                        continue
                    if child_path.is_symlink():
                        try:
                            target = _resolve_library_symlink(
                                child_path, root, external_roots
                            )
                        except OSError:
                            if report_unavailable_link(child_path):
                                continue
                            raise
                        try:
                            target_stat = target.stat()
                        except OSError:
                            if report_unavailable_link(child_path):
                                continue
                            raise
                        if not stat_module.S_ISDIR(target_stat.st_mode):
                            raise OSError(f"Library symlink is not a directory: {child_path}")
                        if target in visited_directories:
                            continue
                        if any(
                            _is_within(target, external_root)
                            for external_root in external_roots
                        ):
                            external_link_prefixes.add(relative_child)
                            external_prefix_file_counts[relative_child] = 0
                    included_directories.append(dirname)
                dirnames[:] = included_directories
                for filename in filenames:
                    path = Path(directory) / filename
                    relative_path = path.relative_to(root).as_posix()
                    for prefix in external_link_prefixes:
                        if _path_matches_prefix(relative_path, prefix):
                            external_prefix_file_counts[prefix] += 1
                    if path.is_symlink():
                        try:
                            target = _resolve_library_symlink(path, root, external_roots)
                        except OSError:
                            if report_unavailable_link(path):
                                continue
                            raise
                        try:
                            target_stat = target.stat()
                        except OSError:
                            if report_unavailable_link(path):
                                continue
                            raise
                        if stat_module.S_ISDIR(target_stat.st_mode):
                            raise OSError(f"Library directory symlink was not traversed: {path}")
                        if not stat_module.S_ISREG(target_stat.st_mode):
                            raise OSError(f"Library symlink is not a regular file: {path}")
                    if is_excluded(relative_path, patterns):
                        continue
                    file_stat = path.stat()
                    if not stat_module.S_ISREG(file_stat.st_mode):
                        continue
                    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                        _record_unsupported_file(
                            db,
                            unsupported_records,
                            location="library",
                            relative_path=relative_path,
                            path=path,
                            file_stat=file_stat,
                            scan_id=scan_uuid,
                        )
                        unsupported_files += 1
                        if unsupported_files % 250 == 0:
                            db.commit()
                        continue
                    discovered_files += 1
                    _update_active_task(
                        self.request.id or scan_id,
                        self,
                        current_path=str(path),
                        library_files_discovered=discovered_files,
                        library_jobs_queued=discovered_jobs,
                    )
                    modified_at = datetime.fromtimestamp(file_stat.st_mtime, timezone.utc)
                    photo = db.scalar(
                        select(Photo).where(
                            Photo.source_id == source_uuid,
                            Photo.file_path == str(path),
                        )
                    )
                    is_new = photo is None
                    if photo is None:
                        photo = Photo(
                            id=uuid4(),
                            source_id=source_uuid,
                            file_path=str(path),
                            file_name=path.name,
                        )
                        db.add(photo)
                    changed = (
                        is_new
                        or photo.file_size != file_stat.st_size
                        or photo.modified_at != modified_at
                        or not photo.thumbnail_path
                        or not Path(photo.thumbnail_path).is_file()
                    )
                    photo.file_name = path.name
                    photo.file_size = file_stat.st_size
                    photo.modified_at = modified_at
                    photo.availability = "available"
                    photo.last_seen_scan_id = scan_uuid
                    if changed:
                        photo.processing_error = None

                    if changed:
                        db.flush()
                        job = PhotoJob(id=uuid4(), scan_id=scan_uuid, photo_id=photo.id)
                        db.add(job)
                        db.flush()
                        photo.processing_status = "queued"
                        db.execute(
                            update(Scan)
                            .where(Scan.id == scan_uuid)
                            .values(jobs_total=Scan.jobs_total + 1)
                        )
                        db.commit()
                        try:
                            process_photo.apply_async(args=[str(job.id)], task_id=str(job.id))
                        except Exception as error:
                            job.status = "failed"
                            job.error = str(error)
                            photo.processing_status = "failed"
                            scan.error = f"Could not enqueue {path.name}: {error}"
                            db.commit()
                            raise
                        discovered_jobs += 1
                    else:
                        db.commit()

            preserved_prefixes.update(
                prefix
                for prefix, file_count in external_prefix_file_counts.items()
                if file_count == 0
            )
            unavailable_paths.update(
                prefix
                for prefix in external_prefix_file_counts
                if prefix in preserved_prefixes
            )
            if preserved_prefixes:
                _preserve_library_prefixes(
                    root,
                    scan_uuid,
                    previous_photos,
                    unsupported_records,
                    preserved_prefixes,
                    patterns,
                )
            if unavailable_paths:
                scan.warning = (
                    "Partial library scan. Could not verify external library paths: "
                    + ", ".join(sorted(unavailable_paths))
                    + ". Existing catalog and unsupported-file entries under those paths "
                    "were preserved; run another scan when the paths are available."
                )
                source.status = "error"

            _set_active_task_stage(
                self.request.id or scan_id, self, "Reconciling missing photos"
            )
            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                library_files_discovered=discovered_files,
                library_jobs_queued=discovered_jobs,
            )
            source.last_scan_at = utc_now()
            _reconcile_unsupported_files(
                db,
                location="library",
                scan_id=scan_uuid,
                records=unsupported_records,
                patterns=patterns,
            )
            for photo in previous_photos:
                relative_path = _relative_catalog_path(photo.file_path, root)
                if relative_path is not None and is_excluded(relative_path, patterns):
                    photo.last_seen_scan_id = scan_uuid
            if discovered_files == 0 and previous_photo_count > 0:
                source.status = "error" if scan.warning else "needs_confirmation"
                scan.status = "confirm_empty"
                scan.error = (
                    "No supported photos were found. No catalog entries were marked missing; "
                    "confirm this empty scan to reconcile the source."
                )
                scan.finished_at = None
                db.commit()
                return

            source.status = "online"
            db.execute(
                update(Photo)
                .where(
                    Photo.source_id == source_uuid,
                    or_(
                        Photo.last_seen_scan_id.is_(None),
                        Photo.last_seen_scan_id != scan_uuid,
                    ),
                )
                .values(availability="missing")
            )
            all_jobs_finished = Scan.jobs_finished >= discovered_jobs
            db.execute(
                update(Scan)
                .where(Scan.id == scan_uuid)
                .values(
                    jobs_total=discovered_jobs,
                    status=case(
                        (
                            all_jobs_finished,
                            case(
                                (Scan.error.is_not(None), "failed"),
                                (Scan.warning.is_not(None), "partial"),
                                else_="completed",
                            ),
                        ),
                        else_="queued",
                    ),
                    finished_at=case((all_jobs_finished, utc_now()), else_=None),
                )
            )
            if scan.warning:
                source.status = "error"
            db.commit()
    except OSError as error:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan and source:
                source.status = "error"
                scan.status = "failed"
                scan.error = f"Folder scan was incomplete; missing-file reconciliation was skipped: {error}"
                scan.finished_at = utc_now()
                db.commit()
    except Exception as error:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            if scan:
                scan.status = "failed"
                scan.error = str(error)
                scan.finished_at = utc_now()
                db.commit()
        raise


@celery_app.task(bind=True, name="app.scan_inbox", max_retries=0)
def scan_inbox(self, scan_id: str) -> None:
    scan_uuid = UUID(scan_id)
    inbox_root = settings.inbox_root.resolve()
    photo_root = settings.photo_root.resolve()
    external_roots = _external_library_roots()
    exact_hashes: dict[str, list[UUID]] = {}
    _set_active_task_stage(
        self.request.id or scan_id, self, "Preparing library match index"
    )

    with SessionLocal() as db:
        scan = db.get(InboxScan, scan_uuid)
        if scan is None:
            raise ValueError(f"Inbox scan {scan_id} no longer exists")
        patterns = _scan_exclusion_patterns(db, "inbox", scan_uuid)
        scan.status = "scanning"
        db.commit()

        if not inbox_root.is_dir():
            scan.status = "failed"
            scan.error = f"Inbox folder is unavailable: {inbox_root}"
            scan.finished_at = utc_now()
            db.commit()
            return

        try:
            photos = db.scalars(select(Photo).where(Photo.availability == "available")).all()
            fingerprints = {
                fingerprint.photo_id: fingerprint
                for fingerprint in db.scalars(select(PhotoFingerprint)).all()
            }
            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                inbox_catalog_photos_checked=0,
                inbox_catalog_photos_total=len(photos),
            )
            for index, photo in enumerate(photos, start=1):
                _update_active_task(
                    self.request.id or scan_id,
                    self,
                    current_path=photo.file_path,
                    inbox_catalog_photos_checked=index - 1,
                    inbox_catalog_photos_total=len(photos),
                )
                catalog_path = Path(photo.file_path)
                try:
                    relative_path = _relative_catalog_path(str(catalog_path), photo_root)
                    if relative_path is None or is_excluded(relative_path, patterns):
                        continue
                    path = catalog_path.resolve(strict=True)
                    if not _is_within(path, photo_root) and not any(
                        _is_within(path, external_root)
                        for external_root in external_roots
                    ):
                        continue
                    stat = path.stat()
                    if not path.is_file():
                        continue
                    fingerprint = fingerprints.get(photo.id)
                    refresh_hash = (
                        fingerprint is None
                        or fingerprint.file_size != stat.st_size
                        or fingerprint.modified_ns != stat.st_mtime_ns
                    )
                    if refresh_hash:
                        digest = _sha256_file(path)
                    else:
                        digest = fingerprint.sha256
                    refresh_visual = refresh_hash or fingerprint.visual_hash is None
                    visual_hash = (
                        visual_fingerprint(path)
                        if refresh_visual
                        else fingerprint.visual_hash
                    )
                    after_fingerprint = path.stat()
                    if (after_fingerprint.st_size, after_fingerprint.st_mtime_ns) != (
                        stat.st_size,
                        stat.st_mtime_ns,
                    ):
                        continue
                    if fingerprint is None:
                        fingerprint = PhotoFingerprint(
                            photo_id=photo.id,
                            file_size=stat.st_size,
                            modified_ns=stat.st_mtime_ns,
                            sha256=digest,
                            visual_hash=visual_hash,
                        )
                        db.add(fingerprint)
                        fingerprints[photo.id] = fingerprint
                    else:
                        fingerprint.file_size = stat.st_size
                        fingerprint.modified_ns = stat.st_mtime_ns
                        fingerprint.sha256 = digest
                        if refresh_visual:
                            fingerprint.visual_hash = visual_hash
                    if refresh_visual and visual_hash:
                        _index_visual_fingerprint(db, photo.id, visual_hash)
                    exact_hashes.setdefault(digest, []).append(photo.id)
                    if index % 250 == 0:
                        db.commit()
                except (OSError, ValueError):
                    continue
            db.commit()
            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                inbox_catalog_photos_checked=len(photos),
                inbox_catalog_photos_total=len(photos),
            )
        except Exception as error:
            with SessionLocal() as failed_db:
                failed_scan = failed_db.get(InboxScan, scan_uuid)
                if failed_scan:
                    failed_scan.status = "failed"
                    failed_scan.error = str(error)
                    failed_scan.finished_at = utc_now()
                    failed_db.commit()
            raise

    def on_walk_error(error: OSError) -> None:
        raise error

    counts = {
        "total_items": 0,
        "exact_matches": 0,
        "possible_matches": 0,
        "unmatched": 0,
        "damaged": 0,
    }
    try:
        _set_active_task_stage(self.request.id or scan_id, self, "Scanning inbox files")
        _update_active_task(
            self.request.id or scan_id,
            self,
            current_path="",
            inbox_items_checked=0,
            inbox_exact_matches=0,
            inbox_possible_matches=0,
            inbox_unmatched=0,
            inbox_damaged=0,
        )
        with SessionLocal() as db:
            scan = db.get(InboxScan, scan_uuid)
            if scan is None:
                raise ValueError(f"Inbox scan {scan_id} no longer exists")
            unsupported_records = _unsupported_file_records(db, "inbox")
            for directory, dirnames, filenames in os.walk(
                inbox_root, topdown=True, onerror=on_walk_error
            ):
                directory_path = Path(directory)
                if directory_path != inbox_root:
                    relative_directory = directory_path.relative_to(inbox_root).as_posix()
                    if is_excluded(relative_directory, patterns, is_directory=True):
                        dirnames[:] = []
                        continue
                dirnames[:] = [
                    dirname
                    for dirname in dirnames
                    if not is_excluded(
                        (directory_path / dirname).relative_to(inbox_root).as_posix(),
                        patterns,
                        is_directory=True,
                    )
                ]
                for filename in filenames:
                    path = Path(directory) / filename
                    relative_path = path.relative_to(inbox_root).as_posix()
                    if is_excluded(relative_path, patterns):
                        continue
                    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                        if path.is_symlink():
                            continue
                        file_stat = path.lstat()
                        if not stat_module.S_ISREG(file_stat.st_mode):
                            continue
                        _record_unsupported_file(
                            db,
                            unsupported_records,
                            location="inbox",
                            relative_path=relative_path,
                            path=path,
                            file_stat=file_stat,
                            scan_id=scan_uuid,
                        )
                        if len(unsupported_records) % 250 == 0:
                            db.commit()
                        continue
                    _update_active_task(
                        self.request.id or scan_id,
                        self,
                        current_path=str(path),
                        inbox_items_checked=counts["total_items"],
                        inbox_exact_matches=counts["exact_matches"],
                        inbox_possible_matches=counts["possible_matches"],
                        inbox_unmatched=counts["unmatched"],
                        inbox_damaged=counts["damaged"],
                    )
                    item = db.scalar(
                        select(InboxItem).where(InboxItem.relative_path == relative_path)
                    )
                    if item is None:
                        item = InboxItem(
                            scan_id=scan_uuid,
                            relative_path=relative_path,
                            file_name=path.name,
                        )
                        db.add(item)
                        db.flush()
                    else:
                        item.scan_id = scan_uuid
                    item.file_name = path.name
                    item.error = None
                    item.sha256 = None
                    item.visual_hash = None
                    db.execute(
                        delete(InboxMatch).where(InboxMatch.inbox_item_id == item.id)
                    )
                    thumbnail_path = settings.preview_root / "inbox" / f"{item.id}.jpg"
                    try:
                        resolved_path = path.resolve()
                        resolved_path.relative_to(inbox_root)
                        if not resolved_path.is_file():
                            raise OSError("Not a regular file inside the inbox")
                        stat = resolved_path.stat()
                        item.file_size = stat.st_size
                        item.modified_ns = stat.st_mtime_ns
                        item.sha256 = _sha256_file(resolved_path)
                        after_hash = resolved_path.stat()
                        if (after_hash.st_size, after_hash.st_mtime_ns) != (
                            stat.st_size,
                            stat.st_mtime_ns,
                        ):
                            raise OSError("File changed while it was being scanned")
                    except OSError as error:
                        item.status = "damaged"
                        item.error = f"Could not read file: {error}"
                        item.thumbnail_path = None
                        item.visual_hash = None
                        if thumbnail_path.exists():
                            thumbnail_path.unlink()
                        for key in (
                            "captured_at",
                            "camera_make",
                            "camera_model",
                            "lens_model",
                            "width",
                            "height",
                        ):
                            setattr(item, key, None)
                        counts["damaged"] += 1
                        counts["total_items"] += 1
                        db.commit()
                        continue

                    try:
                        metadata = extract_metadata(resolved_path)
                        create_thumbnail(resolved_path, thumbnail_path)
                        item.visual_hash = visual_fingerprint(resolved_path)
                        final_stat = resolved_path.stat()
                        if (final_stat.st_size, final_stat.st_mtime_ns) != (
                            stat.st_size,
                            stat.st_mtime_ns,
                        ):
                            raise OSError("File changed while it was being analyzed")
                        for key, value in metadata.items():
                            setattr(item, key, value)
                        item.thumbnail_path = str(thumbnail_path)
                    except Exception as error:
                        if thumbnail_path.exists():
                            thumbnail_path.unlink()
                        item.thumbnail_path = None
                        item.visual_hash = None
                        item.error = f"Image could not be decoded: {error}"
                        for key in (
                            "captured_at",
                            "camera_make",
                            "camera_model",
                            "lens_model",
                            "width",
                            "height",
                        ):
                            setattr(item, key, None)

                    matches = exact_hashes.get(item.sha256 or "", [])
                    if matches:
                        item.status = "exact_duplicate"
                        db.add_all(
                            InboxMatch(
                                inbox_item_id=item.id,
                                photo_id=photo_id,
                                match_type="exact",
                            )
                            for photo_id in matches
                        )
                        counts["exact_matches"] += 1
                    elif item.thumbnail_path:
                        db.flush()
                        candidates = (
                            _visual_candidates(db, item.visual_hash)
                            if item.visual_hash
                            else []
                        )
                        if candidates:
                            item.status = "possible_match"
                            db.add_all(
                                InboxMatch(
                                    inbox_item_id=item.id,
                                    photo_id=photo.id,
                                    match_type="visual",
                                    distance=distance,
                                )
                                for photo, distance in candidates
                            )
                            counts["possible_matches"] += 1
                        else:
                            item.status = "unmatched"
                            counts["unmatched"] += 1
                    else:
                        item.status = "damaged"
                        counts["damaged"] += 1
                    counts["total_items"] += 1

                    if counts["total_items"] % 100 == 0:
                        scan.total_items = counts["total_items"]
                        scan.exact_matches = counts["exact_matches"]
                        scan.unmatched = counts["unmatched"]
                        scan.damaged = counts["damaged"]
                        db.commit()

            _update_active_task(
                self.request.id or scan_id,
                self,
                current_path="",
                inbox_items_checked=counts["total_items"],
                inbox_exact_matches=counts["exact_matches"],
                inbox_possible_matches=counts["possible_matches"],
                inbox_unmatched=counts["unmatched"],
                inbox_damaged=counts["damaged"],
            )
            scan.total_items = counts["total_items"]
            scan.exact_matches = counts["exact_matches"]
            scan.unmatched = counts["unmatched"]
            scan.damaged = counts["damaged"]
            _reconcile_unsupported_files(
                db,
                location="inbox",
                scan_id=scan_uuid,
                records=unsupported_records,
                patterns=patterns,
            )
            scan.status = "completed"
            scan.finished_at = utc_now()
            db.commit()
    except Exception as error:
        with SessionLocal() as db:
            scan = db.get(InboxScan, scan_uuid)
            if scan:
                scan.total_items = counts["total_items"]
                scan.exact_matches = counts["exact_matches"]
                scan.unmatched = counts["unmatched"]
                scan.damaged = counts["damaged"]
                scan.status = "failed"
                scan.error = str(error)
                scan.finished_at = utc_now()
                db.commit()
        raise


@celery_app.task(bind=True, name="app.process_photo", max_retries=None)
def process_photo(self, job_id: str) -> None:
    job_uuid = UUID(job_id)
    with SessionLocal() as db:
        job = db.get(PhotoJob, job_uuid)
        if job is None:
            raise ValueError(f"Photo job {job_id} no longer exists")
        if job.status in {"complete", "failed"}:
            return
        if control_redis.get("workers:paused") == "1":
            raise self.retry(countdown=5)
        photo = db.get(Photo, job.photo_id)
        scan = db.get(Scan, job.scan_id)
        if photo is None or scan is None:
            raise ValueError(f"Photo or scan for job {job_id} no longer exists")
        job.status = "processing"
        photo.processing_status = "processing"
        db.commit()
        photo_id = photo.id
        photo_path = Path(photo.file_path)
        thumbnail_path = settings.preview_root / f"{photo.id}.jpg"

    try:
        _set_active_task_stage(job_id, self, "Reading photo metadata")
        metadata = extract_metadata(photo_path)
        _set_active_task_stage(job_id, self, "Generating preview")
        create_thumbnail(photo_path, thumbnail_path)
    except Exception as error:
        with SessionLocal() as db:
            job = db.get(PhotoJob, job_uuid)
            if job is None:
                raise
            photo = db.get(Photo, job.photo_id)
            scan_id = job.scan_id
            job.status = "failed"
            job.error = str(error)
            if photo:
                photo.processing_status = "failed"
                photo.processing_error = str(error)
            progress = db.execute(
                update(Scan)
                .where(Scan.id == scan_id)
                .values(
                    jobs_finished=Scan.jobs_finished + 1,
                    status="failed",
                    error=str(error),
                )
                .returning(Scan.jobs_total, Scan.jobs_finished)
            ).one_or_none()
            if progress and progress.jobs_total and progress.jobs_finished >= progress.jobs_total:
                db.execute(
                    update(Scan).where(Scan.id == scan_id).values(finished_at=utc_now())
                )
            db.commit()
        raise

    _set_active_task_stage(job_id, self, "Saving catalog details")
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        job = db.get(PhotoJob, job_uuid)
        scan = db.get(Scan, job.scan_id) if job else None
        if photo is None or job is None or scan is None:
            raise ValueError(f"Photo, job, or scan for job {job_id} no longer exists")
        for key, value in metadata.items():
            setattr(photo, key, value)
        photo.thumbnail_path = str(thumbnail_path)
        photo.processing_status = "complete"
        photo.processing_error = None
        job.status = "complete"
        progress = db.execute(
            update(Scan)
            .where(Scan.id == scan.id)
            .values(jobs_finished=Scan.jobs_finished + 1)
            .returning(Scan.jobs_total, Scan.jobs_finished, Scan.status)
        ).one()
        if (
            progress.status != "scanning"
            and progress.jobs_total
            and progress.jobs_finished >= progress.jobs_total
        ):
            db.refresh(scan)
            scan.status = (
                "failed"
                if scan.error
                else "partial"
                if scan.warning
                else "completed"
            )
            scan.finished_at = utc_now()
        db.commit()
