import os
from datetime import datetime, timezone
from pathlib import Path
from uuid import UUID, uuid4

from celery import Celery
from redis import Redis
from sqlalchemy import case, func, select, update

from app.config import get_settings
from app.db import SessionLocal
from app.models import Photo, PhotoJob, Scan, Source, utc_now
from app.processing import SUPPORTED_EXTENSIONS, create_thumbnail, extract_metadata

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


@celery_app.task(bind=True, name="app.scan_library", max_retries=0)
def scan_library(self, scan_id: str, source_id: str) -> None:
    scan_uuid = UUID(scan_id)
    source_uuid = UUID(source_id)
    root = settings.photo_root.resolve()
    discovered_jobs = 0

    with SessionLocal() as db:
        scan = db.get(Scan, scan_uuid)
        source = db.get(Source, source_uuid)
        if scan is None or source is None:
            raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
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

    def on_walk_error(error: OSError) -> None:
        raise error

    try:
        with SessionLocal() as db:
            scan = db.get(Scan, scan_uuid)
            source = db.get(Source, source_uuid)
            if scan is None or source is None:
                raise ValueError(f"Scan {scan_id} or source {source_id} no longer exists")
            previous_photo_count = db.scalar(
                select(func.count()).select_from(Photo).where(Photo.source_id == source_uuid)
            ) or 0
            discovered_files = 0

            for directory, _, filenames in os.walk(root, onerror=on_walk_error):
                for filename in filenames:
                    path = Path(directory) / filename
                    if path.suffix.lower() not in SUPPORTED_EXTENSIONS:
                        continue
                    discovered_files += 1
                    stat = path.stat()
                    modified_at = datetime.fromtimestamp(stat.st_mtime, timezone.utc)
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
                        or photo.file_size != stat.st_size
                        or photo.modified_at != modified_at
                        or not photo.thumbnail_path
                        or not Path(photo.thumbnail_path).is_file()
                    )
                    photo.file_name = path.name
                    photo.file_size = stat.st_size
                    photo.modified_at = modified_at
                    photo.availability = "available"
                    photo.last_seen_scan_id = scan_uuid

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

            source.last_scan_at = utc_now()
            if discovered_files == 0 and previous_photo_count > 0:
                source.status = "needs_confirmation"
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
                    Photo.last_seen_scan_id != scan_uuid,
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
                            case((Scan.error.is_not(None), "failed"), else_="completed"),
                        ),
                        else_="queued",
                    ),
                    finished_at=case((all_jobs_finished, utc_now()), else_=None),
                )
            )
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
        metadata = extract_metadata(photo_path)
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
            scan.status = "failed" if scan.error else "completed"
            scan.finished_at = utc_now()
        db.commit()
