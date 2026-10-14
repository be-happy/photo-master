from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from redis import Redis
from sqlalchemy import func, or_, select, update

from app.config import get_settings
from app.db import SessionLocal, init_db
from app.models import Photo, PhotoJob, Scan, Source, utc_now
from app.schemas import PhotoResult, ScanResult, WorkerState
from app.tasks import scan_library

settings = get_settings()
control_redis = Redis.from_url(settings.control_redis_url, decode_responses=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Photo Master API", lifespan=lifespan)


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/api/scans", response_model=ScanResult, status_code=202)
def start_scan() -> ScanResult:
    with SessionLocal() as db:
        active_scan = db.scalar(
            select(Scan).where(Scan.status.in_(("queued", "scanning"))).limit(1)
        )
        if active_scan is not None:
            raise HTTPException(status_code=409, detail="A library scan is already in progress")
        root = str(settings.photo_root.resolve())
        source = db.scalar(select(Source).where(Source.root_path == root))
        if source is None:
            source = Source(root_path=root)
            db.add(source)
            db.flush()
        scan = Scan(source_id=source.id, status="queued")
        db.add(scan)
        db.commit()
        db.refresh(scan)
        try:
            scan_library.apply_async(args=[str(scan.id), str(source.id)])
        except Exception as error:
            scan.status = "failed"
            scan.error = f"Could not enqueue scan: {error}"
            db.commit()
            raise HTTPException(status_code=503, detail=scan.error) from error
        return ScanResult.model_validate(scan, from_attributes=True)


@app.get("/api/scans", response_model=list[ScanResult])
def list_scans() -> list[ScanResult]:
    with SessionLocal() as db:
        scans = db.scalars(select(Scan).order_by(Scan.created_at.desc()).limit(20)).all()
        return [ScanResult.model_validate(scan, from_attributes=True) for scan in scans]


@app.post("/api/scans/{scan_id}/confirm-empty", response_model=ScanResult)
def confirm_empty_scan(scan_id: UUID) -> ScanResult:
    with SessionLocal() as db:
        scan = db.get(Scan, scan_id)
        if scan is None:
            raise HTTPException(status_code=404, detail="Scan not found")
        if scan.status != "confirm_empty":
            raise HTTPException(status_code=409, detail="This scan is not waiting for confirmation")
        newer_scan = db.scalar(
            select(Scan.id)
            .where(
                Scan.source_id == scan.source_id,
                Scan.id != scan.id,
                Scan.created_at >= scan.created_at,
            )
            .limit(1)
        )
        if newer_scan is not None:
            raise HTTPException(
                status_code=409,
                detail="A newer scan exists; confirm only the latest empty scan",
            )
        db.execute(
            update(Photo)
            .where(
                Photo.source_id == scan.source_id,
                Photo.last_seen_scan_id != scan.id,
            )
            .values(availability="missing")
        )
        source = db.get(Source, scan.source_id)
        if source:
            source.status = "online"
        scan.status = "completed"
        scan.error = None
        scan.finished_at = utc_now()
        db.commit()
        db.refresh(scan)
        return ScanResult.model_validate(scan, from_attributes=True)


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


@app.get("/api/workers", response_model=WorkerState)
def worker_state() -> WorkerState:
    try:
        paused = control_redis.get("workers:paused") == "1"
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Worker control unavailable: {error}") from error
    with SessionLocal() as db:
        pending = db.scalar(
            select(func.count()).select_from(PhotoJob).where(PhotoJob.status == "queued")
        )
    return WorkerState(paused=paused, pending_jobs=pending or 0)


@app.post("/api/workers/pause", response_model=WorkerState)
def pause_workers() -> WorkerState:
    try:
        control_redis.set("workers:paused", "1")
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Could not pause workers: {error}") from error
    return worker_state()


@app.post("/api/workers/resume", response_model=WorkerState)
def resume_workers() -> WorkerState:
    try:
        control_redis.delete("workers:paused")
    except Exception as error:
        raise HTTPException(status_code=503, detail=f"Could not resume workers: {error}") from error
    return worker_state()


@app.get("/api/photos", response_model=list[PhotoResult])
def search_photos(
    q: str | None = None,
    camera: str | None = None,
    date_from: date | None = None,
    date_to: date | None = None,
    include_missing: bool = False,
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
    if date_from:
        statement = statement.where(Photo.captured_at >= datetime.combine(date_from, time.min))
    if date_to:
        statement = statement.where(
            Photo.captured_at < datetime.combine(date_to + timedelta(days=1), time.min)
        )
    statement = statement.order_by(Photo.captured_at.desc().nullslast(), Photo.file_name)
    statement = statement.offset(offset).limit(limit)
    with SessionLocal() as db:
        photos = db.scalars(statement).all()
        return [PhotoResult.model_validate(photo, from_attributes=True) for photo in photos]


@app.get("/api/photos/{photo_id}/thumbnail")
def photo_thumbnail(photo_id: UUID) -> FileResponse:
    with SessionLocal() as db:
        photo = db.get(Photo, photo_id)
        if photo is None:
            raise HTTPException(status_code=404, detail="Photo not found")
        if not photo.thumbnail_path:
            raise HTTPException(status_code=404, detail="Preview is not available")
    path = settings.preview_root / f"{photo_id}.jpg"
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Preview is not available")
    return FileResponse(path, media_type="image/jpeg")
