from contextlib import asynccontextmanager
from datetime import date, datetime, time, timedelta
from pathlib import Path
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from redis import Redis
from sqlalchemy import func, or_, select

from app.config import get_settings
from app.db import SessionLocal, init_db
from app.exclusions import is_excluded
from app.models import (
    AppSetting,
    InboxItem,
    InboxMatch,
    InboxScan,
    Photo,
    PhotoJob,
    Scan,
    ScanExclusion,
    Source,
    utc_now,
)
from app.schemas import (
    ExclusionPatternSettings,
    ExclusionPatterns,
    InboxItemResult,
    InboxResult,
    InboxScanResult,
    PhotoResult,
    ScanResult,
    WorkerState,
)
from app.tasks import scan_inbox, scan_library

settings = get_settings()
control_redis = Redis.from_url(settings.control_redis_url, decode_responses=True)


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="Photo Master API", lifespan=lifespan)

EXCLUSION_SETTING_KEY = "scan_exclusion_patterns"
DEFAULT_EXCLUSION_PATTERNS = [".git"]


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


def _relative_catalog_path(file_path: str, root: Path) -> str | None:
    try:
        return Path(file_path).relative_to(root).as_posix()
    except ValueError:
        return None


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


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
        source = db.get(Source, scan.source_id)
        patterns = _scan_exclusion_patterns(db, "library", scan.id)
        photos = db.scalars(
            select(Photo).where(
                Photo.source_id == scan.source_id,
                or_(
                    Photo.last_seen_scan_id.is_(None),
                    Photo.last_seen_scan_id != scan.id,
                ),
            )
        ).all()
        for photo in photos:
            relative_path = _relative_catalog_path(
                photo.file_path, Path(source.root_path) if source else Path("/")
            )
            if relative_path is not None and is_excluded(relative_path, patterns):
                continue
            photo.availability = "missing"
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


@app.post("/api/inbox/scans", response_model=InboxScanResult, status_code=202)
def start_inbox_scan() -> InboxScanResult:
    with SessionLocal() as db:
        active_scan = db.scalar(
            select(InboxScan).where(InboxScan.status.in_(("queued", "scanning"))).limit(1)
        )
        if active_scan is not None:
            raise HTTPException(status_code=409, detail="An inbox scan is already in progress")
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
        return InboxScanResult.model_validate(scan, from_attributes=True)


@app.get("/api/inbox", response_model=InboxResult)
def inbox_items(
    limit: int = Query(default=200, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
) -> InboxResult:
    with SessionLocal() as db:
        scan = db.scalar(select(InboxScan).order_by(InboxScan.created_at.desc()).limit(1))
        if scan is None:
            return InboxResult(scan=None, items=[])
        items = db.scalars(
            select(InboxItem)
            .where(InboxItem.scan_id == scan.id)
            .order_by(InboxItem.relative_path)
            .offset(offset)
            .limit(limit)
        ).all()
        item_ids = [item.id for item in items]
        matches_by_item: dict[UUID, list[PhotoResult]] = {}
        if item_ids:
            matches = db.execute(
                select(InboxMatch.inbox_item_id, Photo)
                .join(Photo, Photo.id == InboxMatch.photo_id)
                .where(InboxMatch.inbox_item_id.in_(item_ids))
                .order_by(Photo.file_path)
            ).all()
            for item_id, photo in matches:
                matches_by_item.setdefault(item_id, []).append(
                    PhotoResult.model_validate(photo, from_attributes=True)
                )
        return InboxResult(
            scan=InboxScanResult.model_validate(scan, from_attributes=True),
            items=[
                InboxItemResult(
                    id=item.id,
                    relative_path=item.relative_path,
                    file_name=item.file_name,
                    file_size=item.file_size,
                    status=item.status,
                    error=item.error,
                    thumbnail_available=bool(
                        item.thumbnail_path and Path(item.thumbnail_path).is_file()
                    ),
                    captured_at=item.captured_at,
                    camera_make=item.camera_make,
                    camera_model=item.camera_model,
                    lens_model=item.lens_model,
                    width=item.width,
                    height=item.height,
                    matches=matches_by_item.get(item.id, []),
                )
                for item in items
            ],
        )


@app.get("/api/inbox/items/{item_id}/thumbnail")
def inbox_thumbnail(item_id: UUID) -> FileResponse:
    with SessionLocal() as db:
        item = db.get(InboxItem, item_id)
        if item is None or not item.thumbnail_path:
            raise HTTPException(status_code=404, detail="Inbox preview is not available")
    path = settings.preview_root / "inbox" / f"{item_id}.jpg"
    if not path.is_file():
        raise HTTPException(status_code=404, detail="Inbox preview is not available")
    return FileResponse(path, media_type="image/jpeg")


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
