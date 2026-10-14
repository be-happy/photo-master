from datetime import datetime
from uuid import UUID

from pydantic import BaseModel


class PhotoResult(BaseModel):
    id: UUID
    file_name: str
    file_path: str
    availability: str
    processing_status: str
    captured_at: datetime | None
    camera_make: str | None
    camera_model: str | None
    lens_model: str | None
    width: int | None
    height: int | None
    latitude: float | None
    longitude: float | None


class ScanResult(BaseModel):
    id: UUID
    status: str
    jobs_total: int
    jobs_finished: int
    error: str | None


class WorkerState(BaseModel):
    paused: bool
    pending_jobs: int
