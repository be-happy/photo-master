from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, field_validator

from app.exclusions import normalize_exclusion_patterns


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


class InboxScanResult(BaseModel):
    id: UUID
    status: str
    total_items: int
    exact_matches: int
    unmatched: int
    damaged: int
    error: str | None


class InboxItemResult(BaseModel):
    id: UUID
    relative_path: str
    file_name: str
    file_size: int
    status: str
    error: str | None
    thumbnail_available: bool
    captured_at: datetime | None
    camera_make: str | None
    camera_model: str | None
    lens_model: str | None
    width: int | None
    height: int | None
    matches: list[PhotoResult]


class InboxResult(BaseModel):
    scan: InboxScanResult | None
    items: list[InboxItemResult]


class ExclusionPatterns(BaseModel):
    patterns: list[str]

    @field_validator("patterns")
    @classmethod
    def validate_patterns(cls, value: list[str]) -> list[str]:
        try:
            return normalize_exclusion_patterns(value)
        except ValueError as error:
            raise ValueError(str(error)) from error


class ExclusionPatternSettings(BaseModel):
    patterns: list[str]
