import json
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator, model_validator

from app.exclusions import normalize_exclusion_patterns


class PhotoResult(BaseModel):
    id: UUID
    file_name: str
    file_path: str
    file_size: int
    is_video: bool = False
    video_duration_seconds: float | None = None
    video_codec: str | None = None
    video_frame_count: int = 0
    availability: str
    sync_verification_pending: bool = False
    processing_status: str
    processing_error: str | None
    captured_at: datetime | None
    camera_make: str | None
    camera_model: str | None
    lens_model: str | None
    width: int | None
    height: int | None
    latitude: float | None
    longitude: float | None


class PhotoRemovalResult(BaseModel):
    photo_id: UUID
    message: str


class SyncPreviewRequest(BaseModel):
    peer_id: str = Field(min_length=1, max_length=64)


class SyncPeerTrustRequest(BaseModel):
    node_id: UUID


class SyncPeerLeaseRequest(BaseModel):
    requester_node_id: UUID
    session_id: UUID


class SyncConflict(BaseModel):
    entity_key: str
    relative_path: str
    entity_type: str
    local_sha256: str | None = None
    remote_sha256: str | None = None


class SyncPreviewProgress(BaseModel):
    id: UUID
    remote_node_id: UUID
    state: str
    phase: str
    processed: int
    total: int
    incoming_changes: int
    outgoing_changes: int
    incoming_photos: int
    incoming_fingerprints: int
    incoming_unsupported_files: int
    incoming_deletions: int
    conflicts_count: int


class SyncConflictEntry(SyncConflict):
    resolution: Literal["local", "remote"] | None = None


class SyncConflictPage(BaseModel):
    conflicts: list[SyncConflictEntry]
    next_cursor: int | None
    total: int
    resolved_count: int


class SyncResolution(BaseModel):
    entity_key: str = Field(max_length=8192)
    resolution: Literal["local", "remote"]


class SyncResolutionBatch(BaseModel):
    resolutions: list[SyncResolution] = Field(max_length=50)


class SyncApplyRequest(BaseModel):
    confirmed: bool


class SyncResolvedState(BaseModel):
    entity_key: str = Field(max_length=8192)
    entity_type: Literal["photo", "fingerprint", "unsupported"]
    payload: dict[str, object] | None
    version: dict[str, int]
    deleted: bool

    @model_validator(mode="after")
    def validate_entity_state(self) -> "SyncResolvedState":
        expected_prefix = {
            "photo": "photo:",
            "fingerprint": "fingerprint:",
            "unsupported": "unsupported:",
        }[self.entity_type]
        if not self.entity_key.startswith(expected_prefix):
            raise ValueError("Sync key does not match entity type")
        if self.deleted and self.payload is not None:
            raise ValueError("Deleted sync state must not contain a payload")
        if not self.deleted and self.payload is None:
            raise ValueError("Non-deleted sync state must contain a payload")
        return self


class SyncManifestRequest(BaseModel):
    snapshot_sequence: int = Field(ge=0)
    after_key: str | None = Field(default=None, max_length=8192)
    limit: int = Field(default=500, ge=1, le=500)


class SyncManifestEntry(BaseModel):
    entity_key: str = Field(max_length=8192)
    entity_type: Literal["photo", "fingerprint", "unsupported"]
    content_digest: str = Field(pattern="^[0-9a-f]{64}$")
    version: dict[str, int]
    deleted: bool
    last_sequence: int = Field(ge=0)
    sha256: str | None = Field(default=None, pattern="^[0-9a-f]{64}$")

    @field_validator("version", mode="before")
    @classmethod
    def validate_version(cls, value: object) -> dict[str, int]:
        if not isinstance(value, dict) or any(
            not isinstance(node_id, str)
            or type(counter) is not int
            or counter < 0
            for node_id, counter in value.items()
        ):
            raise ValueError("Invalid sync version vector")
        return value


class SyncManifestPage(BaseModel):
    node_id: UUID
    sequence: int = Field(ge=0)
    total_entities: int = Field(ge=0)
    entries: list[SyncManifestEntry] = Field(max_length=500)
    next_cursor: str | None = Field(default=None, max_length=8192)


class SyncStateLookupRequest(BaseModel):
    snapshot_sequence: int = Field(ge=0)
    entity_keys: list[str] = Field(min_length=1, max_length=25)

    @field_validator("entity_keys")
    @classmethod
    def validate_entity_keys(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("Duplicate sync entity key")
        return value


class SyncStateSnapshot(BaseModel):
    entity_key: str = Field(max_length=8192)
    entity_type: Literal["photo", "fingerprint", "unsupported"]
    payload: dict[str, object] | None
    version: dict[str, int]
    deleted: bool
    sequence: int = Field(ge=0)
    origin_node_id: UUID
    origin_sequence: int = Field(ge=1)

    @field_validator("version", mode="before")
    @classmethod
    def validate_version(cls, value: object) -> dict[str, int]:
        if not isinstance(value, dict) or any(
            not isinstance(node_id, str)
            or type(counter) is not int
            or counter < 0
            for node_id, counter in value.items()
        ):
            raise ValueError("Invalid sync version vector")
        return value

    @model_validator(mode="after")
    def validate_entity_state(self) -> "SyncStateSnapshot":
        expected_prefix = {
            "photo": "photo:",
            "fingerprint": "fingerprint:",
            "unsupported": "unsupported:",
        }[self.entity_type]
        if not self.entity_key.startswith(expected_prefix):
            raise ValueError("Sync entity key does not match its type")
        if not self.deleted and self.payload is None:
            raise ValueError("Live sync entities must include a payload")
        return self


class SyncStateLookupResponse(BaseModel):
    node_id: UUID
    sequence: int = Field(ge=0)
    states: list[SyncStateSnapshot] = Field(max_length=25)


class SyncVersionMerge(BaseModel):
    entity_key: str = Field(max_length=8192)
    content_digest: str = Field(pattern="^[0-9a-f]{64}$")
    deleted: bool
    version: dict[str, int]

    @field_validator("version", mode="before")
    @classmethod
    def validate_version(cls, value: object) -> dict[str, int]:
        if not isinstance(value, dict) or any(
            not isinstance(node_id, str)
            or type(counter) is not int
            or counter < 0
            for node_id, counter in value.items()
        ):
            raise ValueError("Invalid sync version vector")
        return value


class SyncStateApplyBatch(BaseModel):
    sender_node_id: UUID
    session_id: UUID
    batch_id: str = Field(min_length=1, max_length=128)
    expected_sequence: int = Field(ge=0)
    states: list[SyncStateSnapshot] = Field(default_factory=list, max_length=25)
    merges: list[SyncVersionMerge] = Field(default_factory=list, max_length=500)
    resolved_entity_keys: list[str] = Field(default_factory=list, max_length=25)

    @model_validator(mode="after")
    def validate_batch(self) -> "SyncStateApplyBatch":
        state_keys = [state.entity_key for state in self.states]
        merge_keys = [merge.entity_key for merge in self.merges]
        if len(set(state_keys)) != len(state_keys) or len(set(merge_keys)) != len(
            merge_keys
        ):
            raise ValueError("Duplicate sync state in batch")
        if set(state_keys) & set(merge_keys):
            raise ValueError("A sync entity cannot be both a state and a merge")
        if (
            len(set(self.resolved_entity_keys)) != len(self.resolved_entity_keys)
            or not set(self.resolved_entity_keys).issubset(state_keys)
        ):
            raise ValueError("Invalid resolved sync state keys")
        total_size = len(
            json.dumps(self.model_dump(mode="json"), separators=(",", ":")).encode(
                "utf-8"
            )
        )
        if total_size > 8 * 1024 * 1024:
            raise ValueError("Sync state batch exceeds the 8 MiB request limit")
        return self


class SyncBaselineCommitRequest(BaseModel):
    sender_node_id: UUID
    session_id: UUID
    sender_sequence: int = Field(ge=0)
    expected_sequence: int = Field(ge=0)


class SyncChangeBatch(BaseModel):
    sender_node_id: UUID
    through_sequence: int = Field(ge=0)
    changes: list[dict[str, object]] = Field(max_length=500)
    resolved_states: list[SyncResolvedState] = Field(default_factory=list, max_length=25)

    @model_validator(mode="after")
    def limit_sync_batch_size(self) -> "SyncChangeBatch":
        if len({state.entity_key for state in self.resolved_states}) != len(
            self.resolved_states
        ):
            raise ValueError("Duplicate resolved sync state.")
        total_size = len(
            json.dumps(self.model_dump(mode="json"), separators=(",", ":")).encode(
                "utf-8"
            )
        )
        if total_size > 8 * 1024 * 1024:
            raise ValueError("Sync batch exceeds the 8 MiB request limit")
        return self


class SyncPreviewArchiveRequest(BaseModel):
    photo_ids: list[UUID] = Field(max_length=100)


class ScanResult(BaseModel):
    id: UUID
    status: str
    jobs_total: int
    jobs_finished: int
    items_total: int = 0
    items_finished: int = 0
    items_failed: int = 0
    discovered_files: int = 0
    scope_path: str | None = None
    error: str | None
    warning: str | None = None
    created_at: datetime
    task_state: str | None = None
    active_stage: str | None = None
    current_path: str | None = None
    library_files_discovered: int | None = None
    library_jobs_queued: int | None = None
    recovery_available: bool = False
    message: str | None = None


class WorkerTaskInfo(BaseModel):
    task_id: str
    task_name: str
    scan_id: str | None = None
    active_photo_path: str | None
    active_stage: str | None
    active_started_at: datetime | None
    active_scan_status: str | None
    active_scan_jobs_finished: int | None
    active_scan_jobs_total: int | None
    active_library_files_discovered: int | None
    active_library_jobs_queued: int | None
    active_inbox_catalog_photos_checked: int | None
    active_inbox_catalog_photos_total: int | None
    active_inbox_visual_candidates_checked: int | None
    active_inbox_visual_candidates_total: int | None
    active_inbox_items_checked: int | None
    active_inbox_exact_matches: int | None
    active_inbox_possible_matches: int | None
    active_inbox_unmatched: int | None
    active_inbox_damaged: int | None


class WorkerInfo(BaseModel):
    name: str
    queue: Literal["traversal", "processing", "matching", "video"]
    online: bool
    heartbeat_at: datetime
    active_tasks: list[WorkerTaskInfo]


class RecentJob(BaseModel):
    id: UUID
    scan_id: UUID
    photo_id: UUID
    file_path: str
    status: str
    error: str | None
    created_at: datetime


class OrphanedPhotoJob(BaseModel):
    id: UUID
    scan_id: UUID
    photo_id: UUID
    file_path: str
    folder: str | None
    scan_scope_path: str | None
    scan_status: str
    scan_error: str | None
    status: str
    error: str | None
    created_at: datetime


class OrphanedPhotoJobPage(BaseModel):
    items: list[OrphanedPhotoJob]
    total: int
    offset: int
    limit: int


class PhotoJobRecoveryRequest(BaseModel):
    job_ids: list[UUID] = Field(min_length=1, max_length=100)

    @field_validator("job_ids")
    @classmethod
    def unique_job_ids(cls, job_ids: list[UUID]) -> list[UUID]:
        if len(job_ids) != len(set(job_ids)):
            raise ValueError("Photo job IDs must be unique")
        return job_ids


class RecentInboxTask(BaseModel):
    id: UUID
    scan_id: UUID
    item_kind: Literal["file", "match", "match_retry"]
    relative_path: str
    status: str
    error: str | None
    created_at: datetime


class WorkerState(BaseModel):
    paused: bool
    pending_jobs: int
    processing_jobs: int
    live_processing_jobs: int = 0
    queued_scan_items: int = 0
    processing_scan_items: int = 0
    library_scan_items_queued: int = 0
    library_scan_items_processing: int = 0
    inbox_analysis_items_queued: int = 0
    inbox_analysis_items_processing: int = 0
    inbox_matching_items_queued: int = 0
    inbox_matching_items_processing: int = 0
    orphaned_processing_jobs: int = 0
    workers: list[WorkerInfo]
    recent_jobs: list[RecentJob]
    recent_inbox_processing: list[RecentInboxTask]
    recent_inbox_matching: list[RecentInboxTask]


class WorkerQueueInfo(BaseModel):
    queue: Literal["traversal", "processing", "matching", "video"]
    label: str
    pending: int
    current_capacity: int | None
    configured_capacity: int
    minimum_capacity: int
    maximum_capacity: int
    capacity_status: Literal[
        "ready", "adjusting", "draining", "unavailable", "error"
    ]
    capacity_error: str | None = None


class WorkerQueueCapacityRequest(BaseModel):
    queue: Literal["processing", "matching", "video"]
    capacity: int = Field(ge=1, le=7)


class WorkerQueueInventory(BaseModel):
    paused: bool
    active_or_reserved_tasks: int
    clear_ready: bool
    queues: list[WorkerQueueInfo]


class WorkerQueueClearRequest(BaseModel):
    queue: Literal["traversal", "processing", "matching", "video"]


class WorkerQueueClearResult(BaseModel):
    queue: Literal["traversal", "processing", "matching", "video"]
    purged_messages: int
    interrupted_scans: int
    failed_items: int
    failed_photo_jobs: int


class ReportBucket(BaseModel):
    name: str
    photos: int
    bytes: int


class LibraryReport(BaseModel):
    total_photos: int
    total_bytes: int
    by_root_folder: list[ReportBucket]
    by_year: list[ReportBucket]
    by_year_month: list[ReportBucket]
    by_camera: list[ReportBucket]
    by_location: list[ReportBucket]
    by_file_type: list[ReportBucket]


class LibrarySourceCounts(BaseModel):
    cataloged_photos: int = 0
    processing_incomplete: int = 0
    preview_unavailable: int = 0
    exact_fingerprint_missing: int = 0
    visual_fingerprint_missing: int = 0


class LibrarySourceFolder(BaseModel):
    name: str
    relative_path: str
    available: bool | None
    is_new: bool = False
    counts_known: bool = False
    counts_stale: bool = False
    counts: LibrarySourceCounts


class LibrarySourceFile(BaseModel):
    kind: Literal["photo", "unsupported", "new"]
    relative_path: str
    file_name: str
    file_size: int
    is_video: bool = False
    video_duration_seconds: float | None = None
    video_codec: str | None = None
    video_frame_count: int = 0
    modified_at: datetime | None
    extension: str | None
    photo_id: UUID | None = None
    availability: str | None = None
    sync_verification_pending: bool = False
    sync_verification_peer: str | None = None
    processing_status: str | None = None
    processing_error: str | None = None
    captured_at: datetime | None = None
    camera_make: str | None = None
    camera_model: str | None = None
    lens_model: str | None = None
    width: int | None = None
    height: int | None = None
    latitude: float | None = None
    longitude: float | None = None
    preview_available: bool = False
    exact_fingerprint_available: bool = False
    visual_fingerprint_available: bool = False


class LibrarySourceInventory(BaseModel):
    root: str
    source_status: str
    last_scan_at: datetime | None
    refresh_pending: bool = False
    counts_stale: bool = False
    refresh_error: str | None = None
    scan_active: bool = False
    scan_scope_path: str | None = None
    folder: str
    folder_available: bool
    folder_is_new: bool = False
    counts_known: bool = False
    counts: LibrarySourceCounts
    folders: list[LibrarySourceFolder]
    total: int
    offset: int
    limit: int
    files: list[LibrarySourceFile]


class FolderScanRequest(BaseModel):
    folder: str


class PreviewIssue(BaseModel):
    id: UUID
    file_name: str
    file_path: str
    processing_status: str
    processing_error: str | None
    retry_state: Literal["ready", "unavailable", "queued", "processing"]


class PreviewIssueReport(BaseModel):
    total: int
    retryable: int
    offset: int
    limit: int
    items: list[PreviewIssue]


class PreviewRetryResult(BaseModel):
    queued: int
    skipped_unavailable: int
    skipped_active: int
    scan_ids: list[UUID]
    enqueue_errors: list[str]


class VideoFingerprintReprocessResult(BaseModel):
    queued: int
    deferred_unavailable: int
    skipped_active: int
    skipped_outside_roots: int
    scan_ids: list[UUID]
    enqueue_errors: list[str]


class PhotoJobRecoveryResult(BaseModel):
    stale_jobs_found: int
    reused: int
    queued: int
    skipped_active: int
    skipped_not_orphaned: int = 0
    skipped_unavailable: int
    scan_ids: list[UUID]
    enqueue_errors: list[str]


class UnsupportedFileBucket(BaseModel):
    location: Literal["library", "inbox"]
    extension: str | None
    files: int
    bytes: int


class UnsupportedFileEntry(BaseModel):
    relative_path: str
    extension: str | None
    file_size: int
    modified_at: datetime


class UnsupportedFileInventory(BaseModel):
    buckets: list[UnsupportedFileBucket]
    selected_location: Literal["library", "inbox"] | None
    selected_extension: str | None
    no_extension: bool
    total: int
    offset: int
    limit: int
    items: list[UnsupportedFileEntry]


class InboxScanResult(BaseModel):
    id: UUID
    status: str
    created_at: datetime
    total_items: int
    exact_matches: int
    possible_matches: int = 0
    unmatched: int
    damaged: int
    matching_items: int = 0
    catalog_photos_total: int = 0
    catalog_photos_finished: int = 0
    items_total: int = 0
    items_finished: int = 0
    items_failed: int = 0
    error: str | None
    task_state: str | None = None
    active_stage: str | None = None
    current_path: str | None = None
    recovery_available: bool = False


class VisualMatchResult(BaseModel):
    photo: PhotoResult
    distance: int


class InboxItemResult(BaseModel):
    id: UUID
    relative_path: str
    file_name: str
    file_size: int
    is_video: bool = False
    video_duration_seconds: float | None = None
    video_codec: str | None = None
    video_frame_count: int = 0
    status: str
    error: str | None
    thumbnail_available: bool
    captured_at: datetime | None
    camera_make: str | None
    camera_model: str | None
    lens_model: str | None
    width: int | None
    height: int | None
    latitude: float | None = None
    longitude: float | None = None
    matches: list[PhotoResult]
    visual_matches: list[VisualMatchResult]


class InboxMatchRetryResult(BaseModel):
    queued: bool
    message: str


class InboxMatchRetryBatchResult(BaseModel):
    queued: int
    skipped: int
    errors: list[str]


class TrashItemResult(BaseModel):
    action_id: UUID
    inbox_item_id: UUID
    relative_path: str
    trash_relative_path: str
    file_name: str
    file_size: int
    error: str | None
    created_at: datetime


class TrashInventory(BaseModel):
    items: list[TrashItemResult]
    total: int
    offset: int
    limit: int


class DamagedTrashFileResult(BaseModel):
    inbox_item_id: UUID
    relative_path: str
    trash_relative_path: str | None
    status: Literal["trashed", "failed"]
    error: str | None


class DamagedTrashResult(BaseModel):
    results: list[DamagedTrashFileResult]


class InboxExactTrashFailure(BaseModel):
    inbox_item_id: UUID
    relative_path: str
    error: str


class InboxExactTrashRequest(BaseModel):
    item_ids: list[UUID]


class InboxExactTrashResult(BaseModel):
    moved: int
    failed: list[InboxExactTrashFailure]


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
