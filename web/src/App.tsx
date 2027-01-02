import { FormEvent, Fragment, useCallback, useEffect, useRef, useState } from "react";
import { combineActivityScans, sortWorkersByQueueOrder } from "./activity";
import { buildCameraReportTree, type CameraReportNode } from "./cameraReport";
import {
  defaultSourceStatusFilters,
  filterSourceFolders,
  sourceFolderMetricDefinitions,
  sourceFolderStatus,
  type SourceFolderMetric,
  type SourceFolderStatus,
  type SourceStatusFilters,
} from "./sourceFolders";
import {
  SourceInventoryCache,
  sourceInventoryCacheKey,
} from "./sourceInventoryCache";
import { takeCompletedFolderScanCountScopes } from "./sourceScanCounts";
import { updateInboxItem } from "./inboxRetry";
import { comparisonMetadataEntries } from "./comparisonMetadata";
import {
  addNotification,
  markNotificationsRead,
  notificationKindForMessage,
  unreadNotificationCount,
  type AppNotification,
  type NotificationKind,
} from "./notifications";

const SYNC_BATCH_COOLDOWN_MS = 250;
const ORPHANED_JOBS_PAGE_SIZE = 50;
const MAX_SELECTED_ORPHANED_JOBS = 100;

type Photo = {
  id: string;
  file_name: string;
  file_path: string;
  file_size: number;
  is_video: boolean;
  video_duration_seconds: number | null;
  video_codec: string | null;
  video_frame_count: number;
  availability: "available" | "missing";
  sync_verification_pending: boolean;
  processing_status: string;
  processing_error: string | null;
  captured_at: string | null;
  camera_make: string | null;
  camera_model: string | null;
  lens_model: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
};

type Scan = {
  id: string;
  status: string;
  scope_path: string | null;
  jobs_total: number;
  jobs_finished: number;
  items_total: number;
  items_finished: number;
  items_failed: number;
  discovered_files: number;
  error: string | null;
  warning: string | null;
  created_at: string;
  task_state: "queued" | "active" | "stale_queue" | "not_reported" | null;
  active_stage: string | null;
  current_path: string | null;
  library_files_discovered: number | null;
  library_jobs_queued: number | null;
  recovery_available: boolean;
  message: string | null;
};

type InboxScan = {
  id: string;
  status: string;
  created_at: string;
  total_items: number;
  exact_matches: number;
  possible_matches: number;
  unmatched: number;
  damaged: number;
  matching_items: number;
  catalog_photos_total: number;
  catalog_photos_finished: number;
  items_total: number;
  items_finished: number;
  items_failed: number;
  error: string | null;
  task_state: string | null;
  active_stage: string | null;
  current_path: string | null;
  recovery_available: boolean;
};

type WorkerState = {
  paused: boolean;
  pending_jobs: number;
  processing_jobs: number;
  live_processing_jobs: number;
  queued_scan_items: number;
  processing_scan_items: number;
  library_scan_items_queued: number;
  library_scan_items_processing: number;
  inbox_analysis_items_queued: number;
  inbox_analysis_items_processing: number;
  inbox_matching_items_queued: number;
  inbox_matching_items_processing: number;
  orphaned_processing_jobs: number;
  workers: {
    name: string;
    queue: "traversal" | "processing" | "matching" | "video";
    online: boolean;
    heartbeat_at: string;
    active_tasks: {
      task_id: string;
      task_name: string;
      scan_id: string | null;
      active_photo_path: string | null;
      active_stage: string | null;
      active_started_at: string | null;
      active_scan_status: string | null;
      active_scan_jobs_finished: number | null;
      active_scan_jobs_total: number | null;
      active_library_files_discovered: number | null;
      active_library_jobs_queued: number | null;
      active_inbox_catalog_photos_checked: number | null;
      active_inbox_catalog_photos_total: number | null;
      active_inbox_visual_candidates_checked: number | null;
      active_inbox_visual_candidates_total: number | null;
      active_inbox_items_checked: number | null;
      active_inbox_exact_matches: number | null;
      active_inbox_possible_matches: number | null;
      active_inbox_unmatched: number | null;
      active_inbox_damaged: number | null;
    }[];
  }[];
  recent_jobs: {
    id: string;
    scan_id: string;
    photo_id: string;
    file_path: string;
    status: string;
    error: string | null;
    created_at: string;
  }[];
  recent_inbox_processing: RecentInboxTask[];
  recent_inbox_matching: RecentInboxTask[];
};

type RecentInboxTask = {
  id: string;
  scan_id: string;
  item_kind: "file" | "match" | "match_retry";
  relative_path: string;
  status: string;
  error: string | null;
  created_at: string;
};

type WorkerQueueInventory = {
  paused: boolean;
  active_or_reserved_tasks: number;
  clear_ready: boolean;
  queues: {
    queue: "traversal" | "processing" | "matching" | "video";
    label: string;
    pending: number;
    current_capacity: number | null;
    configured_capacity: number;
    minimum_capacity: number;
    maximum_capacity: number;
    capacity_status: "ready" | "adjusting" | "draining" | "unavailable" | "error";
    capacity_error: string | null;
  }[];
};

type WorkerQueueClearResult = {
  queue: WorkerQueueInventory["queues"][number]["queue"];
  purged_messages: number;
  interrupted_scans: number;
  failed_items: number;
  failed_photo_jobs: number;
};

type ReportBucket = {
  name: string;
  photos: number;
  bytes: number;
};

type LibraryReport = {
  total_photos: number;
  total_bytes: number;
  by_root_folder: ReportBucket[];
  by_year: ReportBucket[];
  by_year_month: ReportBucket[];
  by_camera: ReportBucket[];
  by_location: ReportBucket[];
  by_file_type: ReportBucket[];
};

type LibrarySourceFile = {
  kind: "photo" | "unsupported" | "new";
  relative_path: string;
  file_name: string;
  file_size: number;
  modified_at: string | null;
  extension: string | null;
  is_video: boolean;
  video_duration_seconds: number | null;
  video_codec: string | null;
  video_frame_count: number;
  photo_id: string | null;
  availability: string | null;
  sync_verification_pending: boolean;
  sync_verification_peer: string | null;
  processing_status: string | null;
  processing_error: string | null;
  captured_at: string | null;
  camera_make: string | null;
  camera_model: string | null;
  lens_model: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
  preview_available: boolean;
  exact_fingerprint_available: boolean;
  visual_fingerprint_available: boolean;
};

type SourceStatusIconName =
  | "original"
  | "processing"
  | "preview"
  | "exact"
  | "visual";

function SourceStatusIcon({
  name,
  label,
  active,
  error = false,
  state,
  decorative = false,
}: {
  name: SourceStatusIconName;
  label: string;
  active: boolean;
  error?: boolean;
  state?: SourceFolderStatus;
  decorative?: boolean;
}) {
  const statusClass = state
    ? state === "present"
      ? "active"
      : state === "missing"
        ? "error"
        : "disabled"
    : `${active ? "active" : "disabled"} ${error ? "error" : ""}`;
  return (
    <span
      className={`source-status-icon ${statusClass} ${state ? `state-${state}` : ""}`}
      aria-hidden={decorative ? true : undefined}
      role={decorative ? undefined : "img"}
      aria-label={decorative ? undefined : label}
      title={decorative ? undefined : label}
    >
      {state === "unknown" ? (
        <span aria-hidden="true">?</span>
      ) : (
        <svg viewBox="0 0 24 24" aria-hidden="true" fill="none">
        {name === "original" && (
          <>
            <path d="M6 3.5h8l4 4v13H6z" />
            <path d="M14 3.5v4h4M8.5 14l2.2 2.2 4.8-5" />
          </>
        )}
        {name === "processing" && (
          <>
            <path d="m10 3-.7 2.2a7.6 7.6 0 0 0-1.6.9l-2.2-.5-1.7 3 1.5 1.7a8 8 0 0 0 0 1.8l-1.5 1.7 1.7 3 2.2-.5a7.6 7.6 0 0 0 1.6.9L10 19h4l.7-2.2a7.6 7.6 0 0 0 1.6-.9l2.2.5 1.7-3-1.5-1.7a8 8 0 0 0 0-1.8l1.5-1.7-1.7-3-2.2.5a7.6 7.6 0 0 0-1.6-.9L14 3z" />
            {active ? (
              <path d="m10 11 1.5 1.5 2.5-3" />
            ) : (
              <circle cx="12" cy="11" r="2" />
            )}
          </>
        )}
        {name === "preview" && (
          <>
            <rect x="3.5" y="4.5" width="17" height="15" rx="2" />
            <circle cx="9" cy="9.5" r="1.5" />
            <path d="m5 17 5-5 3 3 2-2 4 4" />
          </>
        )}
        {name === "exact" && (
          <>
            <path d="m9 3-2 18M17 3l-2 18M4 9h16M3 15h16" />
          </>
        )}
        {name === "visual" && (
          <>
            <circle cx="12" cy="12" r="8.5" />
            <path d="m12 3.5 2 6.2 6.5 2.3-6.2 2-2.3 6.5-2-6.2L3.5 12l6.2-2z" />
          </>
        )}
        </svg>
      )}
    </span>
  );
}

type LibrarySourceCounts = {
  cataloged_photos: number;
  processing_incomplete: number;
  preview_unavailable: number;
  exact_fingerprint_missing: number;
  visual_fingerprint_missing: number;
};

type LibrarySourceFolder = {
  name: string;
  relative_path: string;
  available: boolean | null;
  is_new: boolean;
  counts_known: boolean;
  counts_stale: boolean;
  counts: LibrarySourceCounts;
};

type LibrarySourceInventory = {
  root: string;
  source_status: string;
  last_scan_at: string | null;
  refresh_pending: boolean;
  counts_stale: boolean;
  refresh_error: string | null;
  scan_active: boolean;
  scan_scope_path: string | null;
  folder: string;
  folder_available: boolean;
  folder_is_new: boolean;
  counts_known: boolean;
  counts: LibrarySourceCounts;
  folders: LibrarySourceFolder[];
  total: number;
  offset: number;
  limit: number;
  files: LibrarySourceFile[];
};

type PreviewIssue = {
  id: string;
  file_name: string;
  file_path: string;
  processing_status: string;
  processing_error: string | null;
  retry_state: "ready" | "unavailable" | "queued" | "processing";
};

type PreviewIssueReport = {
  total: number;
  retryable: number;
  offset: number;
  limit: number;
  items: PreviewIssue[];
};

type PreviewRetryResult = {
  queued: number;
  skipped_unavailable: number;
  skipped_active: number;
  scan_ids: string[];
  enqueue_errors: string[];
};

type PhotoJobRecoveryResult = {
  stale_jobs_found: number;
  reused: number;
  queued: number;
  skipped_active: number;
  skipped_not_orphaned: number;
  skipped_unavailable: number;
  scan_ids: string[];
  enqueue_errors: string[];
};

function photoJobRecoverySummary(result: PhotoJobRecoveryResult): string {
  const summary = [
    `Reused ${result.reused.toLocaleString()} verified results.`,
    `Queued ${result.queued.toLocaleString()} photos for recovery.`,
    result.skipped_unavailable
      ? `${result.skipped_unavailable.toLocaleString()} jobs with unavailable originals were moved to Preview issues.`
      : "",
    result.skipped_active
      ? `Skipped ${result.skipped_active.toLocaleString()} jobs with queued, active, or reserved work.`
      : "",
    result.skipped_not_orphaned
      ? `Skipped ${result.skipped_not_orphaned.toLocaleString()} jobs no longer marked processing.`
      : "",
    result.enqueue_errors.length
      ? `${result.enqueue_errors.length} recovery jobs could not be queued: ${result.enqueue_errors
          .slice(0, 3)
          .join("; ")}`
      : "",
  ].filter(Boolean).join(" ");
  return result.scan_ids.length
    ? `${summary} Follow recovery progress in Activity.`
    : summary;
}

type OrphanedPhotoJob = {
  id: string;
  scan_id: string;
  photo_id: string;
  file_path: string;
  folder: string | null;
  scan_scope_path: string | null;
  scan_status: string;
  scan_error: string | null;
  status: string;
  error: string | null;
  created_at: string;
};

type OrphanedPhotoJobPage = {
  items: OrphanedPhotoJob[];
  total: number;
  offset: number;
  limit: number;
};

type LibraryFilters = {
  query: string;
  camera: string;
  cameraBucket: string;
  dateFrom: string;
  dateTo: string;
  captureDateUnknown: boolean;
  rootFolder: string;
  fileType: string;
  gps: "" | "present" | "missing";
  includeMissing: boolean;
};

type UnsupportedFileBucket = {
  location: "library" | "inbox";
  extension: string | null;
  files: number;
  bytes: number;
};

type UnsupportedFileEntry = {
  relative_path: string;
  extension: string | null;
  file_size: number;
  modified_at: string;
};

type UnsupportedFileInventory = {
  buckets: UnsupportedFileBucket[];
  selected_location: "library" | "inbox" | null;
  selected_extension: string | null;
  no_extension: boolean;
  total: number;
  offset: number;
  limit: number;
  items: UnsupportedFileEntry[];
};

type LibraryState = {
  root: string;
  status: string;
  last_scan_at: string | null;
};

type InboxItem = {
  id: string;
  relative_path: string;
  file_name: string;
  file_size: number;
  is_video: boolean;
  video_duration_seconds: number | null;
  video_codec: string | null;
  video_frame_count: number;
  status:
    | "exact_duplicate"
    | "possible_match"
    | "unmatched"
    | "damaged"
    | "processing"
    | "matching"
    | "match_failed"
    | "interrupted";
  error: string | null;
  thumbnail_available: boolean;
  captured_at: string | null;
  camera_make: string | null;
  camera_model: string | null;
  lens_model: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
  matches: Photo[];
  visual_matches: { photo: Photo; distance: number }[];
};

type InboxPreviewDetailsProps = {
  capturedAt: string | null;
  cameraMake: string | null;
  cameraModel: string | null;
  lensModel: string | null;
  width: number | null;
  height: number | null;
  latitude: number | null;
  longitude: number | null;
  fileSize: number;
  path: string;
  isVideo: boolean;
  videoDuration: number | null;
  videoCodec: string | null;
  videoFrameCount: number;
  storyboardEndpoint: string;
};

type InboxReviewStatus = "exact_duplicate" | "possible_match";

type InboxReviewSession = {
  scanId: string;
  status: InboxReviewStatus;
  items: InboxItem[];
  index: number;
};

type InboxState = {
  scan: InboxScan | null;
  items: InboxItem[];
};

type InboxMatchRetryResult = {
  queued: boolean;
  message: string;
};

type InboxMatchRetryBatchResult = {
  queued: number;
  skipped: number;
  errors: string[];
};

type InboxFilterStatus =
  | "exact_duplicate"
  | "possible_match"
  | "unmatched"
  | "damaged";

function inboxItemStatusLabel(status: InboxItem["status"]): string {
  switch (status) {
    case "possible_match":
      return "possible visual match";
    case "processing":
      return "analyzing media";
    case "matching":
      return "waiting for Library match";
    case "match_failed":
      return "match failed";
    default:
      return status.replaceAll("_", " ");
  }
}

function formatDuration(seconds: number | null): string {
  if (seconds === null || !Number.isFinite(seconds)) return "Duration unavailable";
  const totalSeconds = Math.floor(seconds);
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const remainingSeconds = totalSeconds % 60;
  return hours > 0
    ? `${hours}:${String(minutes).padStart(2, "0")}:${String(remainingSeconds).padStart(2, "0")}`
    : `${minutes}:${String(remainingSeconds).padStart(2, "0")}`;
}

const INBOX_PAGE_SIZE = 200;
const TRASH_PAGE_SIZE = 100;

function inboxStatusCount(
  scan: NonNullable<InboxState["scan"]>,
  status: InboxFilterStatus,
): number {
  switch (status) {
    case "exact_duplicate":
      return scan.exact_matches;
    case "possible_match":
      return scan.possible_matches;
    case "unmatched":
      return scan.unmatched;
    case "damaged":
      return scan.damaged;
  }
}

type TrashItem = {
  action_id: string;
  inbox_item_id: string;
  relative_path: string;
  trash_relative_path: string;
  file_name: string;
  file_size: number;
  error: string | null;
  created_at: string;
};

type TrashInventory = {
  items: TrashItem[];
  total: number;
  offset: number;
  limit: number;
};

type DamagedTrashResult = {
  results: {
    inbox_item_id: string;
    relative_path: string;
    trash_relative_path: string | null;
    status: "trashed" | "failed";
    error: string | null;
  }[];
};

type InboxExactTrashResult = {
  moved: number;
  failed: {
    inbox_item_id: string;
    relative_path: string;
    error: string;
  }[];
};

type ExclusionSettings = {
  patterns: string[];
};

type CatalogSyncConflict = {
  entity_key: string;
  relative_path: string;
  entity_type: string;
  local_sha256: string | null;
  remote_sha256: string | null;
  resolution: "local" | "remote" | null;
};

type CatalogSyncPreview = {
  id: string;
  remote_node_id: string;
  state: string;
  phase: string;
  processed: number;
  total: number;
  incoming_changes: number;
  outgoing_changes: number;
  incoming_photos: number;
  incoming_fingerprints: number;
  incoming_unsupported_files: number;
  incoming_deletions: number;
  conflicts_count: number;
};

type SyncPeer = {
  id: string;
  name: string;
  origin: string;
  trusted_node_id: string | null;
};

type SyncPeerLease = {
  session_id: string | null;
  owner_node_id: string | null;
  lease_until: string | null;
  error?: string;
};

type SyncPeerStatus = {
  peer_id: string;
  status: "unavailable" | "trust_required" | "identity_changed" | "online";
  last_checked_at: string;
  error: string | null;
  trusted_node_id: string | null;
  remote_node_id?: string;
  active_lease: SyncPeerLease | null;
  active_session: CatalogSyncPreview | null;
  latest_completed: CatalogSyncPreview | null;
  latest_completed_at: string | null;
};

type SyncConfiguration = {
  peers: SyncPeer[];
  control_available: boolean;
};

type CatalogSyncConflictPage = {
  conflicts: CatalogSyncConflict[];
  next_cursor: number | null;
  total: number;
  resolved_count: number;
};

type CatalogSyncApplyProgress = {
  status: string;
  phase: string;
  processed: number;
  total: number;
  message: string;
};

async function api<T>(path: string, options?: RequestInit): Promise<T> {
  const response = await fetch(`/api${path}`, {
    ...options,
    headers: { "Content-Type": "application/json", ...options?.headers },
  });
  if (!response.ok) {
    const detail = await response.json().catch(() => null);
    throw new Error(detail?.detail ?? `Request failed (${response.status})`);
  }
  return response.json() as Promise<T>;
}

function formatBytes(bytes: number): string {
  if (bytes === 0) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  const unitIndex = Math.min(
    Math.floor(Math.log(bytes) / Math.log(1024)),
    units.length - 1,
  );
  return `${(bytes / 1024 ** unitIndex).toFixed(unitIndex === 0 ? 0 : 1)} ${units[unitIndex]}`;
}

function InboxPreviewDetails({
  capturedAt,
  cameraMake,
  cameraModel,
  lensModel,
  width,
  height,
  latitude,
  longitude,
  fileSize,
  path,
  isVideo,
  videoDuration,
  videoCodec,
  videoFrameCount,
  storyboardEndpoint,
}: InboxPreviewDetailsProps) {
  const metadata = comparisonMetadataEntries({
    capturedAt,
    cameraMake,
    cameraModel,
    lensModel,
    width,
    height,
    latitude,
    longitude,
    fileSize: formatBytes(fileSize),
    path,
    isVideo,
    videoDuration: videoDuration === null ? null : formatDuration(videoDuration),
    videoCodec,
  });
  return (
    <>
      <dl className="comparison-details">
        {metadata.map(({ label, value }) => (
          <div
            className={label === "Path" ? "comparison-details-path" : undefined}
            key={label}
          >
            <dt>{label}</dt>
            <dd className={value === "Not available" ? "comparison-metadata-missing" : undefined}>
              {value}
            </dd>
          </div>
        ))}
      </dl>
      {isVideo && videoFrameCount > 0 && (
        <div className="video-storyboard">
          {Array.from({ length: videoFrameCount }, (_, index) => (
            <img
              key={index}
              src={`${storyboardEndpoint}/${index}`}
              alt={`Video frame ${index + 1}`}
              loading="lazy"
            />
          ))}
        </div>
      )}
    </>
  );
}

function formatElapsed(startedAt: string): string {
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(startedAt).getTime()) / 1000));
  if (seconds < 60) return `${seconds}s`;
  const minutes = Math.floor(seconds / 60);
  const remainingSeconds = seconds % 60;
  if (minutes < 60) return `${minutes}m ${remainingSeconds}s`;
  const hours = Math.floor(minutes / 60);
  return `${hours}h ${minutes % 60}m`;
}

function ReportTable({
  title,
  buckets,
  onSelect,
  disabled,
  alphabetical = false,
  totalPhotos,
}: {
  title: string;
  buckets: ReportBucket[];
  onSelect: (bucket: ReportBucket) => void;
  disabled: boolean;
  alphabetical?: boolean;
  totalPhotos?: number;
}) {
  const displayedBuckets = alphabetical
    ? [...buckets].sort((left, right) =>
        left.name.localeCompare(right.name, undefined, {
          numeric: true,
          sensitivity: "base",
        }),
      )
    : buckets;
  return (
    <section className="report-card">
      <h3>{title}</h3>
      {buckets.length === 0 ? (
        <p className="muted-panel">No catalog data</p>
      ) : (
        <div className="report-table">
          {displayedBuckets.map((bucket) => (
            <button
              className={`report-row report-bucket-button ${totalPhotos !== undefined ? "with-share" : ""}`}
              key={bucket.name}
              type="button"
              disabled={disabled}
              aria-label={`Show ${bucket.photos.toLocaleString()} photos for ${bucket.name} in Library`}
              onClick={() => onSelect(bucket)}
            >
              <strong title={bucket.name}>{bucket.name}</strong>
              <span>{bucket.photos.toLocaleString()} photos</span>
              <span>{formatBytes(bucket.bytes)}</span>
              {totalPhotos !== undefined && (
                <ReportShare photos={bucket.photos} totalPhotos={totalPhotos} />
              )}
            </button>
          ))}
        </div>
      )}
    </section>
  );
}

function ReportShare({
  photos,
  totalPhotos,
  denominatorDescription = "all catalog photos",
}: {
  photos: number;
  totalPhotos: number;
  denominatorDescription?: string;
}) {
  const percentage = totalPhotos > 0 ? (photos / totalPhotos) * 100 : 0;
  const description = `${percentage.toFixed(1)}% of ${denominatorDescription}`;
  return (
    <span
      className="report-share"
      role="img"
      aria-label={description}
      title={description}
    >
      <span className="report-share-track">
        <span className="report-share-fill" style={{ width: `${percentage}%` }} />
      </span>
      <span className="report-share-value">{percentage.toFixed(1)}%</span>
    </span>
  );
}

function CameraReportEntry({
  node,
  onSelect,
  disabled,
  totalPhotos,
}: {
  node: CameraReportNode;
  onSelect: (bucket: ReportBucket) => void;
  disabled: boolean;
  totalPhotos: number;
}) {
  if (node.kind === "camera") {
    return (
      <button
        className="report-row report-bucket-button with-share"
        type="button"
        disabled={disabled}
        aria-label={`Show ${node.bucket.photos.toLocaleString()} photos for ${node.bucket.name} in Library`}
        onClick={() => onSelect(node.bucket)}
      >
        <strong title={node.bucket.name}>{node.bucket.name}</strong>
        <span>{node.bucket.photos.toLocaleString()} photos</span>
        <span>{formatBytes(node.bucket.bytes)}</span>
        <ReportShare photos={node.bucket.photos} totalPhotos={totalPhotos} />
      </button>
    );
  }

  return (
    <details className="camera-report-group">
      <summary className="report-row camera-report-group-summary">
        <span className="camera-report-caret" aria-hidden="true" />
        <strong title={node.prefix}>{node.prefix}</strong>
        <span>{node.cameras.toLocaleString()} cameras</span>
        <span>{formatBytes(node.bytes)}</span>
        <ReportShare photos={node.photos} totalPhotos={totalPhotos} />
      </summary>
      <div className="camera-report-children">
        {node.children.map((child) => (
          <CameraReportEntry
            key={child.key}
            node={child}
            onSelect={onSelect}
            disabled={disabled}
            totalPhotos={totalPhotos}
          />
        ))}
      </div>
    </details>
  );
}

function CameraReportTable({
  buckets,
  onSelect,
  disabled,
  totalPhotos,
}: {
  buckets: ReportBucket[];
  onSelect: (bucket: ReportBucket) => void;
  disabled: boolean;
  totalPhotos: number;
}) {
  const entries = buildCameraReportTree(buckets);
  return (
    <section className="report-card">
      <h3>Camera</h3>
      {entries.length === 0 ? (
        <p className="muted-panel">No catalog data</p>
      ) : (
        <div className="report-table camera-report-tree">
          {entries.map((entry) => (
            <CameraReportEntry
              key={entry.key}
              node={entry}
              onSelect={onSelect}
              disabled={disabled}
              totalPhotos={totalPhotos}
            />
          ))}
        </div>
      )}
    </section>
  );
}

function LibrarySourceCountsView({
  counts,
  known = true,
  stale = false,
  updating = false,
}: {
  counts: LibrarySourceCounts;
  known?: boolean;
  stale?: boolean;
  updating?: boolean;
}) {
  const countItems = [
    ["Catalog photos", counts.cataloged_photos],
    ["Processing incomplete", counts.processing_incomplete],
    ["Preview unavailable", counts.preview_unavailable],
    ["Exact fingerprint missing", counts.exact_fingerprint_missing],
    ["Visual fingerprint missing", counts.visual_fingerprint_missing],
  ] as const;
  return (
    <div className="source-folder-counts" role="group" aria-label="Catalog photo counts">
      {countItems.map(([label, count], index) => {
        const staleCatalogCount = index === 0 && known && stale && !updating;
        const value = known ? count.toLocaleString() : "?";
        const tooltip = `${label}${
          updating
            ? " — Updating during a scan; this count may be incomplete"
            : stale && known
              ? " — Previous count; refresh pending"
              : ""
        }`;
        return (
          <Fragment key={label}>
            {index > 0 && (
              <span
                className={`source-folder-count-separator${index === 1 ? " primary" : ""}`}
                aria-hidden="true"
              >
                {index === 1 ? "::" : "|"}
              </span>
            )}
            <strong
              title={tooltip}
              aria-label={`${label}: ${staleCatalogCount ? "~" : ""}${value}`}
            >
              <span className={staleCatalogCount ? "stale" : undefined}>{value}</span>
            </strong>
          </Fragment>
        );
      })}
    </div>
  );
}

function sourceFolderCountsUpdating(
  folder: string,
  scanActive: boolean,
  scanScopePath: string | null,
): boolean {
  if (!scanActive) return false;
  if (!scanScopePath) return true;
  return (
    !folder ||
    folder === scanScopePath ||
    folder.startsWith(`${scanScopePath}/`) ||
    scanScopePath.startsWith(`${folder}/`)
  );
}

function YearMonthReportTable({
  buckets,
  onSelect,
  disabled,
}: {
  buckets: ReportBucket[];
  onSelect: (bucket: ReportBucket) => void;
  disabled: boolean;
}) {
  const groups = new Map<string, ReportBucket[]>();
  for (const bucket of buckets) {
    const year = /^\d{4}-\d{2}$/.test(bucket.name)
      ? bucket.name.slice(0, 4)
      : "Unknown";
    const yearBuckets = groups.get(year) ?? [];
    yearBuckets.push(bucket);
    groups.set(year, yearBuckets);
  }
  const years = [...groups.keys()].sort((left, right) =>
    left.localeCompare(right, undefined, { numeric: true, sensitivity: "base" }),
  );
  const [selectedYear, setSelectedYear] = useState(years[0] ?? "Unknown");
  const selectedBuckets = [...(groups.get(selectedYear) ?? [])].sort((left, right) =>
    left.name.localeCompare(right.name, undefined, {
      numeric: true,
      sensitivity: "base",
    }),
  );
  const selectedYearTotalPhotos = selectedBuckets.reduce(
    (total, bucket) => total + bucket.photos,
    0,
  );

  return (
    <section className="report-card">
      <h3>Capture year-month</h3>
      {years.length === 0 ? (
        <p className="muted-panel">No catalog data</p>
      ) : (
        <>
          <div className="year-month-tabs" role="tablist" aria-label="Capture year">
            {years.map((year) => (
              <button
                className={`year-month-tab ${selectedYear === year ? "active" : ""}`}
                key={year}
                type="button"
                role="tab"
                aria-selected={selectedYear === year}
                onClick={() => setSelectedYear(year)}
              >
                {year}
              </button>
            ))}
          </div>
          <div className="report-table" role="tabpanel" aria-label={`Months in ${selectedYear}`}>
            {selectedBuckets.map((bucket) => (
              <button
                className="report-row report-bucket-button with-share"
                key={bucket.name}
                type="button"
                disabled={disabled}
                aria-label={`Show ${bucket.photos.toLocaleString()} photos for ${bucket.name} in Library`}
                onClick={() => onSelect(bucket)}
              >
                <strong title={bucket.name}>{bucket.name}</strong>
                <span>{bucket.photos.toLocaleString()} photos</span>
                <span>{formatBytes(bucket.bytes)}</span>
                <ReportShare
                  photos={bucket.photos}
                  totalPhotos={selectedYearTotalPhotos}
                  denominatorDescription={
                    selectedYear === "Unknown"
                      ? "photos with unknown capture year"
                      : `photos captured in ${selectedYear}`
                  }
                />
              </button>
            ))}
          </div>
        </>
      )}
    </section>
  );
}

function App() {
  const [photos, setPhotos] = useState<Photo[]>([]);
  const photosLoaded = useRef(false);
  const lastPhotoQuery = useRef("include_missing=false&limit=16&random_sample=true");
  const lastInboxScanId = useRef<string | null>(null);
  const [inbox, setInbox] = useState<InboxState>({ scan: null, items: [] });
  const [inboxFilterStatus, setInboxFilterStatus] = useState<InboxFilterStatus | null>(null);
  const [inboxOffset, setInboxOffset] = useState(0);
  const [trash, setTrash] = useState<TrashItem[]>([]);
  const [trashOffset, setTrashOffset] = useState(0);
  const [trashTotal, setTrashTotal] = useState(0);
  const [activeView, setActiveView] = useState<
    "library" | "source" | "inbox" | "trash" | "activity" | "report" | "preview-issues" | "sync"
  >("library");
  const [scans, setScans] = useState<Scan[]>([]);
  const [inboxScans, setInboxScans] = useState<InboxScan[]>([]);
  const libraryScansAwaitingCountRefresh = useRef(new Set<string>());
  const [workers, setWorkers] = useState<WorkerState>({
    paused: false,
    pending_jobs: 0,
    processing_jobs: 0,
    live_processing_jobs: 0,
    queued_scan_items: 0,
    processing_scan_items: 0,
    library_scan_items_queued: 0,
    library_scan_items_processing: 0,
    inbox_analysis_items_queued: 0,
    inbox_analysis_items_processing: 0,
    inbox_matching_items_queued: 0,
    inbox_matching_items_processing: 0,
    orphaned_processing_jobs: 0,
    workers: [],
    recent_jobs: [],
    recent_inbox_processing: [],
    recent_inbox_matching: [],
  });
  const [orphanedJobsPage, setOrphanedJobsPage] =
    useState<OrphanedPhotoJobPage | null>(null);
  const [orphanedJobsOffset, setOrphanedJobsOffset] = useState(0);
  const [orphanedJobFilters, setOrphanedJobFilters] = useState({
    folder: "",
    scanScope: "",
  });
  const [orphanedJobFilterDraft, setOrphanedJobFilterDraft] =
    useState(orphanedJobFilters);
  const [selectedOrphanedJobIds, setSelectedOrphanedJobIds] =
    useState<Set<string>>(() => new Set());
  const [loadingOrphanedJobs, setLoadingOrphanedJobs] = useState(false);
  const [recoveringSelectedJobs, setRecoveringSelectedJobs] = useState(false);
  const [orphanedJobsError, setOrphanedJobsError] = useState<string | null>(null);
  const [orphanedJobsRefreshKey, setOrphanedJobsRefreshKey] = useState(0);
  const [queueInventory, setQueueInventory] = useState<WorkerQueueInventory>({
    paused: false,
    active_or_reserved_tasks: 0,
    clear_ready: false,
    queues: [],
  });
  const [resizingQueue, setResizingQueue] = useState<
    WorkerQueueInventory["queues"][number]["queue"] | null
  >(null);
  const [report, setReport] = useState<LibraryReport | null>(null);
  const [libraryFilterOptions, setLibraryFilterOptions] = useState<LibraryReport | null>(null);
  const [libraryFilterOptionsLoading, setLibraryFilterOptionsLoading] = useState(false);
  const [sourceInventory, setSourceInventory] = useState<LibrarySourceInventory | null>(null);
  const [sourceFolder, setSourceFolder] = useState("");
  const [sourceStatusFilters, setSourceStatusFilters] =
    useState<SourceStatusFilters>(defaultSourceStatusFilters);
  const [sourceOffset, setSourceOffset] = useState(0);
  const [sourceReload, setSourceReload] = useState(0);
  const [sourceLoading, setSourceLoading] = useState(false);
  const sourceInventoryCacheRef = useRef<SourceInventoryCache<LibrarySourceInventory> | null>(null);
  if (!sourceInventoryCacheRef.current) {
    sourceInventoryCacheRef.current = new SourceInventoryCache<LibrarySourceInventory>(12);
  }
  const [previewIssues, setPreviewIssues] = useState<PreviewIssueReport | null>(null);
  const [previewIssueOffset, setPreviewIssueOffset] = useState(0);
  const [unsupportedInventory, setUnsupportedInventory] = useState<UnsupportedFileInventory | null>(null);
  const [unsupportedSelection, setUnsupportedSelection] = useState<{
    location: "library" | "inbox";
    extension: string | null;
  } | null>(null);
  const [unsupportedLoading, setUnsupportedLoading] = useState(false);
  const [library, setLibrary] = useState<LibraryState | null>(null);
  const [selectedPhoto, setSelectedPhoto] = useState<Photo | null>(null);
  const [selectedPhotoFromSource, setSelectedPhotoFromSource] = useState(false);
  const [selectedPhotoPreviewAvailable, setSelectedPhotoPreviewAvailable] = useState(true);
  const [sourcePreviewLoadingPhotoId, setSourcePreviewLoadingPhotoId] = useState<string | null>(null);
  const [previewVersion, setPreviewVersion] = useState(0);
  const [reprocessingPhotoId, setReprocessingPhotoId] = useState<string | null>(null);
  const [removingPhotoId, setRemovingPhotoId] = useState<string | null>(null);
  const [photoRemovalConfirmationId, setPhotoRemovalConfirmationId] = useState<string | null>(null);
  const [photoRemovalError, setPhotoRemovalError] = useState<string | null>(null);
  const [selectedInboxItem, setSelectedInboxItem] = useState<InboxItem | null>(null);
  const [inboxReviewSession, setInboxReviewSession] = useState<InboxReviewSession | null>(null);
  const [retryingInboxItemIds, setRetryingInboxItemIds] = useState<Set<string>>(() => new Set());
  const [inboxRetryErrors, setInboxRetryErrors] = useState<Record<string, string>>({});
  const [query, setQuery] = useState("");
  const [showAllLibraryFilters, setShowAllLibraryFilters] = useState(false);
  const [camera, setCamera] = useState("");
  const [cameraBucket, setCameraBucket] = useState("");
  const [dateFrom, setDateFrom] = useState("");
  const [dateTo, setDateTo] = useState("");
  const [captureDateUnknown, setCaptureDateUnknown] = useState(false);
  const [rootFolder, setRootFolder] = useState("");
  const [fileType, setFileType] = useState("");
  const [gps, setGps] = useState<"" | "present" | "missing">("");
  const [includeMissing, setIncludeMissing] = useState(false);
  const [notifications, setNotifications] = useState<AppNotification[]>([]);
  const [notificationsOpen, setNotificationsOpen] = useState(false);
  const notificationsOpenRef = useRef(false);
  const moreMenuRef = useRef<HTMLDivElement>(null);
  const notifiedScanErrors = useRef(new Set<string>());
  notificationsOpenRef.current = notificationsOpen;
  const [busy, setBusy] = useState(false);
  const [retryingPreviewIssues, setRetryingPreviewIssues] = useState(false);
  const [recoveringPhotoJobs, setRecoveringPhotoJobs] = useState(false);
  const [skipTrashConfirmation, setSkipTrashConfirmation] = useState(false);
  const [skipPhotoRemovalConfirmation, setSkipPhotoRemovalConfirmation] = useState(false);
  const [exclusionPatterns, setExclusionPatterns] = useState<string[]>([]);
  const [exclusionDraft, setExclusionDraft] = useState("");
  const [exclusionsOpen, setExclusionsOpen] = useState(false);
  const [savingExclusions, setSavingExclusions] = useState(false);
  const [moreMenuOpen, setMoreMenuOpen] = useState(false);
  const [syncPeers, setSyncPeers] = useState<SyncPeer[]>([]);
  const [syncPeerId, setSyncPeerId] = useState("");
  const [syncControlAvailable, setSyncControlAvailable] = useState(false);
  const [syncControlToken, setSyncControlToken] = useState("");
  const [syncPeerStatus, setSyncPeerStatus] = useState<SyncPeerStatus | null>(null);
  const [syncStatusLoading, setSyncStatusLoading] = useState(false);
  const [syncPreview, setSyncPreview] = useState<CatalogSyncPreview | null>(null);
  const [syncConflictPage, setSyncConflictPage] =
    useState<CatalogSyncConflictPage | null>(null);
  const [syncConflictCursors, setSyncConflictCursors] = useState<number[]>([0]);
  const [syncResolutions, setSyncResolutions] = useState<
    Record<string, "local" | "remote">
  >({});
  const [syncBusy, setSyncBusy] = useState(false);
  const [syncError, setSyncError] = useState<string | null>(null);
  const selectedSyncPeer = syncPeers.find((peer) => peer.id === syncPeerId);
  const unreadNotifications = unreadNotificationCount(notifications);
  const moreNavigationActive =
    ["trash", "report", "preview-issues", "sync"].includes(activeView) ||
    exclusionsOpen;
  useEffect(() => {
    if (!moreMenuOpen) return;
    const closeOnOutsideClick = (event: PointerEvent) => {
      if (event.target instanceof Node && !moreMenuRef.current?.contains(event.target)) {
        setMoreMenuOpen(false);
      }
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setMoreMenuOpen(false);
    };
    document.addEventListener("pointerdown", closeOnOutsideClick);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsideClick);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [moreMenuOpen]);
  const notify = useCallback((
    message: string,
    kind: NotificationKind = notificationKindForMessage(message),
    details: string[] = [],
  ) => {
    if (!message.trim()) return;
    setNotifications((current) =>
      addNotification(
        current,
        message,
        kind,
        Date.now(),
        notificationsOpenRef.current,
        details,
      ),
    );
  }, []);
  const setNotice = useCallback((message: string) => {
    if (message) notify(message);
  }, [notify]);
  const inboxPageTotal = inbox.scan
    ? inboxFilterStatus
      ? inboxStatusCount(inbox.scan, inboxFilterStatus)
      : inbox.scan.total_items
    : 0;
  const recentScans = combineActivityScans(scans, inboxScans);

  const refresh = useCallback(async (
    loadPhotos = true,
    checkTrashFiles = false,
  ) => {
    try {
      const inboxParams = new URLSearchParams({
        limit: String(INBOX_PAGE_SIZE),
        offset: String(inboxOffset),
      });
      const trashParams = new URLSearchParams({
        limit: String(TRASH_PAGE_SIZE),
        offset: String(trashOffset),
      });
      if (checkTrashFiles) trashParams.set("check_files", "true");
      if (inboxFilterStatus) inboxParams.set("status", inboxFilterStatus);
      const scanRequest = api<Scan[]>("/scans");
      const inboxScanRequest = api<InboxScan[]>("/inbox/scans");
      const workerRequest = api<WorkerState>("/workers");
      const queueRequest = api<WorkerQueueInventory>("/queues");
      void scanRequest.then(setScans).catch(() => undefined);
      void inboxScanRequest.then(setInboxScans).catch(() => undefined);
      void workerRequest.then(setWorkers).catch(() => undefined);
      void queueRequest.then(setQueueInventory).catch(() => undefined);
      const [
        photoResult,
        inboxResult,
        trashResult,
        scanResult,
        inboxScanResult,
        workerResult,
        libraryResult,
        queueResult,
      ] = await Promise.all([
        loadPhotos || !photosLoaded.current
          ? api<Photo[]>(`/photos?${lastPhotoQuery.current}`)
          : Promise.resolve(null),
        api<InboxState>(`/inbox?${inboxParams.toString()}`),
        api<TrashInventory>(`/trash?${trashParams.toString()}`),
        scanRequest,
        inboxScanRequest,
        workerRequest,
        api<LibraryState>("/library"),
        queueRequest,
      ]);
      if (photoResult !== null) {
        setPhotos(photoResult);
        photosLoaded.current = true;
        setSelectedPhoto((current) => (
          current
            ? photoResult.find((photo) => photo.id === current.id) ?? current
            : current
        ));
      }
      const inboxScanId = inboxResult.scan?.id ?? null;
      const inboxTotal = inboxResult.scan
        ? inboxFilterStatus
          ? inboxStatusCount(inboxResult.scan, inboxFilterStatus)
          : inboxResult.scan.total_items
        : 0;
      const lastInboxOffset = inboxTotal > 0
        ? Math.floor((inboxTotal - 1) / INBOX_PAGE_SIZE) * INBOX_PAGE_SIZE
        : 0;
      const scanChanged = lastInboxScanId.current !== inboxScanId;
      lastInboxScanId.current = inboxScanId;
      if (scanChanged && inboxOffset !== 0) {
        setInboxOffset(0);
        setInbox({ ...inboxResult, items: [] });
      } else if (inboxOffset > lastInboxOffset) {
        setInboxOffset(lastInboxOffset);
        setInbox({ ...inboxResult, items: [] });
      } else {
        setInbox(inboxResult);
      }
      setTrashTotal(trashResult.total);
      const lastTrashOffset = trashResult.total > 0
        ? Math.floor((trashResult.total - 1) / TRASH_PAGE_SIZE) * TRASH_PAGE_SIZE
        : 0;
      if (trashOffset > lastTrashOffset) {
        setTrashOffset(lastTrashOffset);
        setTrash([]);
      } else {
        setTrash(trashResult.items);
      }
      setScans(scanResult);
        setInboxScans(inboxScanResult);
        setWorkers(workerResult);
      setLibrary(libraryResult);
      setQueueInventory(queueResult);
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load the catalog.");
    }
  }, [inboxFilterStatus, inboxOffset, trashOffset]);

  useEffect(() => {
    void refresh();
    const timer = window.setInterval(() => void refresh(false), 5000);
    return () => window.clearInterval(timer);
  }, [refresh]);

  useEffect(() => {
    if (activeView !== "activity") return;
    let cancelled = false;
    let requestInFlight = false;
    const loadOrphanedJobs = async () => {
      if (requestInFlight) return;
      requestInFlight = true;
      setLoadingOrphanedJobs(true);
      const params = new URLSearchParams({
        limit: String(ORPHANED_JOBS_PAGE_SIZE),
        offset: String(orphanedJobsOffset),
      });
      if (orphanedJobFilters.folder.trim()) {
        params.set("folder", orphanedJobFilters.folder.trim());
      }
      if (orphanedJobFilters.scanScope.trim()) {
        params.set("scan_scope", orphanedJobFilters.scanScope.trim());
      }
      try {
        const result = await api<OrphanedPhotoJobPage>(
          `/jobs/orphaned-processing?${params.toString()}`,
        );
        if (cancelled) return;
        setOrphanedJobsPage(result);
        setOrphanedJobsError(null);
        if (
          (result.total === 0 && orphanedJobsOffset > 0) ||
          (result.total > 0 && orphanedJobsOffset >= result.total)
        ) {
          setOrphanedJobsOffset(
            result.total > 0
              ? Math.floor((result.total - 1) / ORPHANED_JOBS_PAGE_SIZE) *
                  ORPHANED_JOBS_PAGE_SIZE
              : 0,
          );
        }
      } catch (error) {
        if (!cancelled) {
          setOrphanedJobsError(
            error instanceof Error
              ? error.message
              : "Could not load orphaned photo jobs.",
          );
        }
      } finally {
        requestInFlight = false;
        if (!cancelled) setLoadingOrphanedJobs(false);
      }
    };
    void loadOrphanedJobs();
    const timer = window.setInterval(() => void loadOrphanedJobs(), 15000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [
    activeView,
    orphanedJobFilters,
    orphanedJobsOffset,
    orphanedJobsRefreshKey,
  ]);

  useEffect(() => {
    for (const scan of scans) {
      if (!scan.error) continue;
      const errorKey = `${scan.id}:${scan.error}`;
      if (notifiedScanErrors.current.has(errorKey)) continue;
      notifiedScanErrors.current.add(errorKey);
      notify(
        `Library scan failed: ${scan.error}`,
        "error",
        [
          `Scope: ${scan.scope_path || "Library root"}`,
          ...(scan.current_path ? [`Current file: ${scan.current_path}`] : []),
        ],
      );
    }
  }, [notify, scans]);

  useEffect(() => {
    const folders = takeCompletedFolderScanCountScopes(
      scans,
      libraryScansAwaitingCountRefresh.current,
    );
    for (const folder of folders) {
      void recalculateSourceCounts(folder);
    }
  }, [scans]);

  useEffect(() => {
    if (!notificationsOpen) return;
    function handleNotificationKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") setNotificationsOpen(false);
    }
    window.addEventListener("keydown", handleNotificationKeyDown);
    return () => window.removeEventListener("keydown", handleNotificationKeyDown);
  }, [notificationsOpen]);

  useEffect(() => {
    api<ExclusionSettings>("/settings/exclusions")
      .then(({ patterns }) => {
        setExclusionPatterns(patterns);
        setExclusionDraft(patterns.join("\n"));
      })
      .catch((error: unknown) => {
        setNotice(error instanceof Error ? error.message : "Could not load scan exclusions.");
      });
  }, []);

  useEffect(() => {
    try {
      setSkipTrashConfirmation(
        window.localStorage.getItem("photo-master.skip-trash-confirmation") === "true",
      );
    } catch {
      setNotice("Could not read the saved Trash confirmation preference.");
    }
  }, []);

  useEffect(() => {
    try {
      setSkipPhotoRemovalConfirmation(
        window.localStorage.getItem("photo-master.skip-photo-removal-confirmation") === "true",
      );
    } catch {
      setNotice("Could not read the saved photo-removal confirmation preference.");
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    void api<SyncConfiguration>("/sync/config")
      .then((configuration) => {
        if (cancelled) return;
        setSyncPeers(configuration.peers);
        setSyncControlAvailable(configuration.control_available);
        setSyncPeerId((current) => current || configuration.peers[0]?.id || "");
        if (configuration.peers.length === 0) {
          setActiveView((current) => (current === "sync" ? "library" : current));
        }
      })
      .catch((error: unknown) => {
        if (!cancelled) {
          setSyncError(
            error instanceof Error
              ? error.message
              : "Could not load configured sync peers.",
          );
        }
      });
    return () => {
      cancelled = true;
    };
  }, []);

  useEffect(() => {
    if (activeView !== "sync" || !syncPeerId || !syncControlToken) return;
    void loadSyncPeerStatus(syncPeerId, syncControlToken);
  }, [activeView, syncPeerId, syncControlToken]);

  useEffect(() => {
    if (
      !syncControlToken ||
      !syncPreview ||
      ["complete", "cancelled", "stale"].includes(syncPreview.state)
    ) {
      return;
    }
    const timer = window.setInterval(() => {
      void api<{ renewed: boolean }>(`/sync/${syncPreview.id}/lease-renew`, {
        method: "POST",
        headers: { Authorization: `Bearer ${syncControlToken}` },
      }).catch((error: unknown) => {
        setSyncError(
          error instanceof Error ? error.message : "Could not renew the sync lease.",
        );
      });
    }, 30_000);
    return () => window.clearInterval(timer);
  }, [syncControlToken, syncPreview?.id, syncPreview?.state]);

  useEffect(() => {
    if (activeView !== "report" && activeView !== "preview-issues") return;
    let cancelled = false;
    async function loadReport() {
      try {
        const [result, unsupportedResult, issuesResult] = await Promise.all([
          api<LibraryReport>("/reports/library"),
          api<UnsupportedFileInventory>("/unsupported-files"),
          api<PreviewIssueReport>(
            `/reports/library/preview-issues?limit=100&offset=${previewIssueOffset}`,
          ),
        ]);
        if (!cancelled) {
          setReport(result);
          setPreviewIssues(issuesResult);
          setUnsupportedInventory((current) =>
            current
              ? { ...current, buckets: unsupportedResult.buckets }
              : unsupportedResult,
          );
          setNotice("");
        }
      } catch (error) {
        if (!cancelled) {
          setNotice(error instanceof Error ? error.message : "Could not load the library report.");
        }
      }
    }
    void loadReport();
    const timer = window.setInterval(() => void loadReport(), 30000);
    return () => {
      cancelled = true;
      window.clearInterval(timer);
    };
  }, [activeView, previewIssueOffset]);

  useEffect(() => {
    if (activeView !== "source") return;
    let cancelled = false;
    const controller = new AbortController();
    const cacheKey = sourceInventoryCacheKey(sourceFolder, sourceOffset, sourceStatusFilters);
    const cachedInventory = sourceInventoryCacheRef.current?.get(cacheKey);
    if (cachedInventory) {
      setSourceInventory(cachedInventory);
    }
    setSourceLoading(!cachedInventory);
    const params = new URLSearchParams({
      folder: sourceFolder,
      limit: "100",
      offset: String(sourceOffset),
    });
    for (const [key, value] of Object.entries(sourceStatusFilters)) {
      params.set(`${key}_filter`, value);
    }

    async function loadSourceInventory() {
      try {
        const result = await api<LibrarySourceInventory>(
          `/library/source?${params.toString()}`,
          { signal: controller.signal },
        );
        if (!cancelled) {
          sourceInventoryCacheRef.current?.set(cacheKey, result);
          setSourceInventory(result);
          setNotice("");
        }
      } catch (error) {
        if (!cancelled) {
          setNotice(
            error instanceof Error
              ? `Could not load the Library source inventory. Saved data remains visible. ${error.message}`
              : "Could not load the Library source inventory. Saved data remains visible.",
          );
        }
      } finally {
        if (!cancelled) setSourceLoading(false);
      }
    }
    void loadSourceInventory();
    return () => {
      cancelled = true;
      controller.abort();
    };
  }, [activeView, sourceFolder, sourceOffset, sourceReload, sourceStatusFilters]);

  useEffect(() => {
    if (
      activeView !== "source" ||
      (!sourceInventory?.refresh_pending && !sourceInventory?.scan_active)
    ) {
      return;
    }
    const timer = window.setInterval(
      () => setSourceReload((current) => current + 1),
      1500,
    );
    return () => window.clearInterval(timer);
  }, [activeView, sourceInventory?.refresh_pending, sourceInventory?.scan_active]);

  async function showUnsupportedFiles(
    selection: { location: "library" | "inbox"; extension: string | null },
    offset = 0,
  ) {
    setUnsupportedSelection(selection);
    setUnsupportedLoading(true);
    setUnsupportedInventory((current) =>
      current ? { ...current, total: 0, offset, items: [] } : current,
    );
    const params = new URLSearchParams({
      location: selection.location,
      limit: "100",
      offset: String(offset),
    });
    if (selection.extension === null) {
      params.set("no_extension", "true");
    } else {
      params.set("extension", selection.extension);
    }
    try {
      setUnsupportedInventory(
        await api<UnsupportedFileInventory>(`/unsupported-files?${params.toString()}`),
      );
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load unsupported-file paths.");
    } finally {
      setUnsupportedLoading(false);
    }
  }

  async function saveExclusions(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setSavingExclusions(true);
    try {
      const result = await api<ExclusionSettings>("/settings/exclusions", {
        method: "PUT",
        body: JSON.stringify({ patterns: exclusionDraft.split(/\r?\n/) }),
      });
      setExclusionPatterns(result.patterns);
      setExclusionDraft(result.patterns.join("\n"));
      setNotice("Exclusion patterns saved. They apply to scans started from now on.");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not save scan exclusions.");
    } finally {
      setSavingExclusions(false);
    }
  }

  async function loadSyncConflictPage(
    sessionId: string,
    after: number,
    token: string,
  ) {
    const page = await api<CatalogSyncConflictPage>(
      `/sync/${sessionId}/conflicts?after=${after}&limit=50`,
      { headers: { Authorization: `Bearer ${token}` } },
    );
    setSyncConflictPage(page);
    setSyncResolutions(
      Object.fromEntries(
        page.conflicts.flatMap((conflict) =>
          conflict.resolution
            ? [[conflict.entity_key, conflict.resolution] as const]
            : [],
        ),
      ),
    );
  }

  async function loadSyncPeerStatus(peerId: string, token = syncControlToken) {
    if (!token) return;
    setSyncStatusLoading(true);
    setSyncError(null);
    try {
      const status = await api<SyncPeerStatus>(`/sync/peers/${peerId}/status`, {
        headers: { Authorization: `Bearer ${token}` },
      });
      setSyncPeerStatus(status);
      if (status.active_session) {
        setSyncPreview(status.active_session);
        if (status.active_session.state === "ready") {
          await loadSyncConflictPage(status.active_session.id, 0, token);
        } else {
          setSyncConflictPage(null);
          setSyncResolutions({});
        }
      } else {
        setSyncPreview(null);
        setSyncConflictPage(null);
        setSyncResolutions({});
      }
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not check sync peer status.",
      );
    } finally {
      setSyncStatusLoading(false);
    }
  }

  async function trustSyncPeer() {
    if (!syncPeerStatus?.remote_node_id || !syncPeerId || !syncControlToken) return;
    const identityChanged = syncPeerStatus.status === "identity_changed";
    if (
      !window.confirm(
        `${identityChanged ? "Replace the trusted identity with" : "Trust"} peer installation ${syncPeerStatus.remote_node_id}?`,
      )
    ) {
      return;
    }
    setSyncBusy(true);
    setSyncError(null);
    try {
      await api(`/sync/peers/${syncPeerId}/trust`, {
        method: "POST",
        headers: { Authorization: `Bearer ${syncControlToken}` },
        body: JSON.stringify({ node_id: syncPeerStatus.remote_node_id }),
      });
      await loadSyncPeerStatus(syncPeerId, syncControlToken);
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not trust sync peer.",
      );
    } finally {
      setSyncBusy(false);
    }
  }

  async function previewCatalogSync() {
    if (!syncPeerId || !syncControlToken) return;
    setSyncBusy(true);
    setSyncError(null);
    try {
      let preview = await api<CatalogSyncPreview>("/sync/preview", {
        method: "POST",
        headers: { Authorization: `Bearer ${syncControlToken}` },
        body: JSON.stringify({ peer_id: syncPeerId }),
      });
      setSyncPreview(preview);
      setSyncConflictPage(null);
      setSyncConflictCursors([0]);
      setSyncResolutions({});
      while (["seeding", "discovering", "conflicts"].includes(preview.state)) {
        await new Promise((resolve) =>
          window.setTimeout(resolve, SYNC_BATCH_COOLDOWN_MS),
        );
        preview = await api<CatalogSyncPreview>(
          `/sync/${preview.id}/preview-step`,
          {
            method: "POST",
            headers: { Authorization: `Bearer ${syncControlToken}` },
          },
        );
        setSyncPreview(preview);
      }
      if (preview.state === "ready") {
        await loadSyncConflictPage(preview.id, 0, syncControlToken);
      }
      await loadSyncPeerStatus(syncPeerId, syncControlToken);
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not preview catalog sync.",
      );
    } finally {
      setSyncBusy(false);
    }
  }

  async function cancelCatalogSync() {
    if (!syncPreview || !syncControlToken) return;
    setSyncBusy(true);
    setSyncError(null);
    try {
      await api(`/sync/${syncPreview.id}/cancel`, {
        method: "POST",
        headers: { Authorization: `Bearer ${syncControlToken}` },
      });
      setSyncPreview(null);
      setSyncConflictPage(null);
      setSyncResolutions({});
      await loadSyncPeerStatus(syncPeerId, syncControlToken);
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not cancel sync.",
      );
    } finally {
      setSyncBusy(false);
    }
  }

  async function applyCatalogSync() {
    if (!syncPreview) return;
    const alreadyApplying = syncPreview.state.startsWith("applying_");
    if (
      !alreadyApplying &&
      syncConflictPage?.resolved_count !== syncPreview.conflicts_count
    ) {
      return;
    }
    if (
      !window.confirm(
        alreadyApplying
          ? "Resume the confirmed catalog sync?"
          : `Apply ${syncPreview.incoming_changes.toLocaleString()} incoming and ${syncPreview.outgoing_changes.toLocaleString()} outgoing Library changes?`,
      )
    ) {
      return;
    }
    setSyncBusy(true);
    setSyncError(null);
    try {
      let result = await api<CatalogSyncApplyProgress>(
        `/sync/${syncPreview.id}/apply`,
        {
          method: "POST",
          headers: { Authorization: `Bearer ${syncControlToken}` },
          body: JSON.stringify({ confirmed: true }),
        },
      );
      while (result.status !== "complete") {
        setSyncPreview((current) =>
          current
            ? {
                ...current,
                state: result.status,
                phase: result.phase,
                processed: result.processed,
                total: result.total,
              }
            : current,
        );
        await new Promise((resolve) =>
          window.setTimeout(resolve, SYNC_BATCH_COOLDOWN_MS),
        );
        result = await api<CatalogSyncApplyProgress>(
          `/sync/${syncPreview.id}/apply`,
          {
            method: "POST",
            headers: { Authorization: `Bearer ${syncControlToken}` },
            body: JSON.stringify({ confirmed: true }),
          },
        );
      }
      setSyncPreview(null);
      setSyncConflictPage(null);
      setSyncResolutions({});
      notify(result.message);
      await loadSyncPeerStatus(syncPeerId, syncControlToken);
      setSourceReload((current) => current + 1);
      await refresh(true);
    } catch (error) {
      setSyncError(error instanceof Error ? error.message : "Catalog sync failed.");
    } finally {
      setSyncBusy(false);
    }
  }

  async function saveSyncConflictChoices() {
    if (!syncPreview || !syncConflictPage) return;
    const resolutions = syncConflictPage.conflicts.flatMap((conflict) => {
      const resolution = syncResolutions[conflict.entity_key];
      return resolution ? [{ entity_key: conflict.entity_key, resolution }] : [];
    });
    if (resolutions.length !== syncConflictPage.conflicts.length) return;
    setSyncBusy(true);
    setSyncError(null);
    try {
      const result = await api<{ resolved_count: number; conflicts_count: number }>(
        `/sync/${syncPreview.id}/resolutions`,
        {
          method: "PUT",
          headers: { Authorization: `Bearer ${syncControlToken}` },
          body: JSON.stringify({ resolutions }),
        },
      );
      setSyncConflictPage((current) =>
        current
          ? {
              ...current,
              conflicts: current.conflicts.map((conflict) => ({
                ...conflict,
                resolution: syncResolutions[conflict.entity_key] ?? null,
              })),
              resolved_count: result.resolved_count,
            }
          : current,
      );
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not save conflict choices.",
      );
    } finally {
      setSyncBusy(false);
    }
  }

  async function moveSyncConflictPage(direction: "previous" | "next") {
    if (!syncPreview || !syncConflictPage) return;
    if (
      syncConflictPage.conflicts.some(
        (conflict) => conflict.resolution !== syncResolutions[conflict.entity_key],
      )
    ) {
      return;
    }
    const cursors =
      direction === "next"
        ? syncConflictPage.next_cursor === null
          ? syncConflictCursors
          : [...syncConflictCursors, syncConflictPage.next_cursor]
        : syncConflictCursors.slice(0, -1);
    if (cursors.length === syncConflictCursors.length) return;
    const after = cursors[cursors.length - 1] ?? 0;
    setSyncBusy(true);
    setSyncError(null);
    try {
      await loadSyncConflictPage(syncPreview.id, after, syncControlToken);
      setSyncConflictCursors(cursors);
    } catch (error) {
      setSyncError(
        error instanceof Error ? error.message : "Could not load conflict page.",
      );
    } finally {
      setSyncBusy(false);
    }
  }

  async function loadLibraryFilters(filters: LibraryFilters) {
    const params = new URLSearchParams({
      include_missing: String(filters.includeMissing),
      limit: "16",
      random_sample: "true",
    });
    if (filters.query) params.set("q", filters.query);
    if (filters.cameraBucket) {
      params.set("camera_bucket", filters.cameraBucket);
    } else if (filters.camera) {
      params.set("camera", filters.camera);
    }
    if (filters.dateFrom) params.set("date_from", filters.dateFrom);
    if (filters.dateTo) params.set("date_to", filters.dateTo);
    if (filters.captureDateUnknown) params.set("capture_date_unknown", "true");
    if (filters.rootFolder) params.set("root_folder", filters.rootFolder);
    if (filters.fileType) params.set("file_type", filters.fileType);
    if (filters.gps) params.set("gps", filters.gps);
    lastPhotoQuery.current = params.toString();
    setBusy(true);
    try {
      setPhotos(await api<Photo[]>(`/photos?${params.toString()}`));
      photosLoaded.current = true;
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load Library results.");
    } finally {
      setBusy(false);
    }
  }

  async function activateLibraryFilters() {
    setShowAllLibraryFilters(true);
    if (libraryFilterOptions || libraryFilterOptionsLoading) return;
    if (report) {
      setLibraryFilterOptions(report);
      return;
    }

    setLibraryFilterOptionsLoading(true);
    try {
      setLibraryFilterOptions(await api<LibraryReport>("/reports/library"));
    } catch (error) {
      setNotice(
        error instanceof Error ? error.message : "Could not load additional Library filters.",
      );
    } finally {
      setLibraryFilterOptionsLoading(false);
    }
  }

  async function search(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    await loadLibraryFilters({
      query,
      camera,
      cameraBucket,
      dateFrom,
      dateTo,
      captureDateUnknown,
      rootFolder,
      fileType,
      gps,
      includeMissing,
    });
  }

  function openReportBucket(
    category: "root_folder" | "year" | "year_month" | "camera" | "gps" | "file_type",
    value: string,
  ) {
    const filters: LibraryFilters = {
      query: "",
      camera: "",
      cameraBucket: "",
      dateFrom: "",
      dateTo: "",
      captureDateUnknown: false,
      rootFolder: "",
      fileType: "",
      gps: "",
      includeMissing: true,
    };
    if (category === "root_folder") {
      filters.rootFolder = value;
    } else if (category === "year" || category === "year_month") {
      if (value === "Unknown") {
        filters.captureDateUnknown = true;
      } else if (category === "year") {
        filters.dateFrom = `${value}-01-01`;
        filters.dateTo = `${value}-12-31`;
      } else {
        const [yearText, monthText] = value.split("-");
        const year = Number(yearText);
        const month = Number(monthText);
        const monthEnd = new Date(Date.UTC(year, month, 0)).getUTCDate();
        filters.dateFrom = `${yearText}-${monthText}-01`;
        filters.dateTo = `${yearText}-${monthText}-${String(monthEnd).padStart(2, "0")}`;
      }
    } else if (category === "camera") {
      filters.cameraBucket = value;
    } else if (category === "gps") {
      filters.gps = value === "GPS present" ? "present" : "missing";
    } else {
      filters.fileType = value;
    }

    setQuery(filters.query);
    setCamera(filters.camera);
    setCameraBucket(filters.cameraBucket);
    setDateFrom(filters.dateFrom);
    setDateTo(filters.dateTo);
    setCaptureDateUnknown(filters.captureDateUnknown);
    setRootFolder(filters.rootFolder);
    setFileType(filters.fileType);
    setGps(filters.gps);
    setIncludeMissing(filters.includeMissing);
    void activateLibraryFilters();
    setActiveView("library");
    void loadLibraryFilters(filters);
  }

  function clearLibraryFilters() {
    const filters: LibraryFilters = {
      query: "",
      camera: "",
      cameraBucket: "",
      dateFrom: "",
      dateTo: "",
      captureDateUnknown: false,
      rootFolder: "",
      fileType: "",
      gps: "",
      includeMissing: false,
    };
    setQuery(filters.query);
    setCamera(filters.camera);
    setCameraBucket(filters.cameraBucket);
    setDateFrom(filters.dateFrom);
    setDateTo(filters.dateTo);
    setCaptureDateUnknown(filters.captureDateUnknown);
    setRootFolder(filters.rootFolder);
    setFileType(filters.fileType);
    setGps(filters.gps);
    setIncludeMissing(filters.includeMissing);
    void loadLibraryFilters(filters);
  }

  async function startFolderScan(folder = sourceFolder) {
    const folderLabel = folder || "Library root";
    if (
      !window.confirm(
        `Scan ${folderLabel}? If the complete accessible scan confirms cataloged files are absent, they will be marked missing. An empty folder requires a separate confirmation.`,
      )
    ) {
      return;
    }
    setBusy(true);
    try {
      const scan = await api<Scan>("/scans/folder", {
        method: "POST",
        body: JSON.stringify({ folder }),
      });
      libraryScansAwaitingCountRefresh.current.add(scan.id);
      await refresh(false);
      setSourceReload((value) => value + 1);
      setNotice(scan.message ?? `Started a scan of ${folderLabel}.`);
    } catch (error) {
      await refresh(false);
      setNotice(error instanceof Error ? error.message : "Could not start the folder scan.");
    } finally {
      setBusy(false);
    }
  }

  async function recalculateSourceCounts(folder = "") {
    try {
      const result = await api<{ folder: string; message: string }>(
        `/library/source/counts?folder=${encodeURIComponent(folder)}`,
        { method: "POST" },
      );
      notify(result.message);
      setSourceReload((value) => value + 1);
    } catch (error) {
      if (
        error instanceof Error
        && error.message === "A Library Source count calculation is already running."
      ) {
        setSourceReload((value) => value + 1);
        return;
      }
      notify(
        error instanceof Error
          ? error.message
          : "Could not start the Source count calculation.",
        "error",
      );
    }
  }

  async function rescanSourcePhoto(
    photoId: string,
    showResult: (message: string) => void = setNotice,
    onComplete?: (photo: Photo) => void,
  ) {
    setBusy(true);
    setReprocessingPhotoId(photoId);
    showResult("");
    try {
      const scan = await api<Scan>(`/photos/${photoId}/rescan`, { method: "POST" });
      await refresh(false);
      setSourceReload((value) => value + 1);
      showResult(scan.message ?? "Queued file reprocessing from the original.");
    } catch (error) {
      await refresh(false);
      showResult(error instanceof Error ? error.message : "Could not reprocess this file.");
      setBusy(false);
      setReprocessingPhotoId(null);
      return;
    }

    setBusy(false);

    if (!onComplete) {
      setReprocessingPhotoId(null);
      return;
    }

    if (workers.paused) {
      showResult("Reprocessing is queued. Resume workers to process this photo.");
      setReprocessingPhotoId(null);
      return;
    }

    const deadline = Date.now() + 180_000;
    try {
      while (Date.now() < deadline) {
        await new Promise((resolve) => window.setTimeout(resolve, 1000));
        const updatedPhoto = await api<Photo>(`/photos/${photoId}`);
        setSelectedPhoto((current) => (
          current?.id === photoId ? updatedPhoto : current
        ));
        if (updatedPhoto.processing_status === "complete") {
          await refresh(true);
          onComplete(updatedPhoto);
          showResult("Reprocessing completed. Metadata and preview were refreshed from the original.");
          return;
        }
        if (updatedPhoto.processing_status === "failed") {
          showResult(updatedPhoto.processing_error ?? "Photo reprocessing failed.");
          return;
        }
      }
      showResult("Reprocessing is still in progress. Check Activity for its current status.");
    } catch (error) {
      showResult(error instanceof Error ? error.message : "Could not check reprocessing status.");
    } finally {
      setReprocessingPhotoId(null);
    }
  }

  async function openSourcePhotoPreview(file: LibrarySourceFile) {
    if (file.kind !== "photo" || !file.photo_id) return;
    setSourcePreviewLoadingPhotoId(file.photo_id);
    setNotice("");
    try {
      const photo = await api<Photo>(`/photos/${file.photo_id}`);
      setSelectedPhoto(photo);
      setSelectedPhotoFromSource(true);
      setSelectedPhotoPreviewAvailable(file.preview_available);
      setPreviewVersion(0);
      setPhotoRemovalConfirmationId(null);
      setPhotoRemovalError(null);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load this photo preview.");
    } finally {
      setSourcePreviewLoadingPhotoId(null);
    }
  }

  function closePhotoPreview() {
    setSelectedPhoto(null);
    setSelectedPhotoFromSource(false);
    setPhotoRemovalConfirmationId(null);
    setPhotoRemovalError(null);
  }

  async function removePhotoFromLibrary(photo: Photo) {
    setBusy(true);
    setRemovingPhotoId(photo.id);
    setPhotoRemovalError(null);
    setPhotoRemovalConfirmationId(null);
    setNotice("");
    try {
      const result = await api<{ photo_id: string; message: string }>(
        `/photos/${photo.id}`,
        { method: "DELETE" },
      );
      setSelectedPhoto((current) => (
        current?.id === photo.id ? null : current
      ));
      await refresh(true);
      setSourceReload((value) => value + 1);
      setNotice(result.message);
    } catch (error) {
      const message = error instanceof Error
        ? error.message
        : "Could not remove this photo from the Library catalog.";
      setPhotoRemovalError(message);
      setNotice(message);
    } finally {
      setBusy(false);
      setRemovingPhotoId(null);
    }
  }

  function requestPhotoRemoval(photo: Photo) {
    if (skipPhotoRemovalConfirmation) {
      void removePhotoFromLibrary(photo);
    } else {
      setPhotoRemovalConfirmationId(photo.id);
    }
  }

  async function recoverScan(scanId = scans[0]?.id) {
    const scan = scans.find((item) => item.id === scanId);
    if (!scan) return;
    setBusy(true);
    try {
      const replacement = await api<Scan>(`/scans/${scan.id}/recover`, {
        method: "POST",
      });
      await refresh(false);
      setNotice(replacement.message ?? "Restarted the interrupted library scan.");
    } catch (error) {
      await refresh(false);
      setNotice(error instanceof Error ? error.message : "Could not recover the library scan.");
    } finally {
      setBusy(false);
    }
  }

  async function retryPreviewIssues() {
    if (!previewIssues?.retryable || retryingPreviewIssues) return;
    const confirmed = window.confirm(
      `Queue retries for ${previewIssues.retryable.toLocaleString()} photos whose originals are currently accessible?`,
    );
    if (!confirmed) return;

    setRetryingPreviewIssues(true);
    try {
      const result = await api<PreviewRetryResult>(
        "/reports/library/preview-issues/retry",
        { method: "POST" },
      );
      await refresh(false);
      const refreshedIssues = await api<PreviewIssueReport>(
        `/reports/library/preview-issues?limit=100&offset=${previewIssueOffset}`,
      );
      setPreviewIssues(refreshedIssues);
      const summary = [
        `Queued ${result.queued} preview ${result.queued === 1 ? "retry" : "retries"}.`,
        result.skipped_unavailable
          ? `Skipped ${result.skipped_unavailable} unavailable originals.`
          : "",
        result.skipped_active
          ? `Skipped ${result.skipped_active} already queued or active jobs.`
          : "",
        result.enqueue_errors.length
          ? `${result.enqueue_errors.length} retries could not be queued: ${result.enqueue_errors
              .slice(0, 3)
              .join("; ")}`
          : "",
      ].filter(Boolean).join(" ");
      setNotice(
        result.scan_ids.length
          ? `${summary} Follow retry progress in Activity.`
          : summary || "No preview retries needed to be queued.",
      );
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not retry preview processing.");
    } finally {
      setRetryingPreviewIssues(false);
    }
  }

  async function recoverProcessingJobs() {
    if (
      !workers.orphaned_processing_jobs ||
      recoveringPhotoJobs ||
      recoveringSelectedJobs
    ) return;
    const confirmed = window.confirm(
      `Recover all ${workers.orphaned_processing_jobs.toLocaleString()} orphaned photo jobs? This global action may reprocess accessible originals; verified results will be reused.`,
    );
    if (!confirmed) return;

    setRecoveringPhotoJobs(true);
    try {
      const result = await api<PhotoJobRecoveryResult>("/jobs/recover-processing", {
        method: "POST",
      });
      await refresh(false);
      setOrphanedJobsRefreshKey((current) => current + 1);
      setNotice(photoJobRecoverySummary(result));
      if (result.skipped_unavailable) {
        setPreviewIssueOffset(0);
        setActiveView("preview-issues");
      }
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not recover photo jobs.");
    } finally {
      setRecoveringPhotoJobs(false);
    }
  }

  async function recoverSelectedProcessingJobs() {
    const selectedIds = [...selectedOrphanedJobIds];
    if (
      !selectedIds.length ||
      recoveringSelectedJobs ||
      recoveringPhotoJobs
    ) return;
    const confirmed = window.confirm(
      `Recover only the ${selectedIds.length.toLocaleString()} selected orphaned photo jobs? Verified results will be reused; other accessible originals may be reprocessed.`,
    );
    if (!confirmed) return;

    setRecoveringSelectedJobs(true);
    try {
      const result = await api<PhotoJobRecoveryResult>("/jobs/recover-selected", {
        method: "POST",
        body: JSON.stringify({ job_ids: selectedIds }),
      });
      await refresh(false);
      setSelectedOrphanedJobIds(new Set());
      setOrphanedJobsRefreshKey((current) => current + 1);
      setNotice(photoJobRecoverySummary(result));
      if (result.skipped_unavailable) {
        setPreviewIssueOffset(0);
        setActiveView("preview-issues");
      }
    } catch (error) {
      setNotice(
        error instanceof Error
          ? error.message
          : "Could not recover the selected photo jobs.",
      );
    } finally {
      setRecoveringSelectedJobs(false);
    }
  }

  async function startInboxScan() {
    setBusy(true);
    try {
      await api<NonNullable<InboxState["scan"]>>("/inbox/scans", { method: "POST" });
      setActiveView("inbox");
      await refresh(false);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not start an inbox scan.");
    } finally {
      setBusy(false);
    }
  }

  async function recoverInboxScan(scan: InboxScan | null = inbox.scan) {
    if (!scan?.recovery_available || busy) return;
    const confirmed = window.confirm(
      "This Inbox scan has no active worker task. Mark it interrupted and start a replacement scan?",
    );
    if (!confirmed) return;

    setBusy(true);
    try {
      await api<NonNullable<InboxState["scan"]>>(
        `/inbox/scans/${scan.id}/recover`,
        { method: "POST" },
      );
      await refresh(false);
      setNotice("Marked the interrupted Inbox scan and started a replacement.");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not recover the Inbox scan.");
    } finally {
      setBusy(false);
    }
  }

  async function startInboxReview(status: InboxReviewStatus) {
    const scan = inbox.scan;
    if (!scan || inboxStatusCount(scan, status) === 0) return;


    setActiveView("inbox");
    setInboxFilterStatus(null);
    setInboxOffset(0);
    setBusy(true);
    try {
      const items: InboxItem[] = [];
      const pageSize = 500;
      let offset = 0;
      while (true) {
        const params = new URLSearchParams({
          limit: String(pageSize),
          offset: String(offset),
          scan_id: scan.id,
          status,
        });
        const page = await api<InboxState>(`/inbox?${params.toString()}`);
        if (page.scan?.id !== scan.id) {
          throw new Error("The Inbox scan changed while loading comparison candidates.");
        }
        items.push(...page.items);
        if (page.items.length < pageSize) break;
        offset += page.items.length;
      }

      if (items.length === 0) {
        await refresh(false);
        setNotice("No candidates remain in this match category.");
        return;
      }
      setInboxReviewSession({ scanId: scan.id, status, items, index: 0 });
      setSelectedInboxItem(items[0]);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not load comparison candidates.");
    } finally {
      setBusy(false);
    }
  }

  function filterInboxItems(status: InboxFilterStatus) {
    const scan = inbox.scan;
    if (!scan || inboxStatusCount(scan, status) === 0) return;
    setActiveView("inbox");
    setInboxReviewSession(null);
    setSelectedInboxItem(null);
    setInbox((current) => ({ ...current, items: [] }));
    setInboxOffset(0);
    setInboxFilterStatus(status);
  }

  function clearInboxFilter() {
    setInbox((current) => ({ ...current, items: [] }));
    setInboxOffset(0);
    setInboxFilterStatus(null);
  }

  function pageInboxItems(offset: number) {
    setInbox((current) => ({ ...current, items: [] }));
    setInboxOffset(offset);
  }

  async function retryInboxItemMatch(item: InboxItem) {
    setRetryingInboxItemIds((current) => new Set(current).add(item.id));
    setInboxRetryErrors((current) => {
      const { [item.id]: _previousError, ...remaining } = current;
      return remaining;
    });
    try {
      const result = await api<InboxMatchRetryResult>(
        `/inbox/items/${item.id}/retry-match`,
        { method: "POST" },
      );
      const previousStatus = item.status;
      setInbox((current) => {
        const updatedItems = updateInboxItem<InboxItem>(current.items, item.id, (currentItem) => ({
          ...currentItem,
          status: "matching",
          error: null,
        }));
        return {
          ...current,
          scan: current.scan
            ? {
                ...current.scan,
                unmatched: Math.max(
                  0,
                  current.scan.unmatched - Number(previousStatus === "unmatched"),
                ),
                possible_matches: Math.max(
                  0,
                  current.scan.possible_matches -
                    Number(previousStatus === "possible_match"),
                ),
                matching_items: current.scan.matching_items + 1,
                items_total: current.scan.items_total + 1,
              }
            : current.scan,
          items: updatedItems,
        };
      });
      setSelectedInboxItem((current) =>
        current?.id === item.id
          ? { ...current, status: "matching", error: null }
          : current,
      );
      setInboxReviewSession((current) =>
        current
          ? {
              ...current,
              items: updateInboxItem(current.items, item.id, (currentItem) => ({
                ...currentItem,
                status: "matching",
                error: null,
              })),
            }
          : current,
      );
      if (selectedInboxItem?.id === item.id) {
        if (inboxReviewSession?.items[inboxReviewSession.index]?.id === item.id) {
          advanceInboxReview();
        } else {
          setSelectedInboxItem(null);
        }
      }
      setNotice(result.message);
    } catch (error) {
      const message = error instanceof Error ? error.message : "Could not retry Inbox matching.";
      setInboxRetryErrors((current) => ({ ...current, [item.id]: message }));
      setNotice(message);
    } finally {
      setRetryingInboxItemIds((current) => {
        const remaining = new Set(current);
        remaining.delete(item.id);
        return remaining;
      });
    }
  }

  async function retryUnmatchedInboxItems() {
    const scan = inbox.scan;
    if (!scan || scan.unmatched === 0) return;
    if (
      !window.confirm(
        `Queue another Library matching attempt for ${scan.unmatched.toLocaleString()} unmatched Inbox photos? This uses saved Inbox analysis and current stored Library fingerprints; it does not read originals.`,
      )
    ) {
      return;
    }
    setBusy(true);
    try {
      const result = await api<InboxMatchRetryBatchResult>(
        `/inbox/scans/${scan.id}/retry-unmatched`,
        { method: "POST" },
      );
      await refresh(false);
      const summary = [
        `${result.queued.toLocaleString()} matching ${result.queued === 1 ? "retry" : "retries"} queued.`,
        result.skipped > 0 ? `${result.skipped.toLocaleString()} skipped because their status changed.` : "",
        result.errors.length > 0
          ? `${result.errors.length.toLocaleString()} could not be queued: ${result.errors.slice(0, 3).join("; ")}`
          : "",
      ].filter(Boolean).join(" ");
      setNotice(summary);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not retry unmatched Inbox items.");
    } finally {
      setBusy(false);
    }
  }

  function openInboxItem(item: InboxItem) {
    setInboxReviewSession(null);
    setSelectedInboxItem(item);
  }

  function advanceInboxReview(): boolean {
    if (!inboxReviewSession) return false;
    const nextIndex = inboxReviewSession.index + 1;
    if (nextIndex >= inboxReviewSession.items.length) {
      setInboxReviewSession(null);
      setSelectedInboxItem(null);
      return true;
    }
    setInboxReviewSession({ ...inboxReviewSession, index: nextIndex });
    setSelectedInboxItem(inboxReviewSession.items[nextIndex]);
    return false;
  }

  function skipInboxReviewItem() {
    const finished = advanceInboxReview();
    setNotice(
      finished
        ? "Comparison session complete. Skipped files remain in the Inbox."
        : "Skipped this file. It remains in the Inbox.",
    );
  }

  function stopInboxReview() {
    if (busy) return;
    setInboxReviewSession(null);
    setSelectedInboxItem(null);
    setNotice("Comparison session stopped. Unreviewed files remain in the Inbox.");
  }

  function closeInboxComparison() {
    if (busy) return;
    if (inboxReviewSession) {
      stopInboxReview();
      return;
    }
    setSelectedInboxItem(null);
  }

  async function moveInboxItemToTrash(item: InboxItem) {
    if (
      !skipTrashConfirmation &&
      !window.confirm(
        `Move incoming file "${item.relative_path}" to Trash? The matched library original will not be changed.`,
      )
    ) {
      return;
    }
    const reviewScanId = inboxReviewSession?.scanId;
    setBusy(true);
    try {
      const trashedItem = await api<TrashItem>(
        `/inbox/items/${item.id}/trash`,
        { method: "POST" },
      );
      setInbox((current) => ({
        ...current,
        scan: current.scan && (
          current.items.some((inboxItem) => inboxItem.id === item.id) ||
          current.scan.id === reviewScanId
        )
          ? {
              ...current.scan,
              total_items: Math.max(0, current.scan.total_items - 1),
              exact_matches: Math.max(
                0,
                current.scan.exact_matches - Number(item.status === "exact_duplicate"),
              ),
              possible_matches: Math.max(
                0,
                current.scan.possible_matches - Number(item.status === "possible_match"),
              ),
            }
          : current.scan,
        items: current.items.filter((inboxItem) => inboxItem.id !== item.id),
      }));
      setTrashTotal((current) => current + 1);
      if (trashOffset === 0) {
        setTrash((current) => [trashedItem, ...current].slice(0, TRASH_PAGE_SIZE));
      }
      let successMessage: string;
      if (inboxReviewSession?.items[inboxReviewSession.index]?.id === item.id) {
        const finished = advanceInboxReview();
        successMessage = finished
          ? `Moved ${item.relative_path} to Trash. Comparison session complete.`
          : `Moved ${item.relative_path} to Trash.`;
      } else {
        setSelectedInboxItem(null);
        successMessage = `Moved ${item.relative_path} to Trash.`;
      }
      setNotice(successMessage);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not move the inbox file to Trash.");
    } finally {
      setBusy(false);
    }
  }

  async function moveAllExactInboxItemsToTrash() {
    const session = inboxReviewSession;
    if (!session || session.status !== "exact_duplicate" || busy) return;
    const count = session.items.length;
    if (
      !window.confirm(
        `Move all ${count.toLocaleString()} exact-match Inbox files loaded in this session to Trash? Library originals will not be changed.`,
      )
    ) {
      return;
    }
    setBusy(true);
    try {
      const result = await api<InboxExactTrashResult>(
        `/inbox/scans/${session.scanId}/exact/trash`,
        {
          method: "POST",
          body: JSON.stringify({ item_ids: session.items.map((item) => item.id) }),
        },
      );
      await refresh(false);
      setInboxReviewSession(null);
      setSelectedInboxItem(null);
      notify(
        `Moved ${result.moved.toLocaleString()} exact-match ${result.moved === 1 ? "file" : "files"} to Trash; ${result.failed.length.toLocaleString()} failed. Library originals were not changed.`,
        result.failed.length > 0 ? "warning" : "success",
        result.failed.map((item) => `${item.relative_path}: ${item.error}`),
      );
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not move exact matches to Trash.");
    } finally {
      setBusy(false);
    }
  }

  async function moveDamagedInboxItemsToTrash() {
    const damagedCount = inbox.scan?.damaged ?? 0;
    if (damagedCount === 0) return;
    if (
      !window.confirm(
        `Move all ${damagedCount} damaged Inbox files to Trash/Damaged? Their folder paths will be preserved, and they can be restored to the Inbox. Library originals will not be changed.`,
      )
    ) {
      return;
    }
    setBusy(true);
    try {
      const result = await api<DamagedTrashResult>("/inbox/damaged/trash", {
        method: "POST",
      });
      await refresh(false);
      const moved = result.results.filter((item) => item.status === "trashed").length;
      const failures = result.results.filter((item) => item.status === "failed");
      notify(
        result.results.length === 0
          ? "No damaged Inbox files remained to move."
          : `Moved ${moved} damaged file${moved === 1 ? "" : "s"} to Trash/Damaged; ${failures.length} failed.`,
        failures.length > 0 ? "warning" : "success",
        result.results.map((item) =>
          item.status === "trashed"
            ? `${item.relative_path} → Trash/${item.trash_relative_path}`
            : `${item.relative_path}: not moved: ${item.error ?? "unknown error"}`,
        ),
      );
    } catch (error) {
      setNotice(
        error instanceof Error
          ? error.message
          : "Could not move damaged Inbox files to Trash/Damaged.",
      );
    } finally {
      setBusy(false);
    }
  }

  async function restoreTrashItem(item: TrashItem) {
    setBusy(true);
    try {
      await api<TrashItem>(`/trash/${item.action_id}/restore`, { method: "POST" });
      await refresh(false);
      notify(`Restored ${item.relative_path} to the Inbox.`, "success");
    } catch (error) {
      const message = error instanceof Error
        ? error.message
        : "Could not restore the inbox file.";
      await refresh(false);
      setNotice(message);
    } finally {
      setBusy(false);
    }
  }

  function updateSkipTrashConfirmation(enabled: boolean) {
    try {
      window.localStorage.setItem("photo-master.skip-trash-confirmation", String(enabled));
      setSkipTrashConfirmation(enabled);
      setNotice("");
    } catch {
      setNotice("Could not save the Trash confirmation preference in this browser.");
    }
  }

  function updateSkipPhotoRemovalConfirmation(enabled: boolean) {
    try {
      window.localStorage.setItem(
        "photo-master.skip-photo-removal-confirmation",
        String(enabled),
      );
      setSkipPhotoRemovalConfirmation(enabled);
      setNotice("");
    } catch {
      setNotice("Could not save the photo-removal confirmation preference in this browser.");
    }
  }

  useEffect(() => {
    function handleTrashShortcut(event: KeyboardEvent) {
      const item = selectedInboxItem;
      const target = event.target;
      const editingText =
        target instanceof HTMLElement &&
        target.matches("input, textarea, select, [contenteditable='true']");
      if (
        !(event.ctrlKey || event.metaKey) ||
        event.altKey ||
        event.shiftKey ||
        event.key.toLowerCase() !== "x" ||
        editingText ||
        !item ||
        (item.status !== "exact_duplicate" && item.status !== "possible_match")
      ) {
        return;
      }
      event.preventDefault();
      if (busy || event.repeat) return;
      void moveInboxItemToTrash(item);
    }

    window.addEventListener("keydown", handleTrashShortcut);
    return () => window.removeEventListener("keydown", handleTrashShortcut);
  }, [selectedInboxItem, busy, skipTrashConfirmation]);

  useEffect(() => {
    function handlePhotoRemovalShortcut(event: KeyboardEvent) {
      const photo = selectedPhoto;
      const target = event.target;
      const editingText =
        target instanceof HTMLElement &&
        target.matches("input, textarea, select, [contenteditable='true']");
      if (
        !(event.ctrlKey || event.metaKey) ||
        event.altKey ||
        event.shiftKey ||
        event.key.toLowerCase() !== "x" ||
        editingText ||
        !photo
      ) {
        return;
      }
      event.preventDefault();
      if (busy || event.repeat) return;
      if (photoRemovalConfirmationId === photo.id) {
        void removePhotoFromLibrary(photo);
      } else {
        requestPhotoRemoval(photo);
      }
    }

    window.addEventListener("keydown", handlePhotoRemovalShortcut);
    return () => window.removeEventListener("keydown", handlePhotoRemovalShortcut);
  }, [
    selectedPhoto,
    photoRemovalConfirmationId,
    skipPhotoRemovalConfirmation,
    busy,
  ]);

  async function toggleWorkers() {
    setBusy(true);
    try {
      setWorkers(
        await api<WorkerState>(workers.paused ? "/workers/resume" : "/workers/pause", {
          method: "POST",
        }),
      );
      await refresh(false);
      setNotice("");
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not update worker state.");
    } finally {
      setBusy(false);
    }
  }

  async function clearQueue(
    queueName: WorkerQueueInventory["queues"][number]["queue"],
  ) {
    const queue = queueInventory.queues.find(
      (item) => item.queue === queueName,
    );
    if (!queue || queue.pending === 0 || !queueInventory.clear_ready) return;
    if (!window.confirm(
      `Clear ${queue.pending.toLocaleString()} queued task(s) from ${queue.label}? ` +
      "Completed work and originals will be preserved. Affected unfinished work will need recovery or retry.",
    )) {
      return;
    }

    setBusy(true);
    try {
      const result = await api<WorkerQueueClearResult>("/queues/clear", {
        method: "POST",
        body: JSON.stringify({ queue: queueName }),
      });
      await refresh(false);
      setNotice(
        `Cleared ${result.purged_messages.toLocaleString()} queued message(s); ` +
        `${result.interrupted_scans.toLocaleString()} scan(s) were interrupted, ` +
        `${result.failed_items.toLocaleString()} file/match task(s) and ` +
        `${result.failed_photo_jobs.toLocaleString()} photo job(s) need recovery or retry.`,
      );
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not clear the selected queue.");
    } finally {
      setBusy(false);
    }
  }

  async function changeQueueCapacity(
    queueName: WorkerQueueInventory["queues"][number]["queue"],
    capacity: number,
  ) {
    setResizingQueue(queueName);
    try {
      const inventory = await api<WorkerQueueInventory>("/queues/capacity", {
        method: "PUT",
        body: JSON.stringify({ queue: queueName, capacity }),
      });
      setQueueInventory(inventory);
      const queue = inventory.queues.find((item) => item.queue === queueName);
      setNotice(
        queue?.capacity_status === "draining"
          ? `${queue.label} will shrink to ${queue.configured_capacity} slots as active tasks finish.`
          : queue?.capacity_status === "adjusting"
            ? `${queue?.label ?? "Queue"} capacity is updating to ${queue?.configured_capacity ?? capacity} slots.`
            : "",
      );
    } catch (error) {
      setNotice(error instanceof Error ? error.message : "Could not update queue capacity.");
    } finally {
      setResizingQueue(null);
    }
  }

  const currentFolderScan = scans.find(
    (scan) => scan.scope_path === (sourceFolder || null),
  );
  const onlineWorkers = sortWorkersByQueueOrder(
    workers.workers.filter((worker) => worker.online),
  );
  const visibleSourceFolders = sourceInventory
    ? filterSourceFolders(sourceInventory.folders, sourceStatusFilters)
    : [];
  const sourceStatusFiltersActive = sourceFolderMetricDefinitions.some(
    ({ key }) => sourceStatusFilters[key] !== "all",
  );
  const sourceCountsRefreshing = Boolean(
    sourceInventory &&
    !sourceInventory.scan_active &&
    !sourceInventory.refresh_error &&
    (sourceInventory.refresh_pending || sourceInventory.counts_stale),
  );

  return (
    <main className={`shell ${activeView === "source" ? "source-shell" : ""}`}>
      <header className="topbar">
        <a className="brand" href="/" aria-label="Photo Master home">
          <span className="brand-mark">P</span>
          <span>Photo Master</span>
        </a>
        <div className="topbar-controls">
          <nav className="page-navigation" aria-label="Main navigation">
            <button
              className={`button quiet view-tab ${activeView === "library" ? "active" : ""}`}
              onClick={() => {
                setActiveView("library");
                setExclusionsOpen(false);
              }}
            >
              Library
            </button>
            <button
              className={`button quiet view-tab ${activeView === "source" ? "active" : ""}`}
              onClick={() => {
                setSourceFolder("");
                setSourceOffset(0);
                setActiveView("source");
                setExclusionsOpen(false);
              }}
            >
              Source
            </button>
            <button
              className={`button quiet view-tab ${activeView === "inbox" ? "active" : ""}`}
              onClick={() => {
                setActiveView("inbox");
                setExclusionsOpen(false);
              }}
            >
              Inbox
              {inbox.scan?.total_items ? (
                <span className="nav-count">{inbox.scan.total_items}</span>
              ) : null}
            </button>
            <button
              className={`button quiet view-tab ${activeView === "activity" ? "active" : ""}`}
              onClick={() => {
                setActiveView("activity");
                setExclusionsOpen(false);
                setMoreMenuOpen(false);
              }}
            >
              Activity
            </button>
            <div className="more-navigation" ref={moreMenuRef}>
              <button
                className={`button quiet view-tab more-menu-toggle ${moreNavigationActive ? "active" : ""}`}
                type="button"
                aria-label="More navigation"
                aria-haspopup="true"
                aria-expanded={moreMenuOpen}
                aria-controls={moreMenuOpen ? "more-navigation-menu" : undefined}
                onClick={() => setMoreMenuOpen((open) => !open)}
              >
                <svg viewBox="0 0 24 24" aria-hidden="true">
                  <circle cx="12" cy="5" r="1.7" />
                  <circle cx="12" cy="12" r="1.7" />
                  <circle cx="12" cy="19" r="1.7" />
                </svg>
              </button>
              {moreMenuOpen && (
                <div
                  className="more-menu-popover"
                  id="more-navigation-menu"
                  aria-label="More navigation"
                >
                  <button
                    className={`button quiet more-menu-item ${activeView === "trash" ? "active" : ""}`}
                    type="button"
                    onClick={() => {
                      setActiveView("trash");
                      setExclusionsOpen(false);
                      setMoreMenuOpen(false);
                      void refresh(false, true);
                    }}
                  >
                    Trash
                    {trashTotal ? <span className="nav-count">{trashTotal}</span> : null}
                  </button>
                  <button
                    className={`button quiet more-menu-item ${activeView === "report" ? "active" : ""}`}
                    type="button"
                    onClick={() => {
                      setActiveView("report");
                      setExclusionsOpen(false);
                      setMoreMenuOpen(false);
                    }}
                  >
                    Report
                  </button>
                  <button
                    className={`button quiet more-menu-item ${activeView === "preview-issues" ? "active" : ""}`}
                    type="button"
                    onClick={() => {
                      setActiveView("preview-issues");
                      setExclusionsOpen(false);
                      setMoreMenuOpen(false);
                    }}
                  >
                    Preview issues
                    {previewIssues?.total ? (
                      <span className="nav-count">{previewIssues.total}</span>
                    ) : null}
                  </button>
                  <button
                    className={`button quiet more-menu-item ${exclusionsOpen ? "active" : ""}`}
                    type="button"
                    onClick={() => {
                      if (!exclusionsOpen) setExclusionDraft(exclusionPatterns.join("\n"));
                      if (activeView === "sync") setActiveView("library");
                      setExclusionsOpen(!exclusionsOpen);
                      setMoreMenuOpen(false);
                    }}
                  >
                    Exclusions
                    {exclusionPatterns.length ? (
                      <span className="nav-count">{exclusionPatterns.length}</span>
                    ) : null}
                  </button>
                  {syncPeers.length > 0 && (
                    <button
                      className={`button quiet more-menu-item ${activeView === "sync" ? "active" : ""}`}
                      type="button"
                      onClick={() => {
                        setActiveView("sync");
                        setExclusionsOpen(false);
                        setMoreMenuOpen(false);
                      }}
                    >
                      Sync
                    </button>
                  )}
                </div>
              )}
            </div>
          </nav>
          <button
            className={`button worker-toggle ${workers.paused ? "paused" : ""}`}
            onClick={toggleWorkers}
            disabled={busy}
            aria-label={
              workers.paused
                ? "Workers paused. Resume processing."
                : "Processing enabled. Pause workers."
            }
          >
            <span className="worker-toggle-state">
              <span className="status-dot" />
              {workers.paused ? "Paused" : "Processing enabled"}
            </span>
            <span className="worker-toggle-action">
              {workers.paused ? "Resume" : "Pause"}
            </span>
          </button>
          <div className="notification-center">
            <button
              className={`button quiet notification-toggle ${notificationsOpen ? "active" : ""}`}
              type="button"
              aria-label={
                unreadNotifications
                  ? `Notifications, ${unreadNotifications} unread`
                  : "Notifications"
              }
              aria-expanded={notificationsOpen}
              aria-controls="notification-panel"
              onClick={() => {
                const willOpen = !notificationsOpen;
                if (willOpen) {
                  setNotifications((current) => markNotificationsRead(current));
                }
                setNotificationsOpen(willOpen);
              }}
            >
              <svg viewBox="0 0 24 24" aria-hidden="true">
                <path d="M18 9a6 6 0 0 0-12 0c0 7-3 7-3 9h18c0-2-3-2-3-9" />
                <path d="M10 21h4" />
              </svg>
              {unreadNotifications > 0 && (
                <span className="notification-count">
                  {unreadNotifications > 99 ? "99+" : unreadNotifications}
                </span>
              )}
            </button>
            {notificationsOpen && (
              <section
                className="notification-panel"
                id="notification-panel"
                aria-label="Notifications"
              >
                <div className="notification-panel-header">
                  <div>
                    <h2>Notifications</h2>
                    <span>
                      {notifications.length
                        ? `${notifications.length} recent · this session only`
                        : "No notifications"}
                    </span>
                  </div>
                  <button
                    className="text-button"
                    type="button"
                    disabled={notifications.length === 0}
                    onClick={() => setNotifications([])}
                  >
                    Clear all
                  </button>
                </div>
                {notifications.length === 0 ? (
                  <p className="notification-empty">Updates and errors will appear here.</p>
                ) : (
                  <ol className="notification-list">
                    {notifications.map((notification) => (
                      <li
                        className={`notification-item ${notification.kind}${notification.read ? " read" : ""}`}
                        key={notification.id}
                      >
                        <div className="notification-message">
                          <span className="notification-kind">
                            {notification.kind}
                          </span>
                          {!notification.read && (
                            <span className="notification-unread">New</span>
                          )}
                        </div>
                        <p>{notification.message}</p>
                        <time dateTime={new Date(notification.created_at).toISOString()}>
                          {new Date(notification.created_at).toLocaleString()}
                        </time>
                        {notification.details.length > 0 && (
                          <details className="notification-details">
                            <summary>
                              Details ({notification.details.length.toLocaleString()})
                            </summary>
                            <ul>
                              {notification.details.map((detail, index) => (
                                <li key={`${notification.id}:${index}`}>{detail}</li>
                              ))}
                            </ul>
                          </details>
                        )}
                      </li>
                    ))}
                  </ol>
                )}
              </section>
            )}
          </div>
        </div>
      </header>

      {activeView !== "library" && <section className="intro">
        <div>
          <p className="eyebrow">
            {activeView === "inbox"
              ? "INCOMING PHOTO REVIEW"
              : activeView === "trash"
                ? "REVIEWED INBOX FILES"
                : activeView === "source"
                  ? "LIBRARY SOURCE"
                  : activeView === "activity"
                    ? "PROCESSING ACTIVITY"
                    : activeView === "preview-issues"
                      ? "PREVIEW STATUS"
                      : activeView === "sync"
                        ? "LIBRARY SYNC"
                        : "LIBRARY INSIGHTS"}
          </p>
          <h1>
            {activeView === "inbox"
              ? "Review before sorting."
              : activeView === "trash"
                ? "Files you set aside."
                : activeView === "source"
                  ? "Inspect what’s on disk."
                  : activeView === "activity"
                    ? "See what’s happening."
                    : activeView === "preview-issues"
                      ? "Fix missing previews."
                      : activeView === "sync"
                        ? "Sync your catalogs."
                        : "Understand your collection."}
          </h1>
          <p className="subtitle">
            {activeView === "inbox"
              ? "Compare incoming files with originals before deciding what to do."
              : activeView === "trash"
                  ? "Restore an Inbox file to its original path."
                : activeView === "source"
                  ? "Browse the configured source and inspect saved catalog details."
              : activeView === "activity"
                ? "Worker health, queue state, and recent scan and processing activity."
                : activeView === "preview-issues"
                  ? "Review failed or incomplete previews and retry eligible originals."
                  : activeView === "sync"
                    ? "Review changes between installations before applying a manual sync."
                    : "Explore catalog size and metadata at a glance."}
          </p>
        </div>
        {(activeView === "inbox" || activeView === "trash") && (
          <div className="library-stat">
            <strong>
              {activeView === "inbox" ? inbox.scan?.total_items ?? 0 : trashTotal}
            </strong>
            <span>
              {activeView === "inbox" ? "inbox files" : "files in trash"}
            </span>
          </div>
        )}
      </section>}

      {exclusionsOpen && (
        <section className="exclusions-panel" aria-label="Shared scan exclusions">
          <div>
            <h2>Shared scan exclusions</h2>
            <p>
              Applied to both library and inbox scans started after saving. Patterns match
              paths relative to each folder; patterns without a slash match path components
              at any depth. Matching directories and their contents are skipped.
            </p>
            <p className="exclusion-examples">
              Examples: <code>*.tmp</code>, <code>**/.DS_Store</code>, <code>exports/</code>
            </p>
          </div>
          <form onSubmit={saveExclusions}>
            <label className="field-label" htmlFor="exclusion-patterns">
              One wildcard pattern per line
            </label>
            <textarea
              id="exclusion-patterns"
              className="exclusion-input"
              value={exclusionDraft}
              onChange={(event) => setExclusionDraft(event.target.value)}
              placeholder={"*.tmp\n**/.DS_Store\nexports/"}
              rows={5}
            />
            <div className="exclusion-actions">
              <span>Supports * and ? wildcards; blank lines and lines starting with # are ignored.</span>
              <button className="button primary" type="submit" disabled={savingExclusions}>
                {savingExclusions ? "Saving…" : "Save patterns"}
              </button>
            </div>
          </form>
        </section>
      )}

      {activeView === "sync" && (
        <section className="sync-panel" aria-label="Synchronize Library catalogs">
          <div className="sync-description">
            <h2>Synchronize Library catalogs</h2>
            <p>
              Peers and their credentials are configured on the server. Sync previews
              metadata, fingerprints, unsupported-file inventory, and catalog removals;
              Inbox, Trash, scans, and worker queues stay local.
            </p>
            <p>
              Sync never copies originals. New catalog entries need a successful local
              Library scan before their original availability is verified.
            </p>
            <p>
              A pair lock prevents overlapping previews or applies. The lock renews while
              this page is active and expires if a session is abandoned.
            </p>
          </div>
          {!syncControlAvailable && (
            <p className="sync-error" role="alert">
              Sync controls are disabled. Configure <code>SYNC_CONTROL_TOKEN</code> on
              this installation.
            </p>
          )}
          <div className="sync-form">
            <label className="field-label" htmlFor="sync-control-token">
              Local sync controls token
            </label>
            <input
              id="sync-control-token"
              className="text-input"
              type="password"
              autoComplete="off"
              value={syncControlToken}
              onChange={(event) => {
                setSyncControlToken(event.target.value);
                setSyncError(null);
              }}
              aria-describedby="sync-control-token-help"
            />
            <span id="sync-control-token-help">
              This token is held in memory for this tab only; peer credentials never enter
              the browser.
            </span>
            {syncPeers.length > 1 && (
              <>
                <label className="field-label" htmlFor="sync-peer">
                  Configured peer
                </label>
                <select
                  id="sync-peer"
                  className="text-input"
                  value={syncPeerId}
                  onChange={(event) => {
                    setSyncPeerId(event.target.value);
                    setSyncPreview(null);
                    setSyncConflictPage(null);
                    setSyncPeerStatus(null);
                  }}
                >
                  {syncPeers.map((peer) => (
                    <option value={peer.id} key={peer.id}>
                      {peer.name}
                    </option>
                  ))}
                </select>
              </>
            )}
            <div className="sync-actions">
              <span>
                {selectedSyncPeer
                  ? `${selectedSyncPeer.name} · ${selectedSyncPeer.origin}`
                  : "No peer selected"}
              </span>
              <button
                className="button quiet"
                type="button"
                disabled={syncStatusLoading || !syncControlToken || !syncPeerId}
                onClick={() => void loadSyncPeerStatus(syncPeerId)}
              >
                {syncStatusLoading ? "Checking…" : "Refresh status"}
              </button>
              <button
                className="button primary"
                type="button"
                disabled={
                  syncBusy ||
                  !syncControlToken ||
                  syncPeerStatus?.status !== "online" ||
                  !syncPeerStatus.trusted_node_id ||
                  Boolean(
                    syncPeerStatus.active_lease?.session_id &&
                      syncPeerStatus.active_lease.session_id !== syncPreview?.id,
                  )
                }
                onClick={() => void previewCatalogSync()}
              >
                {syncBusy
                  ? "Processing batches…"
                  : syncPreview &&
                      ["seeding", "discovering", "conflicts"].includes(syncPreview.state)
                    ? "Resume preview"
                    : "Preview sync"}
              </button>
            </div>
            {syncPeerStatus && (
              <div className="sync-peer-status" role="status">
                <p>
                  Peer status: <strong>{syncPeerStatus.status.replaceAll("_", " ")}</strong>
                  {" · "}Checked {new Date(syncPeerStatus.last_checked_at).toLocaleString()}
                </p>
                {syncPeerStatus.error && (
                  <p className="sync-error">{syncPeerStatus.error}</p>
                )}
                {syncPeerStatus.status === "trust_required" ||
                syncPeerStatus.status === "identity_changed" ? (
                  <div className="sync-actions">
                    <span>
                      Peer installation ID: {syncPeerStatus.remote_node_id ?? "unknown"}
                    </span>
                    <button
                      className="button primary"
                      type="button"
                      disabled={syncBusy || !syncPeerStatus.remote_node_id}
                      onClick={() => void trustSyncPeer()}
                    >
                      {syncPeerStatus.status === "identity_changed"
                        ? "Confirm new peer identity"
                        : "Trust peer"}
                    </button>
                  </div>
                ) : null}
                {syncPeerStatus.active_lease?.session_id &&
                  !syncPeerStatus.active_session && (
                    <p>
                      The peer pair is currently locked by another sync session until{" "}
                      {syncPeerStatus.active_lease.lease_until
                        ? new Date(
                            syncPeerStatus.active_lease.lease_until,
                          ).toLocaleTimeString()
                        : "the lease expires"}
                      .
                    </p>
                  )}
                {syncPeerStatus.active_lease?.error && (
                  <p className="sync-error">{syncPeerStatus.active_lease.error}</p>
                )}
                {syncPeerStatus.latest_completed && (
                  <p>
                    Latest completed sync:{" "}
                    {syncPeerStatus.latest_completed_at
                      ? new Date(
                          syncPeerStatus.latest_completed_at,
                        ).toLocaleString()
                      : "completion time unavailable"}
                    {" · "}
                    {syncPeerStatus.latest_completed.incoming_changes.toLocaleString()}{" "}
                    incoming and{" "}
                    {syncPeerStatus.latest_completed.outgoing_changes.toLocaleString()}{" "}
                    outgoing changes.
                  </p>
                )}
              </div>
            )}
            {syncError && <p className="sync-error" role="alert">{syncError}</p>}
          </div>
          {syncPreview && (
            <div className="sync-preview">
              <h3>
                {syncPreview.state === "ready"
                  ? "Review changes before applying"
                  : syncPreview.state.startsWith("applying_")
                    ? "Applying catalog sync"
                    : "Preparing catalog sync"}
              </h3>
              <p>
                {syncPreview.incoming_changes.toLocaleString()} changes from the peer;
                {" "}{syncPreview.outgoing_changes.toLocaleString()} changes to send.
                {" "}{syncPreview.incoming_photos.toLocaleString()} photo records,
                {" "}{syncPreview.incoming_fingerprints.toLocaleString()} fingerprints,
                {" "}{syncPreview.incoming_unsupported_files.toLocaleString()} unsupported
                files, and {syncPreview.incoming_deletions.toLocaleString()} removals are
                included.
              </p>
              {syncPreview.state !== "ready" && (
                <p role="status" aria-live="polite">
                  {syncPreview.state.startsWith("applying_")
                    ? `Applying ${syncPreview.phase} in batches (${syncPreview.processed.toLocaleString()} of ${syncPreview.total.toLocaleString()}).`
                    : `Preview ${syncPreview.phase} in batches (${syncPreview.processed.toLocaleString()} of ${syncPreview.total.toLocaleString()}).`}
                  {" "}You can leave this page and resume by previewing the same peer again.
                </p>
              )}
              {syncPreview.state === "ready" && syncPreview.conflicts_count > 0 ? (
                <div className="sync-conflicts">
                  <h4>
                    Conflicts need your choice ({syncConflictPage?.resolved_count ?? 0}
                    {" "}of {syncPreview.conflicts_count.toLocaleString()} saved)
                  </h4>
                  {syncConflictPage?.conflicts.map((conflict) => (
                    <fieldset className="sync-conflict" key={conflict.entity_key}>
                      <legend>{conflict.relative_path} ({conflict.entity_type})</legend>
                      <label>
                        <input
                          type="radio"
                          name={`sync-${conflict.entity_key}`}
                          checked={syncResolutions[conflict.entity_key] === "local"}
                          onChange={() =>
                            setSyncResolutions((current) => ({
                              ...current,
                              [conflict.entity_key]: "local",
                            }))
                          }
                        />
                        Keep this installation
                        {conflict.local_sha256 ? ` (${conflict.local_sha256.slice(0, 12)})` : ""}
                      </label>
                      <label>
                        <input
                          type="radio"
                          name={`sync-${conflict.entity_key}`}
                          checked={syncResolutions[conflict.entity_key] === "remote"}
                          onChange={() =>
                            setSyncResolutions((current) => ({
                              ...current,
                              [conflict.entity_key]: "remote",
                            }))
                          }
                        />
                        Use peer version
                        {conflict.remote_sha256 ? ` (${conflict.remote_sha256.slice(0, 12)})` : ""}
                      </label>
                    </fieldset>
                  ))}
                  {syncConflictPage && (
                    <div className="sync-actions">
                      <button
                        className="button quiet"
                        type="button"
                        disabled={
                          syncBusy ||
                          syncConflictPage.conflicts.length === 0 ||
                          syncConflictPage.conflicts.some(
                            (conflict) => !syncResolutions[conflict.entity_key],
                          ) ||
                          syncConflictPage.conflicts.every(
                            (conflict) =>
                              conflict.resolution ===
                              syncResolutions[conflict.entity_key],
                          )
                        }
                        onClick={() => void saveSyncConflictChoices()}
                      >
                        Save choices
                      </button>
                      <span>
                        Conflict page {syncConflictCursors.length} of{" "}
                        {Math.max(
                          1,
                          Math.ceil(syncPreview.conflicts_count / 50),
                        )}
                      </span>
                      <button
                        className="button quiet"
                        type="button"
                        disabled={
                          syncBusy ||
                          syncConflictCursors.length <= 1 ||
                          syncConflictPage.conflicts.some(
                            (conflict) =>
                              conflict.resolution !==
                              syncResolutions[conflict.entity_key],
                          )
                        }
                        onClick={() => void moveSyncConflictPage("previous")}
                      >
                        Previous
                      </button>
                      <button
                        className="button quiet"
                        type="button"
                        disabled={
                          syncBusy ||
                          syncConflictPage.next_cursor === null ||
                          syncConflictPage.conflicts.some(
                            (conflict) =>
                              conflict.resolution !==
                              syncResolutions[conflict.entity_key],
                          )
                        }
                        onClick={() => void moveSyncConflictPage("next")}
                      >
                        Next
                      </button>
                    </div>
                  )}
                </div>
              ) : syncPreview.state === "ready" ? (
                <p>No conflicting edits were found.</p>
              ) : null}
              {(syncPreview.state === "ready" ||
                syncPreview.state.startsWith("applying_")) && (
                <div className="sync-actions">
                  <span>
                    {syncPreview.state === "ready"
                      ? "Applying sync is a separate, confirmed action."
                      : "The confirmed sync can be resumed in bounded batches."}
                  </span>
                  <button
                    className="button primary"
                    type="button"
                    disabled={
                      syncBusy ||
                      (syncPreview.state === "ready" &&
                        syncConflictPage?.resolved_count !==
                          syncPreview.conflicts_count)
                    }
                    onClick={() => void applyCatalogSync()}
                  >
                    {syncBusy
                      ? "Applying batches…"
                      : syncPreview.state === "ready"
                        ? "Confirm and apply"
                        : "Confirm and resume apply"}
                  </button>
                </div>
              )}
              {!syncPreview.state.startsWith("applying_") && (
                <div className="sync-actions">
                  <span>Cancel releases the peer lock without applying changes.</span>
                  <button
                    className="button quiet"
                    type="button"
                    disabled={syncBusy}
                    onClick={() => void cancelCatalogSync()}
                  >
                    Cancel sync
                  </button>
                </div>
              )}
            </div>
          )}
        </section>
      )}

      {activeView === "sync" ? null : activeView === "activity" ? (
        <section className="catalog-page activity-page">
          <div className="catalog-header">
            <div>
              <h2>Activity & workers</h2>
              <p>Worker heartbeats, active work, queues, and recent scan and processing activity.</p>
            </div>
            <div className="activity-header-actions">
              <button
                className="button quiet"
                type="button"
                disabled={
                  recoveringPhotoJobs ||
                  recoveringSelectedJobs ||
                  workers.orphaned_processing_jobs === 0
                }
                aria-busy={recoveringPhotoJobs || recoveringSelectedJobs}
                onClick={() => void recoverProcessingJobs()}
              >
                {recoveringPhotoJobs ? "Recovering…" : "Recover all orphaned jobs"}
                {workers.orphaned_processing_jobs > 0 &&
                  ` (${workers.orphaned_processing_jobs.toLocaleString()})`}
              </button>
              <button className="button quiet" onClick={toggleWorkers} disabled={busy}>
                {workers.paused ? "Resume workers" : "Pause workers"}
              </button>
            </div>
          </div>
          <section className="activity-card activity-queue-card">
            <div className="queue-status-heading">
              <h3>Queue status</h3>
              <span>
                {queueInventory.queues.reduce(
                  (total, queue) => total + queue.configured_capacity,
                  0,
                )}{" "}
                / 10 configured slots
              </span>
            </div>
            <div className="queue-status-grid">
              {queueInventory.queues.map((queue) => {
                const canClear = queue.pending > 0 && queueInventory.clear_ready;
                const canAdjustCapacity =
                  queue.queue !== "traversal" &&
                  queue.capacity_status !== "unavailable" &&
                  queue.capacity_status !== "error";
                const queueStatus = queue.pending === 0
                  ? "Queue empty"
                  : canClear
                    ? "Ready to clear"
                    : !queueInventory.paused
                      ? "Workers running"
                      : queueInventory.active_or_reserved_tasks > 0
                        ? "Waiting for active tasks"
                        : "Queue empty";
                return (
                  <article
                    className="queue-status-card"
                    key={queue.queue}
                    aria-label={`${queue.label}: ${queue.pending.toLocaleString()} queued, ${queueStatus}`}
                  >
                    <div className="queue-status-info">
                      <strong>{queue.label}</strong>
                      <span className={canClear ? "queue-ready" : ""}>
                        {canClear ? "Ready to clear" : queueStatus}
                      </span>
                    </div>
                    <p className="queue-status-count">
                      <strong>{queue.pending.toLocaleString()}</strong>
                      <span>queued</span>
                    </p>
                    <div className="queue-capacity-control">
                      <span>
                        Capacity:{" "}
                        {queue.current_capacity === null
                          ? "unavailable"
                          : `${queue.current_capacity} current`}
                        {" · "}{queue.configured_capacity} configured
                      </span>
                      {queue.queue !== "traversal" && (
                        <div className="queue-capacity-actions">
                          <button
                            className="button quiet"
                            type="button"
                            aria-label={`Decrease ${queue.label} capacity`}
                            disabled={
                              !canAdjustCapacity ||
                              resizingQueue !== null ||
                              queue.configured_capacity <= queue.minimum_capacity
                            }
                            onClick={() => void changeQueueCapacity(
                              queue.queue,
                              queue.configured_capacity - 1,
                            )}
                          >
                            −
                          </button>
                          <button
                            className="button quiet"
                            type="button"
                            aria-label={`Increase ${queue.label} capacity`}
                            disabled={
                              !canAdjustCapacity ||
                              resizingQueue !== null ||
                              queue.configured_capacity >= queue.maximum_capacity
                            }
                            onClick={() => void changeQueueCapacity(
                              queue.queue,
                              queue.configured_capacity + 1,
                            )}
                          >
                            +
                          </button>
                        </div>
                      )}
                    </div>
                    {queue.capacity_status !== "ready" && (
                      <p className={`queue-capacity-status ${queue.capacity_status}`}>
                        {queue.capacity_error ??
                          (queue.capacity_status === "draining"
                            ? "Waiting for active tasks to finish before reducing slots."
                            : queue.capacity_status === "unavailable"
                              ? "Queue worker unavailable."
                              : queue.capacity_status === "error"
                                ? "Worker could not apply the capacity."
                                : "Applying configured capacity.")}
                      </p>
                    )}
                    {canClear ? (
                      <button
                        className="button quiet"
                        type="button"
                        disabled={busy}
                        onClick={() => void clearQueue(queue.queue)}
                      >
                        Clear
                      </button>
                    ) : queue.pending === 0 ? (
                      <p className="queue-status-note">No queued tasks to clear.</p>
                    ) : !queueInventory.paused ? (
                      <p className="queue-status-note">Pause workers to enable clearing.</p>
                    ) : queueInventory.active_or_reserved_tasks > 0 ? (
                      <p className="queue-status-note">
                        Waiting for {queueInventory.active_or_reserved_tasks.toLocaleString()} active/reserved.
                      </p>
                    ) : (
                      <p className="queue-status-note">No queued tasks to clear.</p>
                    )}
                  </article>
                );
              })}
            </div>
          </section>
          <section className="activity-card activity-workers-panel">
            <h3 className="section-title">Worker status monitor</h3>
            {onlineWorkers.length === 0 ? (
              <p className="muted-panel">No workers are currently online.</p>
            ) : (
              <div className="worker-grid">
              {onlineWorkers.map((worker) => (
                <article className="worker-card" key={worker.name}>
                  <div className="worker-card-heading">
                    <span className={`status-dot ${worker.online ? "" : "offline"}`} />
                    <strong>{worker.name}</strong>
                    <span className="worker-queue">{worker.queue}</span>
                    <span className={worker.online ? "worker-online" : "worker-offline"}>
                      {worker.online ? (workers.paused ? "Pause requested" : "Online") : "Offline"}
                    </span>
                  </div>
                  <p>
                    Last heartbeat {formatElapsed(worker.heartbeat_at)} ago ·{" "}
                    {new Date(worker.heartbeat_at).toLocaleTimeString()}
                  </p>
                  {worker.active_tasks.length > 0 ? (
                    worker.active_tasks.map((task) => (
                      <div className="worker-task" key={task.task_id}>
                        <p className={worker.online ? "worker-activity-label" : "worker-stale-label"}>
                          {worker.online ? "Active task" : "Last known task"}: {task.task_name}
                        </p>
                        {task.active_stage && <p>Stage: {task.active_stage}</p>}
                        {task.active_started_at && (
                          <p>Running for {formatElapsed(task.active_started_at)}</p>
                        )}
                        {task.active_scan_status && (
                          <p>
                            Library scan: {task.active_scan_status.replaceAll("_", " ")}
                            {task.active_scan_jobs_total
                              ? ` · ${task.active_scan_jobs_finished ?? 0}/${task.active_scan_jobs_total} photo jobs finished`
                              : task.active_library_files_discovered
                                ? " · no new photo jobs queued"
                                : " · discovering photos"}
                          </p>
                        )}
                        {(task.active_library_files_discovered !== null ||
                          task.active_library_jobs_queued !== null) && (
                          <p>
                            Library photos discovered: {task.active_library_files_discovered ?? 0}
                            {" · "}photo jobs queued: {task.active_library_jobs_queued ?? 0}
                          </p>
                        )}
                        {task.active_inbox_catalog_photos_total !== null && (
                          <p>
                            Catalog fingerprints checked:{" "}
                            {task.active_inbox_catalog_photos_checked ?? 0}/
                            {task.active_inbox_catalog_photos_total}
                          </p>
                        )}
                        {task.active_inbox_visual_candidates_total !== null && (
                          <p>
                            Library visual candidates scored:{" "}
                            {task.active_inbox_visual_candidates_checked ?? 0}/
                            {task.active_inbox_visual_candidates_total}
                          </p>
                        )}
                        {task.active_inbox_items_checked !== null && (
                          <p>
                            Inbox images checked: {task.active_inbox_items_checked}
                            {" · "}exact: {task.active_inbox_exact_matches ?? 0}
                            {" · "}possible: {task.active_inbox_possible_matches ?? 0}
                            {" · "}unmatched: {task.active_inbox_unmatched ?? 0}
                            {" · "}damaged: {task.active_inbox_damaged ?? 0}
                          </p>
                        )}
                        {task.active_photo_path && (
                          <p>Current file: <code>{task.active_photo_path}</code></p>
                        )}
                        {!worker.online && (
                          <p className="worker-stale-label">
                            This activity may be stale; no heartbeat has arrived recently.
                          </p>
                        )}
                      </div>
                    ))
                  ) : (
                    <p>{workers.paused ? "No active photo task; pause requested." : "No active task."}</p>
                  )}
                </article>
              ))}
              </div>
            )}
          </section>
          <section className="activity-card activity-orphaned-panel">
            <div className="orphaned-jobs-heading">
              <div>
                <h3>Orphaned processing jobs</h3>
                <p>
                  Database: {workers.pending_jobs.toLocaleString()} queued ·{" "}
                  {workers.processing_jobs.toLocaleString()} marked processing ·{" "}
                  {workers.live_processing_jobs.toLocaleString()} associated with active/reserved
                  photo tasks · {workers.orphaned_processing_jobs.toLocaleString()} orphaned.
                </p>
              </div>
              <div className="orphaned-jobs-actions">
                <button
                  className="button quiet"
                  type="button"
                  disabled={loadingOrphanedJobs}
                  onClick={() => setOrphanedJobsRefreshKey((current) => current + 1)}
                >
                  {loadingOrphanedJobs ? "Refreshing…" : "Refresh list"}
                </button>
                <button
                  className="button quiet"
                  type="button"
                  disabled={
                    selectedOrphanedJobIds.size === 0 ||
                    recoveringSelectedJobs ||
                    recoveringPhotoJobs
                  }
                  aria-busy={recoveringSelectedJobs}
                  onClick={() => void recoverSelectedProcessingJobs()}
                >
                  {recoveringSelectedJobs
                    ? "Recovering selected…"
                    : `Recover selected (${selectedOrphanedJobIds.size})`}
                </button>
                {selectedOrphanedJobIds.size > 0 && (
                  <button
                    className="button quiet"
                    type="button"
                    disabled={recoveringSelectedJobs}
                    onClick={() => setSelectedOrphanedJobIds(new Set())}
                  >
                    Clear selection
                  </button>
                )}
              </div>
            </div>
            <form
              className="orphaned-job-filters"
              onSubmit={(event: FormEvent<HTMLFormElement>) => {
                event.preventDefault();
                setOrphanedJobFilters({
                  folder: orphanedJobFilterDraft.folder.trim(),
                  scanScope: orphanedJobFilterDraft.scanScope.trim(),
                });
                setOrphanedJobsOffset(0);
                setSelectedOrphanedJobIds(new Set());
              }}
            >
              <label>
                Top-level folder
                <input
                  value={orphanedJobFilterDraft.folder}
                  onChange={(event) => setOrphanedJobFilterDraft((current) => ({
                    ...current,
                    folder: event.target.value,
                  }))}
                  placeholder="e.g. archive"
                />
              </label>
              <label>
                Scan scope or ID
                <input
                  value={orphanedJobFilterDraft.scanScope}
                  onChange={(event) => setOrphanedJobFilterDraft((current) => ({
                    ...current,
                    scanScope: event.target.value,
                  }))}
                  placeholder="e.g. 2020/Album"
                />
              </label>
              <button className="button quiet" type="submit">
                Apply filters
              </button>
              <button
                className="button quiet"
                type="button"
                onClick={() => {
                  const emptyFilters = { folder: "", scanScope: "" };
                  setOrphanedJobFilterDraft(emptyFilters);
                  setOrphanedJobFilters(emptyFilters);
                  setOrphanedJobsOffset(0);
                  setSelectedOrphanedJobIds(new Set());
                }}
              >
                Clear filters
              </button>
            </form>
            <p>
              Select up to {MAX_SELECTED_ORPHANED_JOBS} jobs per recovery. Selection persists
              across pages; changing filters clears it.
            </p>
            {orphanedJobsError && (
              <p className="scan-activity-error" role="alert">{orphanedJobsError}</p>
            )}
            {orphanedJobsPage && orphanedJobsPage.items.length > 0 ? (
              <>
                <div className="job-list orphaned-job-list">
                  {orphanedJobsPage.items.map((job) => {
                    const selected = selectedOrphanedJobIds.has(job.id);
                    return (
                      <article className="job-row orphaned-job-row" key={job.id}>
                        <div className="orphaned-job-row-heading">
                          <label>
                            <input
                              type="checkbox"
                              checked={selected}
                              disabled={
                                recoveringSelectedJobs ||
                                (!selected &&
                                  selectedOrphanedJobIds.size >=
                                    MAX_SELECTED_ORPHANED_JOBS)
                              }
                              aria-label={`Select orphaned job for ${job.file_path}`}
                              onChange={(event) => setSelectedOrphanedJobIds((current) => {
                                const next = new Set(current);
                                if (event.target.checked) next.add(job.id);
                                else next.delete(job.id);
                                return next;
                              })}
                            />
                            <span>Orphaned · processing</span>
                          </label>
                          <time title={new Date(job.created_at).toLocaleString()}>
                            {formatElapsed(job.created_at)} old
                          </time>
                        </div>
                        <p>
                          Folder: {job.folder ?? "root"} · Scan: {job.scan_scope_path || "root"}
                          {" · "}{job.scan_status.replaceAll("_", " ")} · ID: {job.scan_id}
                        </p>
                        <code>{job.file_path}</code>
                        {job.error && <p className="scan-activity-error">Job: {job.error}</p>}
                        {job.scan_error && <p className="scan-activity-error">Scan: {job.scan_error}</p>}
                      </article>
                    );
                  })}
                </div>
                <div className="orphaned-job-pagination">
                  <button
                    className="button quiet"
                    type="button"
                    disabled={loadingOrphanedJobs || orphanedJobsOffset === 0}
                    onClick={() => setOrphanedJobsOffset((offset) =>
                      Math.max(offset - ORPHANED_JOBS_PAGE_SIZE, 0),
                    )}
                  >
                    Previous
                  </button>
                  <span>
                    Showing {orphanedJobsOffset + 1}–
                    {Math.min(
                      orphanedJobsOffset + orphanedJobsPage.items.length,
                      orphanedJobsPage.total,
                    )} of {orphanedJobsPage.total.toLocaleString()}
                  </span>
                  <button
                    className="button quiet"
                    type="button"
                    disabled={
                      loadingOrphanedJobs ||
                      orphanedJobsOffset + ORPHANED_JOBS_PAGE_SIZE >=
                        orphanedJobsPage.total
                    }
                    onClick={() => setOrphanedJobsOffset((offset) =>
                      offset + ORPHANED_JOBS_PAGE_SIZE,
                    )}
                  >
                    Next
                  </button>
                </div>
              </>
            ) : (
              <p className="muted-panel">
                {loadingOrphanedJobs
                  ? "Loading orphaned photo jobs…"
                  : orphanedJobsPage?.total
                    ? "No orphaned jobs match these filters."
                    : "No orphaned photo jobs are currently recorded."}
              </p>
            )}
          </section>
          <div className="activity-recent-grid">
            <section className="activity-card activity-compact-panel">
              <h3>Recent scans</h3>
              <p>Library and Inbox scans appear here in the order they were started.</p>
              {recentScans.length === 0 ? (
                <p className="muted-panel">No scans have been recorded yet.</p>
              ) : (
                <div className="scan-activity-list">
                  {recentScans.map((entry) => {
                    if (entry.kind === "library") {
                      const scan = entry.scan;
                      return (
                        <article
                          className={`scan-activity-row ${scan.status === "failed" ? "failed" : ""}`}
                          key={`library-${scan.id}`}
                        >
                          <div className="scan-activity-heading">
                            <strong>Library · {scan.scope_path || "root"}</strong>
                            <span className={`job-status ${scan.status}`}>
                              {scan.status.replaceAll("_", " ")}
                            </span>
                            <time>{new Date(scan.created_at).toLocaleString()}</time>
                          </div>
                          {(scan.status === "queued" || scan.status === "scanning") && (
                            <p>
                              {scan.task_state === "queued"
                                ? "Queued for traversal."
                                : scan.active_stage ?? "Waiting for scan progress."}
                            </p>
                          )}
                          <p>
                            {scan.items_finished.toLocaleString()}/{scan.items_total.toLocaleString()} file items ·{" "}
                            {scan.jobs_finished.toLocaleString()}/{scan.jobs_total.toLocaleString()} photo jobs ·{" "}
                            {scan.discovered_files.toLocaleString()} files discovered
                          </p>
                          {scan.current_path && <code>{scan.current_path}</code>}
                          {scan.warning && <p>{scan.warning}</p>}
                          {scan.status === "confirm_empty" ? (
                            <p className="scan-activity-error">
                              This older empty scan is treated as unavailable; catalog entries were left unchanged.
                            </p>
                          ) : (
                            scan.error && <p className="scan-activity-error">{scan.error}</p>
                          )}
                          {scan.recovery_available && (
                            <button
                              className="button quiet"
                              type="button"
                              disabled={busy}
                              onClick={() => void recoverScan(scan.id)}
                            >
                              Restart interrupted scan
                            </button>
                          )}
                        </article>
                      );
                    }

                    const scan = entry.scan;
                    return (
                      <article
                        className={`scan-activity-row ${scan.status === "failed" ? "failed" : ""}`}
                        key={`inbox-${scan.id}`}
                      >
                        <div className="scan-activity-heading">
                          <strong>Inbox</strong>
                          <span className={`job-status ${scan.status}`}>
                            {scan.status.replaceAll("_", " ")}
                          </span>
                          <time>{new Date(scan.created_at).toLocaleString()}</time>
                        </div>
                        {(scan.status === "queued" || scan.status === "scanning") && (
                          <p>
                            {scan.task_state === "queued"
                              ? "Queued for Inbox traversal."
                              : scan.active_stage ?? "Waiting for scan progress."}
                          </p>
                        )}
                        <p>
                          {scan.catalog_photos_finished.toLocaleString()}/
                          {scan.catalog_photos_total.toLocaleString()} images analyzed ·{" "}
                          {scan.items_finished.toLocaleString()}/{scan.items_total.toLocaleString()} analysis/matching tasks ·{" "}
                          {scan.items_failed.toLocaleString()} task failures
                        </p>
                        {(scan.status === "completed" ||
                          (scan.status === "failed" &&
                            scan.items_total > 0 &&
                            scan.items_finished >= scan.items_total)) && (
                          <p>
                            {scan.total_items.toLocaleString()} images ·{" "}
                            {scan.exact_matches.toLocaleString()} exact ·{" "}
                            {scan.possible_matches.toLocaleString()} possible ·{" "}
                            {scan.unmatched.toLocaleString()} unmatched ·{" "}
                            {scan.damaged.toLocaleString()} damaged
                          </p>
                        )}
                        {scan.current_path && <code>{scan.current_path}</code>}
                        {scan.error && <p className="scan-activity-error">{scan.error}</p>}
                        {scan.recovery_available && (
                          <button
                            className="button quiet"
                            type="button"
                            disabled={busy}
                            onClick={() => void recoverInboxScan(scan)}
                          >
                            Restart interrupted scan
                          </button>
                        )}
                      </article>
                    );
                  })}
                </div>
              )}
            </section>
            <section className="activity-card activity-compact-panel">
              <h3>Recent processing jobs</h3>
              {workers.recent_jobs.length === 0 ? (
                <p className="muted-panel">No photo jobs have been recorded yet.</p>
              ) : (
                <div className="job-list">
                  {workers.recent_jobs.map((job) => (
                    <article className={`job-row ${job.status === "failed" ? "job-failed" : ""}`} key={job.id}>
                      <div className="job-heading">
                        <span className={`job-status ${job.status}`}>{job.status.replaceAll("_", " ")}</span>
                        <time>{new Date(job.created_at).toLocaleString()}</time>
                      </div>
                      <code>{job.file_path}</code>
                      {job.error && <p>{job.error}</p>}
                    </article>
                  ))}
                </div>
              )}
            </section>
            <section className="activity-card activity-compact-panel">
              <h3>Recent Inbox processing</h3>
              {workers.recent_inbox_processing.length === 0 ? (
                <p className="muted-panel">No Inbox processing tasks have been recorded yet.</p>
              ) : (
                <div className="job-list">
                  {workers.recent_inbox_processing.map((task) => (
                    <article className={`job-row ${task.status === "failed" ? "job-failed" : ""}`} key={task.id}>
                      <div className="job-heading">
                        <span className={`job-status ${task.status}`}>
                          {task.status.replaceAll("_", " ")}
                        </span>
                        <time>{new Date(task.created_at).toLocaleString()}</time>
                      </div>
                      <code>{task.relative_path}</code>
                      {task.error && <p>{task.error}</p>}
                    </article>
                  ))}
                </div>
              )}
            </section>
            <section className="activity-card activity-compact-panel">
              <h3>Recent Inbox matching</h3>
              {workers.recent_inbox_matching.length === 0 ? (
                <p className="muted-panel">No Inbox matching tasks have been recorded yet.</p>
              ) : (
                <div className="job-list">
                  {workers.recent_inbox_matching.map((task) => (
                    <article className={`job-row ${task.status === "failed" ? "job-failed" : ""}`} key={task.id}>
                      <div className="job-heading">
                        <span className={`job-status ${task.status}`}>
                          {task.item_kind === "match_retry" ? "retry · " : ""}
                          {task.status.replaceAll("_", " ")}
                        </span>
                        <time>{new Date(task.created_at).toLocaleString()}</time>
                      </div>
                      <code>{task.relative_path}</code>
                      {task.error && <p>{task.error}</p>}
                    </article>
                  ))}
                </div>
              )}
            </section>
          </div>
        </section>
      ) : activeView === "source" ? (
        <section className="catalog-page source-browser">
          <div className="catalog-header">
            <div>
              <h2>Configured Library source</h2>
              <p>
                Counts update as scans process photos. Availability and discovery are checked
                only for the folder currently open; folder browsing reads metadata only.
              </p>
            </div>
            <div className="source-header-actions">
              <div className="source-status">
                <span>Source {sourceInventory?.source_status.replaceAll("_", " ") ?? "checking…"}</span>
                {sourceInventory?.last_scan_at && (
                  <span>Last scan {new Date(sourceInventory.last_scan_at).toLocaleString()}</span>
                )}
              </div>
            </div>
          </div>

          {sourceInventory && (
            <section className="report-card source-location">
              <span className="muted-panel">Configured source</span>
              <code>{sourceInventory.root}</code>
            </section>
          )}

          <section className="report-card source-folder-card">
            <div className="source-breadcrumbs">
              <button
                className="text-button"
                type="button"
                onClick={() => {
                  setSourceFolder("");
                  setSourceOffset(0);
                }}
              >
                Library root
              </button>
              {sourceFolder.split("/").filter(Boolean).map((segment, index, parts) => {
                const path = parts.slice(0, index + 1).join("/");
                return (
                  <span className="source-breadcrumb" key={path}>
                    <span aria-hidden="true">/</span>
                    <button
                      className="text-button"
                      type="button"
                      onClick={() => {
                        setSourceFolder(path);
                        setSourceOffset(0);
                      }}
                    >
                      {segment}
                    </button>
                  </span>
                );
              })}
            </div>
            <section
              className="source-folder-overview"
              aria-label="Selected folder information and filters"
            >
              <div className="source-current-folder">
                <div>
                  <h3>{sourceFolder || "Library root"}</h3>
                  <p>
                    {sourceInventory?.folder_available
                      ? `${sourceInventory.total.toLocaleString()} files in this folder`
                      : "Folder unavailable; showing saved catalog details"}
                  </p>
                  {sourceInventory && (
                    <>
                      <LibrarySourceCountsView
                        counts={sourceInventory.counts}
                        known={sourceInventory.counts_known}
                        stale={sourceInventory.counts_stale}
                        updating={sourceFolderCountsUpdating(
                          sourceFolder,
                          sourceInventory.scan_active,
                          sourceInventory.scan_scope_path,
                        )}
                      />
                      {sourceFolderCountsUpdating(
                        sourceFolder,
                        sourceInventory.scan_active,
                        sourceInventory.scan_scope_path,
                      ) && (
                        <p className="source-refresh-status" role="status">
                          Scanning{" "}
                          {sourceInventory.scan_scope_path || "the Library"} one folder at a
                          time. Counts update as photos are processed and may be incomplete
                          until the scan finishes.
                        </p>
                      )}
                      {sourceLoading && (
                        <p className="source-refresh-status" role="status">
                          Updating Source results. Showing previous results for{" "}
                          {sourceInventory.folder || "Library root"}, page{" "}
                          {Math.floor(sourceInventory.offset / sourceInventory.limit) + 1}; the
                          selected folder, page, or filters may not be reflected yet.
                        </p>
                      )}
                      {sourceInventory.refresh_error && (
                        <p className="source-refresh-error" role="alert">
                          {sourceInventory.refresh_error}
                        </p>
                      )}
                    </>
                  )}
                </div>
                {sourceFolder && (
                  <button
                    className={`button quiet source-icon-action ${sourceCountsRefreshing ? "is-calculating" : ""}`}
                    type="button"
                    aria-label={sourceCountsRefreshing
                      ? "Calculating counts"
                      : `Calculate counts for ${sourceFolder}`}
                    title={sourceCountsRefreshing
                      ? "Calculating counts"
                      : "Calculate folder counts"}
                    aria-busy={sourceCountsRefreshing}
                    disabled={
                      sourceLoading ||
                      sourceCountsRefreshing ||
                      sourceInventory?.scan_active
                    }
                    onClick={() => void recalculateSourceCounts(sourceFolder)}
                  >
                    {sourceCountsRefreshing ? (
                      <svg viewBox="0 0 24 24" aria-hidden="true">
                        <circle cx="12" cy="12" r="8.5" />
                      </svg>
                    ) : (
                      <svg viewBox="0 0 24 24" aria-hidden="true">
                        <path d="M4 19.5h16M7 16v-5m5 5V5m5 11v-8" />
                      </svg>
                    )}
                  </button>
                )}
                <button
                  className="button quiet source-icon-action"
                  type="button"
                  aria-label={`Scan ${sourceFolder || "Library root"} folder`}
                  title="Scan this folder"
                  onClick={() => void startFolderScan()}
                  disabled={
                    busy ||
                    sourceLoading ||
                    !sourceInventory?.folder_available
                  }
                >
                  <svg viewBox="0 0 24 24" aria-hidden="true">
                    <path d="M3.5 7h6l2 2h9a1.5 1.5 0 0 1 1.5 1.5v7a1.5 1.5 0 0 1-1.5 1.5h-17A1.5 1.5 0 0 1 2 17.5v-9A1.5 1.5 0 0 1 3.5 7Z" />
                    <path d="M15.5 12v5m-2.5-2.5h5" />
                  </svg>
                </button>
              </div>
              {sourceInventory && (
                <div className="source-folder-overview-index">
                  <div className="source-folder-nav-heading">
                    <h3>Folders</h3>
                    <span>
                      {sourceStatusFiltersActive
                        ? `${visibleSourceFolders.length} / ${sourceInventory.folders.length}`
                        : sourceInventory.folders.length}
                    </span>
                  </div>
                  {visibleSourceFolders.some((folder) => folder.available === null) && (
                    <p className="source-folder-availability-hint">
                      Folder availability is checked when opened.
                    </p>
                  )}
                </div>
              )}
              {sourceInventory && (
                <div
                  className="source-shared-filters"
                  aria-label="Filter folders and catalog photos"
                >
                  <strong>Filter folders and photos</strong>
                  <div className="source-folder-filters">
                    {sourceFolderMetricDefinitions.map(({ key, label, icon }) => (
                      <div
                        className="source-folder-filter"
                        key={key}
                        role="group"
                        aria-label={`${label} folder and photo status filter`}
                      >
                        <span>{label}</span>
                        <div className="source-folder-filter-options">
                          {(["all", "present", "missing"] as const).map((state) => {
                            const selected = sourceStatusFilters[key] === state;
                            const stateLabel = state === "all" ? "All states" : state;
                            return (
                              <button
                                className={`source-folder-filter-option ${selected ? "selected" : ""}`}
                                type="button"
                                key={state}
                                aria-label={`${label}: ${stateLabel}`}
                                aria-pressed={selected}
                                title={`${label}: ${stateLabel}`}
                                onClick={() => {
                                  setSourceStatusFilters((current) => ({
                                    ...current,
                                    [key]: state,
                                  }));
                                  setSourceOffset(0);
                                }}
                              >
                                <SourceStatusIcon
                                  name={icon}
                                  label=""
                                  active={state === "present"}
                                  error={state === "missing"}
                                  state={state === "all" ? undefined : state}
                                  decorative
                                />
                              </button>
                            );
                          })}
                        </div>
                      </div>
                    ))}
                  </div>
                  {sourceStatusFiltersActive && (
                    <button
                      className="text-button source-folder-filter-clear"
                      type="button"
                      onClick={() => {
                        setSourceStatusFilters(defaultSourceStatusFilters);
                        setSourceOffset(0);
                      }}
                    >
                      Clear filters
                    </button>
                  )}
                </div>
              )}
            </section>
            <div className="source-layout">
              <aside className="source-folder-nav" aria-label="Subfolders">
                {!sourceInventory ? (
                  <p className="muted-panel">
                    {sourceLoading ? "Loading folders…" : "Folder list unavailable."}
                  </p>
                ) : sourceInventory.folders.length === 0 ? (
                  <p className="muted-panel">No subfolders.</p>
                ) : visibleSourceFolders.length === 0 ? (
                  <p className="muted-panel">No folders match these status filters.</p>
                ) : (
                  <div className="source-folder-list">
                    {visibleSourceFolders.map((folder) => (
                      <div
                        className={`source-folder-row ${folder.available === false ? "unavailable" : ""} ${folder.is_new ? "new" : ""}`}
                        key={folder.relative_path}
                      >
                        <div className="source-folder-row-main">
                          <div className="source-folder-title">
                            <div className="source-folder-title-line">
                              {folder.available !== false ? (
                                <button
                                  className="source-folder-link"
                                  type="button"
                                  onClick={() => {
                                    setSourceFolder(folder.relative_path);
                                    setSourceOffset(0);
                                  }}
                                >
                                  <span aria-hidden="true">▸</span>
                                  <strong>{folder.name}</strong>
                                </button>
                              ) : (
                                <strong className="source-folder-name">{folder.name}</strong>
                              )}
                              <div
                                className="source-folder-status-icons"
                                role="group"
                                aria-label={`${folder.name} folder status`}
                              >
                                {sourceFolderMetricDefinitions.map((metric) => {
                                  const status = sourceFolderStatus(folder, metric.key);
                                  const missingCount = folder.counts[metric.key];
                                  const detail =
                                    status === "missing"
                                      ? `${missingCount} cataloged photo${missingCount === 1 ? "" : "s"}`
                                      : status;
                                  return (
                                    <SourceStatusIcon
                                      key={metric.key}
                                      name={metric.icon}
                                      active={status === "present"}
                                      error={status === "missing"}
                                      state={status}
                                      label={`${metric.label}: ${detail}`}
                                    />
                                  );
                                })}
                              </div>
                            </div>
                            {folder.is_new && <span className="source-folder-new">New / unknown</span>}
                            {folder.available === false && <span className="source-folder-unavailable">Unavailable</span>}
                          </div>
                          <div className="source-folder-actions">
                            <button
                              className="button quiet source-icon-action"
                              type="button"
                              aria-label={`Calculate counts for ${folder.relative_path}`}
                              title="Calculate folder counts"
                              disabled={
                                busy ||
                                sourceLoading ||
                                sourceInventory.refresh_pending ||
                                sourceInventory.scan_active
                              }
                              onClick={() => void recalculateSourceCounts(folder.relative_path)}
                            >
                              <svg viewBox="0 0 24 24" aria-hidden="true">
                                <path d="M4 19.5h16M7 16v-5m5 5V5m5 11v-8" />
                              </svg>
                            </button>
                            <button
                              className="button quiet source-icon-action"
                              type="button"
                              aria-label={`Scan folder ${folder.relative_path}`}
                              title="Scan folder"
                              disabled={
                                busy ||
                                sourceLoading ||
                                folder.available === false
                              }
                              onClick={() => void startFolderScan(folder.relative_path)}
                            >
                              <svg viewBox="0 0 24 24" aria-hidden="true">
                                <path d="M3.5 7h6l2 2h9a1.5 1.5 0 0 1 1.5 1.5v7a1.5 1.5 0 0 1-1.5 1.5h-17A1.5 1.5 0 0 1 2 17.5v-9A1.5 1.5 0 0 1 3.5 7Z" />
                                <path d="M15.5 12v5m-2.5-2.5h5" />
                              </svg>
                            </button>
                          </div>
                        </div>
                        <LibrarySourceCountsView
                          counts={folder.counts}
                          known={folder.counts_known}
                          stale={folder.counts_stale}
                          updating={sourceFolderCountsUpdating(
                            folder.relative_path,
                            sourceInventory.scan_active,
                            sourceInventory.scan_scope_path,
                          )}
                        />
                      </div>
                    ))}
                  </div>
                )}
              </aside>
              <div className="source-folder-detail">
            {currentFolderScan &&
              (currentFolderScan.status !== "completed" ||
                currentFolderScan.warning ||
                currentFolderScan.error) && (
              <div className={`source-scan-state ${currentFolderScan.status === "failed" ? "failed" : ""}`}>
                <div>
                  <strong>Folder scan {currentFolderScan.status.replaceAll("_", " ")}</strong>
                  {(currentFolderScan.status === "queued" || currentFolderScan.status === "scanning") && (
                    <span>
                      {currentFolderScan.discovered_files.toLocaleString()} files discovered
                      {currentFolderScan.current_path ? ` · ${currentFolderScan.current_path}` : ""}
                    </span>
                  )}
                  {currentFolderScan.warning && <span>{currentFolderScan.warning}</span>}
                  {currentFolderScan.status === "confirm_empty" ? (
                    <span>This older empty scan is treated as unavailable; catalog entries were left unchanged.</span>
                  ) : (
                    currentFolderScan.error && <span>{currentFolderScan.error}</span>
                  )}
                </div>
                {currentFolderScan.recovery_available && (
                  <button
                    className="button quiet"
                    type="button"
                    disabled={busy}
                    onClick={() => void recoverScan(currentFolderScan.id)}
                  >
                    Restart interrupted scan
                  </button>
                )}
              </div>
            )}

            {!sourceInventory ? (
              <p className="muted-panel">
                {sourceLoading ? "Loading folder contents…" : "Folder inventory is unavailable."}
              </p>
            ) : (
              <>
                {!sourceInventory.folder_available && sourceFolder && (
                  <p className="source-unavailable-note">
                    Original folder unavailable. Showing saved catalog details; restore access
                    to discover current files.
                  </p>
                )}
                {!sourceInventory.folder_available && !sourceFolder && (
                  <p className="source-unavailable-note">
                    The Library root is unavailable. Known folders and files are shown from
                    saved catalog data.
                  </p>
                )}
                {sourceInventory.files.some((file) => file.kind === "new") && (
                  <p className="source-unavailable-note">
                    New / unscanned files are identified from filesystem metadata only.
                    Scan this folder to add supported photos and inventory unsupported files.
                  </p>
                )}
                {sourceInventory.files.length === 0 ? (
                  <p className="muted-panel source-empty">
                    {sourceInventory.folder_available
                      ? sourceStatusFiltersActive
                        ? "No catalog photos match the selected filters."
                        : "No files found in this folder. Scan this folder to discover current files and update its inventory."
                      : "No saved catalog file details are available for this folder."}
                  </p>
                ) : (
                  <div className="source-file-list">
                    {sourceInventory.files.map((file) => (
                      <article className="source-file-card" key={`${file.kind}:${file.relative_path}`}>
                        {file.kind === "photo" && file.photo_id && (
                          <button
                            className="button quiet source-icon-action source-preview-action"
                            type="button"
                            aria-label={`Preview ${file.file_name}`}
                            title={
                              sourcePreviewLoadingPhotoId === file.photo_id
                                ? "Loading preview"
                                : "Preview photo"
                            }
                            aria-busy={sourcePreviewLoadingPhotoId === file.photo_id}
                            disabled={busy || sourceLoading || sourcePreviewLoadingPhotoId !== null}
                            onClick={() => void openSourcePhotoPreview(file)}
                          >
                            <svg viewBox="0 0 24 24" aria-hidden="true">
                              <path d="M2.5 12s3.4-6 9.5-6 9.5 6 9.5 6-3.4 6-9.5 6-9.5-6-9.5-6Z" />
                              <circle cx="12" cy="12" r="2.5" />
                            </svg>
                          </button>
                        )}
                        <div className="source-file-heading">
                          <div>
                            <div className="source-file-title-row">
                              <span className={`source-file-kind ${file.kind}`}>
                                {file.kind === "photo"
                                  ? "Catalog photo"
                                  : file.kind === "unsupported"
                                    ? "Unsupported file"
                                    : "New / unscanned"}
                              </span>
                              {file.sync_verification_peer && (
                                <span className="source-file-sync-mark">
                                  Synced from {file.sync_verification_peer}
                                </span>
                              )}
                              {file.kind === "photo" && (
                                <div
                                  className="source-status-icons"
                                  role="group"
                                  aria-label="Photo status"
                                >
                                  <SourceStatusIcon
                                    name="original"
                                    label={
                                      file.sync_verification_pending
                                        ? "Original needs a local scan to verify"
                                        : `Original ${file.availability ?? "unknown"}`
                                    }
                                    active={
                                      !file.sync_verification_pending &&
                                      file.availability === "available"
                                    }
                                  />
                                  <SourceStatusIcon
                                    name="processing"
                                    label={`Processing ${file.processing_status?.replaceAll("_", " ") ?? "unknown"}`}
                                    active={file.processing_status === "complete"}
                                    error={file.processing_status === "failed" || Boolean(file.processing_error)}
                                  />
                                  <SourceStatusIcon
                                    name="preview"
                                    label={`Preview ${file.preview_available ? "available" : "missing"}`}
                                    active={file.preview_available}
                                  />
                                  <SourceStatusIcon
                                    name="exact"
                                    label={`Exact fingerprint ${file.exact_fingerprint_available ? "saved" : "missing"}`}
                                    active={file.exact_fingerprint_available}
                                  />
                                  {!file.is_video && (
                                    <SourceStatusIcon
                                      name="visual"
                                      label={`Visual fingerprint ${file.visual_fingerprint_available ? "saved" : "missing"}`}
                                      active={file.visual_fingerprint_available}
                                    />
                                  )}
                                </div>
                              )}
                            </div>
                            <code title={file.relative_path}>{file.relative_path}</code>
                          </div>
                        </div>
                        <div className="source-file-facts">
                          <span>{formatBytes(file.file_size)}</span>
                          <span>{file.extension ?? "No extension"}</span>
                          <span>
                            Modified {file.modified_at
                              ? new Date(file.modified_at).toLocaleString()
                              : "not recorded"}
                          </span>
                        </div>
                        {file.kind === "photo" && (
                          <>
                            <dl className="source-metadata">
                              <div><dt>Captured</dt><dd>{file.captured_at ? new Date(file.captured_at).toLocaleString() : "-"}</dd></div>
                              <div><dt>Camera</dt><dd>{[file.camera_make, file.camera_model].filter(Boolean).join(" ") || "-"}</dd></div>
                              <div><dt>Lens</dt><dd>{file.lens_model ?? "-"}</dd></div>
                              <div><dt>Dimensions</dt><dd>{file.width && file.height ? `${file.width} × ${file.height}` : "-"}</dd></div>
                              <div><dt>GPS</dt><dd>{file.latitude !== null && file.longitude !== null ? `${file.latitude}, ${file.longitude}` : "-"}</dd></div>
                            </dl>
                            {file.processing_error && (
                              <p className="source-file-error">{file.processing_error}</p>
                            )}
                          </>
                        )}
                      </article>
                    ))}
                  </div>
                )}

                <div className="source-pagination">
                  <span>
                    Showing {sourceInventory.total === 0 ? 0 : sourceInventory.offset + 1}–
                    {Math.min(sourceInventory.offset + sourceInventory.files.length, sourceInventory.total)}
                    {" of "}{sourceInventory.total.toLocaleString()}
                  </span>
                  <div>
                    <button
                      className="button quiet"
                      type="button"
                      disabled={sourceLoading || sourceOffset === 0}
                      onClick={() => setSourceOffset(Math.max(0, sourceOffset - sourceInventory.limit))}
                    >
                      Previous
                    </button>
                    <button
                      className="button quiet"
                      type="button"
                      disabled={sourceLoading || sourceOffset + sourceInventory.files.length >= sourceInventory.total}
                      onClick={() => setSourceOffset(sourceOffset + sourceInventory.limit)}
                    >
                      Next
                    </button>
                  </div>
                </div>
              </>
            )}
              </div>
            </div>
          </section>
        </section>
      ) : activeView === "report" ? (
        <section className="catalog-page">
          <div className="catalog-header">
            <div>
              <h2>Library report</h2>
              <p>Catalog metadata summary; this report does not scan original files.</p>
            </div>
          </div>
          {!report ? (
            <p className="muted-panel">Loading library report…</p>
          ) : (
            <>
              <div className="report-totals">
                <div><strong>{report.total_photos.toLocaleString()}</strong><span>photos</span></div>
                <div><strong>{formatBytes(report.total_bytes)}</strong><span>total file size</span></div>
              </div>
              <div className="report-grid">
                <ReportTable
                  title="Top-level folder"
                  buckets={report.by_root_folder}
                  disabled={busy}
                  alphabetical
                  totalPhotos={report.total_photos}
                  onSelect={(bucket) => openReportBucket("root_folder", bucket.name)}
                />
                <ReportTable
                  title="Capture year"
                  buckets={report.by_year}
                  disabled={busy}
                  alphabetical
                  totalPhotos={report.total_photos}
                  onSelect={(bucket) => openReportBucket("year", bucket.name)}
                />
                <YearMonthReportTable
                  buckets={report.by_year_month}
                  disabled={busy}
                  onSelect={(bucket) => openReportBucket("year_month", bucket.name)}
                />
                <CameraReportTable
                  buckets={report.by_camera}
                  disabled={busy}
                  totalPhotos={report.total_photos}
                  onSelect={(bucket) => openReportBucket("camera", bucket.name)}
                />
                <ReportTable
                  title="Location"
                  buckets={report.by_location}
                  disabled={busy}
                  onSelect={(bucket) => openReportBucket("gps", bucket.name)}
                />
                <ReportTable
                  title="File type"
                  buckets={report.by_file_type}
                  disabled={busy}
                  onSelect={(bucket) => openReportBucket("file_type", bucket.name)}
                />
              </div>
            </>
          )}
          <section className="unsupported-inventory">
            <div className="catalog-header">
              <div>
                <h2>Unsupported files</h2>
                <p>
                  Metadata-only inventory of files skipped by scans. A file is added or
                  refreshed when its location is scanned.
                </p>
              </div>
            </div>
            {!unsupportedInventory ? (
              <p className="muted-panel">Loading unsupported-file inventory…</p>
            ) : unsupportedInventory.buckets.length === 0 ? (
              <p className="muted-panel">
                No unsupported files have been recorded yet. Run a library or Inbox scan to
                populate this inventory.
              </p>
            ) : (
              <div className="report-grid">
                {(["library", "inbox"] as const).map((location) => {
                  const buckets = unsupportedInventory.buckets.filter(
                    (bucket) => bucket.location === location,
                  );
                  return (
                    <section className="report-card" key={location}>
                      <h3>{location === "library" ? "Library" : "Inbox"}</h3>
                      {buckets.length === 0 ? (
                        <p className="muted-panel">No unsupported files recorded</p>
                      ) : (
                        <div className="report-table">
                          {buckets.map((bucket) => (
                            <button
                              className="report-row unsupported-file-bucket"
                              key={bucket.extension ?? "(no extension)"}
                              disabled={unsupportedLoading}
                              onClick={() => void showUnsupportedFiles({
                                location,
                                extension: bucket.extension,
                              })}
                            >
                              <strong>{bucket.extension ?? "(no extension)"}</strong>
                              <span>{bucket.files.toLocaleString()} files</span>
                              <span>{formatBytes(bucket.bytes)}</span>
                            </button>
                          ))}
                        </div>
                      )}
                    </section>
                  );
                })}
              </div>
            )}
            {unsupportedSelection && unsupportedInventory && (
              <section className="report-card unsupported-file-list">
                <div className="unsupported-file-heading">
                  <h3>
                    {unsupportedSelection.location === "library" ? "Library" : "Inbox"}
                    {" · "}{unsupportedSelection.extension ?? "(no extension)"}
                    {" · "}{unsupportedInventory.total.toLocaleString()} files
                  </h3>
                  <button
                    className="button quiet"
                    onClick={() => {
                      setUnsupportedSelection(null);
                      setUnsupportedInventory((current) =>
                        current ? { ...current, items: [], total: 0 } : current,
                      );
                    }}
                  >
                    Close
                  </button>
                </div>
                {unsupportedLoading ? (
                  <p className="muted-panel">Loading file paths…</p>
                ) : unsupportedInventory.items.length === 0 ? (
                  <p className="muted-panel">No files in this group</p>
                ) : (
                  <>
                    <div className="unsupported-file-paths">
                      {unsupportedInventory.items.map((item) => (
                        <div className="unsupported-file-path" key={item.relative_path}>
                          <code>{item.relative_path}</code>
                          <span>{formatBytes(item.file_size)}</span>
                          <time>{new Date(item.modified_at).toLocaleString()}</time>
                        </div>
                      ))}
                    </div>
                    <div className="unsupported-file-pagination">
                      <span>
                        Showing {unsupportedInventory.offset + 1}–
                        {unsupportedInventory.offset + unsupportedInventory.items.length}
                        {" of "}{unsupportedInventory.total.toLocaleString()}
                      </span>
                      <div>
                        <button
                          className="button quiet"
                          disabled={unsupportedLoading || unsupportedInventory.offset === 0}
                          onClick={() => void showUnsupportedFiles(
                            unsupportedSelection,
                            Math.max(0, unsupportedInventory.offset - unsupportedInventory.limit),
                          )}
                        >
                          Previous
                        </button>
                        <button
                          className="button quiet"
                          disabled={
                            unsupportedLoading ||
                            unsupportedInventory.offset + unsupportedInventory.items.length >=
                              unsupportedInventory.total
                          }
                          onClick={() => void showUnsupportedFiles(
                            unsupportedSelection,
                            unsupportedInventory.offset + unsupportedInventory.limit,
                          )}
                        >
                          Next
                        </button>
                      </div>
                    </div>
                  </>
                )}
              </section>
            )}
          </section>
        </section>
      ) : activeView === "preview-issues" ? (
        <section className="catalog-page">
          <div className="catalog-header">
            <div>
              <h2>Failed and incomplete previews</h2>
              <p>
                Jobs interrupted while their originals were unavailable are listed here.
                Restore access to the original before retrying; originals are only read
                when you explicitly retry preview processing.
              </p>
            </div>
          </div>
          <section className="report-card preview-issues-card">
            <div className="preview-issues-heading">
              <div>
                <h3>Preview status</h3>
                <p>
                  {previewIssues
                    ? `${previewIssues.total.toLocaleString()} need attention · ${previewIssues.retryable.toLocaleString()} eligible to retry`
                    : "Checking preview status…"}
                </p>
              </div>
              <button
                className="button quiet"
                type="button"
                disabled={retryingPreviewIssues || !previewIssues?.retryable}
                aria-busy={retryingPreviewIssues}
                onClick={() => void retryPreviewIssues()}
              >
                {retryingPreviewIssues ? "Queueing retries…" : "Retry all eligible"}
              </button>
            </div>
            {!previewIssues ? (
              <p className="muted-panel">Loading preview issues…</p>
            ) : previewIssues.total === 0 ? (
              <p className="muted-panel">All catalog photos have generated previews.</p>
            ) : (
              <>
                <div className="preview-issues-list">
                  {previewIssues.items.map((issue) => (
                    <article className="preview-issue-row" key={issue.id}>
                      <div className="preview-issue-file">
                        <strong title={issue.file_name}>{issue.file_name}</strong>
                        <span title={issue.file_path}>{issue.file_path}</span>
                      </div>
                      <div className="preview-issue-status">
                        <strong>{issue.processing_status.replaceAll("_", " ")}</strong>
                        <span>
                          {issue.retry_state === "ready"
                            ? "Ready to retry"
                            : issue.retry_state === "unavailable"
                              ? "Original unavailable"
                              : issue.retry_state === "queued"
                                ? "Retry queued"
                                : "Processing"}
                        </span>
                      </div>
                      {issue.processing_error && (
                        <p className="preview-issue-error" title={issue.processing_error}>
                          {issue.processing_error}
                        </p>
                      )}
                    </article>
                  ))}
                </div>
                <div className="preview-issues-pagination">
                  <span>
                    Showing {previewIssues.offset + 1}–
                    {Math.min(
                      previewIssues.offset + previewIssues.items.length,
                      previewIssues.total,
                    )}
                    {" of "}{previewIssues.total.toLocaleString()}
                  </span>
                  <div>
                    <button
                      className="button quiet"
                      type="button"
                      disabled={busy || previewIssues.offset === 0}
                      onClick={() => setPreviewIssueOffset(
                        Math.max(0, previewIssues.offset - previewIssues.limit),
                      )}
                    >Previous</button>
                    <button
                      className="button quiet"
                      type="button"
                      disabled={
                        busy ||
                        previewIssues.offset + previewIssues.items.length >= previewIssues.total
                      }
                      onClick={() => setPreviewIssueOffset(
                        previewIssues.offset + previewIssues.limit,
                      )}
                    >Next</button>
                  </div>
                </div>
              </>
            )}
          </section>
        </section>
      ) : activeView === "trash" ? (
        <section className="trash-workspace">
          <div className="catalog-header">
            <div>
              <h2>Trash</h2>
              <p>Files explicitly moved from the Inbox are here. Library originals are never moved.</p>
            </div>
          </div>
          {trashTotal === 0 ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">▧</div>
              <h3>Trash is empty</h3>
              <p>Inbox files moved to Trash will appear here and can be restored to their original paths.</p>
            </div>
          ) : (
            <>
              {trash.length === 0 ? (
                <p className="muted-panel">Updating Trash page…</p>
              ) : (
                <div className="photo-grid">
                  {trash.map((item) => (
                    <article className="photo-card inbox-card" key={item.action_id}>
                      <div className="photo-frame">
                        <img
                          src={`/api/inbox/items/${item.inbox_item_id}/thumbnail`}
                          alt=""
                          loading="lazy"
                        />
                        <span className="inbox-badge">in trash</span>
                      </div>
                      <div className="photo-info">
                        <strong title={item.trash_relative_path}>{item.trash_relative_path}</strong>
                        <span>
                          {item.trash_relative_path.startsWith("damaged/")
                            ? `Damaged Inbox file · restores to ${item.relative_path} · `
                            : ""}
                          {formatBytes(item.file_size)} · moved {new Date(item.created_at).toLocaleString()}
                        </span>
                        {item.error && <span>{item.error}</span>}
                        <button
                          className="text-button compare-button"
                          type="button"
                          onClick={() => void restoreTrashItem(item)}
                          disabled={busy}
                        >
                          Restore to inbox →
                        </button>
                      </div>
                    </article>
                  ))}
                </div>
              )}
              <div className="inbox-pagination trash-pagination">
                <span>
                  Showing {trash.length === 0 ? 0 : trashOffset + 1}–
                  {Math.min(trashOffset + trash.length, trashTotal)}
                  {" of "}{trashTotal.toLocaleString()}
                </span>
                <div>
                  <button
                    className="button quiet"
                    type="button"
                    disabled={busy || trashOffset === 0}
                    onClick={() => {
                      setTrashOffset(Math.max(0, trashOffset - TRASH_PAGE_SIZE));
                      window.scrollTo({ top: 0, behavior: "smooth" });
                    }}
                  >
                    Previous
                  </button>
                  <button
                    className="button quiet"
                    type="button"
                    disabled={busy || trashOffset + trash.length >= trashTotal}
                    onClick={() => {
                      setTrashOffset(trashOffset + TRASH_PAGE_SIZE);
                      window.scrollTo({ top: 0, behavior: "smooth" });
                    }}
                  >
                    Next
                  </button>
                </div>
              </div>
            </>
          )}
        </section>
      ) : activeView === "library" ? (
      <section className="workspace library-workspace">
        <aside className="sidebar">
          <form onSubmit={search}>
            <div className="library-search-row">
              <div className="search-input">
                <span aria-hidden="true">⌕</span>
                <input
                  id="search"
                  aria-label="Search library"
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                  placeholder="Name, camera, lens…"
                />
              </div>
              <button
                className="button quiet library-filter-toggle"
                type="button"
                aria-expanded={showAllLibraryFilters}
                aria-controls="library-extra-filters"
                onClick={() => {
                  if (showAllLibraryFilters) {
                    setShowAllLibraryFilters(false);
                  } else {
                    void activateLibraryFilters();
                  }
                }}
              >
                {showAllLibraryFilters
                  ? "Hide filters"
                  : libraryFilterOptionsLoading
                    ? "Loading filters…"
                    : "Show all filters"}
              </button>
            </div>

            <div
              className="library-extra-filters"
              id="library-extra-filters"
              hidden={!showAllLibraryFilters}
            >
                {libraryFilterOptionsLoading && (
                  <p className="library-filter-loading" role="status">
                    Loading available filter values…
                  </p>
                )}
                <label className="field-label" htmlFor="camera">Camera</label>
                <input
                  id="camera"
                  className="text-input"
                  value={camera}
                  onChange={(event) => {
                    setCamera(event.target.value);
                    setCameraBucket("");
                  }}
                  placeholder="Camera make or model"
                />

                {libraryFilterOptions && (
                  <label className="field-label" htmlFor="camera-bucket">
                    Exact report camera
                    <select
                      id="camera-bucket"
                      className="text-input"
                      value={cameraBucket}
                      onChange={(event) => {
                        setCameraBucket(event.target.value);
                        if (event.target.value) setCamera("");
                      }}
                    >
                      <option value="">Any camera bucket</option>
                      {libraryFilterOptions.by_camera.map((bucket) => (
                        <option value={bucket.name} key={bucket.name}>{bucket.name}</option>
                      ))}
                    </select>
                  </label>
                )}

                {libraryFilterOptions && (
                  <>
                    <label className="field-label" htmlFor="root-folder">
                      Top-level folder
                      <select
                        id="root-folder"
                        className="text-input"
                        value={rootFolder}
                        onChange={(event) => setRootFolder(event.target.value)}
                      >
                        <option value="">All folders</option>
                        {libraryFilterOptions.by_root_folder.map((bucket) => (
                          <option value={bucket.name} key={bucket.name}>{bucket.name}</option>
                        ))}
                      </select>
                    </label>
                    <label className="field-label" htmlFor="file-type">
                      File type
                      <select
                        id="file-type"
                        className="text-input"
                        value={fileType}
                        onChange={(event) => setFileType(event.target.value)}
                      >
                        <option value="">All file types</option>
                        {libraryFilterOptions.by_file_type.map((bucket) => (
                          <option value={bucket.name} key={bucket.name}>{bucket.name}</option>
                        ))}
                      </select>
                    </label>
                    <label className="field-label" htmlFor="gps-filter">
                      GPS location
                      <select
                        id="gps-filter"
                        className="text-input"
                        value={gps}
                        onChange={(event) => {
                          const value = event.target.value;
                          if (value === "" || value === "present" || value === "missing") {
                            setGps(value);
                          }
                        }}
                      >
                        <option value="">Any GPS status</option>
                        <option value="present">GPS present</option>
                        <option value="missing">GPS missing</option>
                      </select>
                    </label>
                  </>
                )}

                <div className="date-row">
                  <div>
                    <label className="field-label" htmlFor="date-from">From</label>
                    <input
                      id="date-from"
                      className="text-input"
                      type="date"
                      value={dateFrom}
                      onChange={(event) => {
                        setDateFrom(event.target.value);
                        setCaptureDateUnknown(false);
                      }}
                    />
                  </div>
                  <div>
                    <label className="field-label" htmlFor="date-to">To</label>
                    <input
                      id="date-to"
                      className="text-input"
                      type="date"
                      value={dateTo}
                      onChange={(event) => {
                        setDateTo(event.target.value);
                        setCaptureDateUnknown(false);
                      }}
                    />
                  </div>
                </div>

                <label className="check-row">
                  <input
                    type="checkbox"
                    checked={captureDateUnknown}
                    onChange={(event) => {
                      setCaptureDateUnknown(event.target.checked);
                      if (event.target.checked) {
                        setDateFrom("");
                        setDateTo("");
                      }
                    }}
                  />
                  <span>Capture date unknown</span>
                </label>

                <label className="check-row">
                  <input
                    type="checkbox"
                    checked={includeMissing}
                    onChange={(event) => setIncludeMissing(event.target.checked)}
                  />
                  <span>Include unavailable originals</span>
                </label>
            </div>
            <div className="library-filter-actions">
              <button className="button filter-button" type="submit" disabled={busy}>
                Apply filters
              </button>
              <button
                className="button quiet filter-button"
                type="button"
                onClick={clearLibraryFilters}
                disabled={busy}
              >
                Clear filters
              </button>
            </div>
          </form>

          <div className="queue-card">
            <div className="queue-heading">
              <span className="queue-icon" aria-hidden="true">↻</span>
              <strong>Processing queue</strong>
            </div>
            <p>
              {workers.pending_jobs} {workers.pending_jobs === 1 ? "photo" : "photos"} waiting
            </p>
            <button className="text-button" onClick={toggleWorkers} disabled={busy}>
              {workers.paused ? "Resume processing →" : "Pause after current photo →"}
            </button>
          </div>
        </aside>

        <section className="catalog">
          {scans[0]?.recovery_available ? (
            <div className="scan-warning" role="status">
              <p>
                This scan was created {formatElapsed(scans[0].created_at)} ago and has no queued
                or active worker task. It may have been interrupted. Its last recorded photo-job
                progress was {scans[0].jobs_finished.toLocaleString()}/
                {scans[0].jobs_total.toLocaleString()}.
              </p>
              {scans[0].error && <p className="scan-error">{scans[0].error}</p>}
              <button className="button quiet" onClick={() => void recoverScan()} disabled={busy}>
                Mark interrupted and restart
              </button>
            </div>
          ) : scans[0]?.status === "confirm_empty" ? (
            <div className="scan-warning" role="status">
              {scans[0].warning && <p>{scans[0].warning}</p>}
              <p>
                This older empty scan is treated as unavailable; catalog entries were left unchanged.
              </p>
            </div>
          ) : scans[0]?.warning ? (
            <div role="status">
              <p className="scan-warning">{scans[0].warning}</p>
            </div>
          ) : null}

          {photos.length === 0 ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">▧</div>
              <h3>{photosLoaded.current ? "No photos to show" : "Loading your Library"}</h3>
              <p>
                {photosLoaded.current
                  ? "Adjust your filters, or open the Source tab to scan the configured Library folder."
                  : "Loading a random sample from your catalog."}
              </p>
            </div>
          ) : (
            <div className="photo-grid">
              {photos.map((photo) => (
                <article className="photo-card" key={photo.id}>
                  <button
                    className="photo-frame preview-button"
                    type="button"
                    onClick={() => {
                      setPreviewVersion(0);
                      setPhotoRemovalConfirmationId(null);
                      setPhotoRemovalError(null);
                      setSelectedPhotoFromSource(false);
                      setSelectedPhotoPreviewAvailable(true);
                      setSelectedPhoto(photo);
                    }}
                    aria-label={`Preview ${photo.file_name}`}
                  >
                    <img src={`/api/photos/${photo.id}/thumbnail`} alt="" loading="lazy" />
                    {photo.availability === "missing" && (
                      <span className="missing-badge">Original unavailable</span>
                    )}
                    {photo.sync_verification_pending && photo.availability !== "missing" && (
                      <span className="missing-badge">Verify with local scan</span>
                    )}
                    {photo.processing_status !== "complete" && (
                      <span className="processing-badge">{photo.processing_status}</span>
                    )}
                  </button>
                  <div className="photo-info">
                    <strong title={photo.file_name}>{photo.file_name}</strong>
                    <span>
                      {photo.captured_at
                        ? new Date(photo.captured_at).toLocaleDateString()
                        : photo.sync_verification_pending
                          ? "Verify with local scan"
                          : photo.camera_model ?? photo.availability}
                    </span>
                    {photo.is_video && (
                      <span>
                        Video · {formatDuration(photo.video_duration_seconds)}
                        {photo.video_codec ? ` · ${photo.video_codec}` : ""}
                      </span>
                    )}
                  </div>
                </article>
              ))}
            </div>
          )}
        </section>
      </section>
      ) : (
        <section className="inbox-workspace">
          <div className="catalog-header">
            <div>
              <h2>Inbox</h2>
              <p>
                Only an explicit reviewed action moves an incoming file. Originals are never
                changed. Restore or clear Trash before each scan; a new scan clears the previous
                Inbox review.
              </p>
            </div>
            <div className="catalog-header-actions">
              <div className="scan-state">
                <span>
                  {inbox.scan
                    ? `Scan ${inbox.scan.status.replaceAll("_", " ")}`
                    : "Inbox has not been scanned"}
                </span>
                {inbox.scan && (
                  <span className="inbox-scan-counts">
                    {inbox.scan.exact_matches > 0 ? (
                      <button
                        className="scan-count-button"
                        type="button"
                        disabled={busy}
                        onClick={() => void startInboxReview("exact_duplicate")}
                      >
                        {inbox.scan.exact_matches} exact
                      </button>
                    ) : (
                      <span>{inbox.scan.exact_matches} exact</span>
                    )}
                    {" · "}
                    {inbox.scan.possible_matches > 0 ? (
                      <button
                        className="scan-count-button"
                        type="button"
                        disabled={busy}
                        onClick={() => void startInboxReview("possible_match")}
                      >
                        {inbox.scan.possible_matches} possible
                      </button>
                    ) : (
                      <span>{inbox.scan.possible_matches} possible</span>
                    )}
                    {" · "}
                    {inbox.scan.unmatched > 0 ? (
                      <button
                        className="scan-count-button"
                        type="button"
                        disabled={busy}
                        onClick={() => filterInboxItems("unmatched")}
                      >
                        {inbox.scan.unmatched} unmatched
                      </button>
                    ) : (
                      <span>{inbox.scan.unmatched} unmatched</span>
                    )}
                    {" · "}
                    {inbox.scan.damaged > 0 ? (
                      <button
                        className="scan-count-button"
                        type="button"
                        disabled={busy}
                        onClick={() => filterInboxItems("damaged")}
                      >
                        {inbox.scan.damaged} damaged
                      </button>
                    ) : (
                      <span>{inbox.scan.damaged} damaged</span>
                    )}
                  </span>
                )}
              </div>
              <button
                className="button primary"
                onClick={() =>
                  inbox.scan?.recovery_available
                    ? void recoverInboxScan()
                    : void startInboxScan()
                }
                disabled={
                  busy ||
                  ((inbox.scan?.status === "queued" || inbox.scan?.status === "scanning") &&
                    !inbox.scan.recovery_available)
                }
              >
                <span aria-hidden="true">＋</span>
                {inbox.scan?.recovery_available ? "Recover Inbox scan" : "Scan inbox"}
              </button>
            </div>
          </div>
          {(inboxFilterStatus || (inbox.scan?.damaged ?? 0) > 0) && (
            <div className="inbox-filter-bar">
              {inboxFilterStatus ? (
                <span>
                  Showing {inboxFilterStatus.replaceAll("_", " ")} items
                  {inbox.scan && ` · ${inboxStatusCount(inbox.scan, inboxFilterStatus).toLocaleString()} total`}
                </span>
              ) : (
                <span>
                  {inbox.scan?.damaged.toLocaleString()} damaged files can be moved to Trash/Damaged.
                </span>
              )}
              <div className="damaged-trash-controls">
                {(inbox.scan?.damaged ?? 0) > 0 && (
                  <button
                    className="button quiet"
                    type="button"
                    onClick={() => void moveDamagedInboxItemsToTrash()}
                    disabled={busy}
                  >
                    Damaged to Trash
                  </button>
                )}
                {inboxFilterStatus && (
                  <button className="button quiet" type="button" onClick={clearInboxFilter}>
                    Show all inbox items
                  </button>
                )}
                {inboxFilterStatus === "unmatched" && inbox.scan && inbox.scan.unmatched > 0 && (
                  <button
                    className="button quiet"
                    type="button"
                    disabled={busy}
                    onClick={() => void retryUnmatchedInboxItems()}
                  >
                    Retry all unmatched ({inbox.scan.unmatched.toLocaleString()})
                  </button>
                )}
              </div>
            </div>
          )}
          {inbox.scan?.error && <p className="scan-error">{inbox.scan.error}</p>}
          {!inboxFilterStatus &&
          inbox.items.length === 0 &&
          (inbox.scan?.status === "queued" || inbox.scan?.status === "scanning") ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">↻</div>
              <h3>Scanning incoming photos</h3>
              <p>
                Inbox work stages {inbox.scan.items_finished}/{inbox.scan.items_total}. Matching
                uses the Library fingerprints already stored in the catalog; Inbox scans do not
                refresh Library originals.
              </p>
              {inbox.scan.recovery_available && (
                <p>
                  No queued or active worker task has reported this scan. Use “Recover Inbox
                  scan” to mark it interrupted and start again.
                </p>
              )}
            </div>
          ) : inboxFilterStatus && inbox.items.length === 0 ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">▧</div>
              <h3>No {inboxFilterStatus.replaceAll("_", " ")} items on this page</h3>
              <p>The scan results may have changed since this category was selected.</p>
              <button className="button quiet" type="button" onClick={clearInboxFilter}>
                Show all inbox items
              </button>
            </div>
          ) : inbox.items.length === 0 ? (
            <div className="empty-state">
              <div className="empty-icon" aria-hidden="true">▧</div>
              <h3>{inbox.scan ? "No supported images found" : "Ready to review incoming photos"}</h3>
              <p>Scan the inbox to find exact copies and unreadable files.</p>
              <button
                className="button primary"
                onClick={() => inbox.scan?.recovery_available
                  ? void recoverInboxScan()
                  : void startInboxScan()}
                disabled={
                  busy ||
                  ((inbox.scan?.status === "queued" || inbox.scan?.status === "scanning") &&
                    !inbox.scan.recovery_available)
                }
              >
                {inbox.scan?.recovery_available ? "Recover Inbox scan" : "Scan inbox"}
              </button>
            </div>
          ) : (
            <div className="photo-grid">
              {inbox.items.map((item) => (
                <article className="photo-card inbox-card" key={item.id}>
                  <button
                    className="photo-frame preview-button"
                    type="button"
                    onClick={() => openInboxItem(item)}
                    aria-label={`Review ${item.relative_path}`}
                  >
                    {item.thumbnail_available ? (
                      <img src={`/api/inbox/items/${item.id}/thumbnail`} alt="" loading="lazy" />
                    ) : (
                      <span className="damaged-placeholder">
                        {item.is_video ? "Video preview unavailable" : "Image unreadable"}
                      </span>
                    )}
                    <span className={`inbox-badge ${item.status}`}>
                      {inboxItemStatusLabel(item.status)}
                    </span>
                  </button>
                  <div className="photo-info">
                    <strong title={item.relative_path}>{item.relative_path}</strong>
                    <span>
                      {item.is_video && item.video_duration_seconds !== null
                        ? `Video · ${formatDuration(item.video_duration_seconds)}${item.video_codec ? ` · ${item.video_codec}` : ""}`
                        : item.matches.length > 0
                        ? `${item.matches.length} byte-identical original${item.matches.length === 1 ? "" : "s"}`
                        : item.visual_matches.length > 0
                          ? `${item.visual_matches.length} possible visual match${item.visual_matches.length === 1 ? "" : "es"}`
                        : item.error ?? (item.status === "processing"
                          ? "Analyzing image…"
                          : item.status === "matching"
                            ? "Matching against Library…"
                            : `${Math.ceil(item.file_size / 1024)} KB`)}
                    </span>
                    {(item.status === "unmatched" ||
                      item.status === "possible_match") && (
                      <button
                        className="text-button compare-button"
                        type="button"
                        disabled={busy || retryingInboxItemIds.has(item.id)}
                        onClick={() => void retryInboxItemMatch(item)}
                      >
                        {retryingInboxItemIds.has(item.id)
                          ? "Queueing retry…"
                        : item.status === "possible_match"
                          ? "Re-match against Library →"
                          : "Retry Library matching →"}
                      </button>
                    )}
                    {item.status === "matching" && (
                      <span className="text-button compare-button" role="status">
                        Matching against Library…
                      </span>
                    )}
                    {inboxRetryErrors[item.id] && (
                      <span className="scan-error" role="alert">
                        Matching retry failed: {inboxRetryErrors[item.id]}
                      </span>
                    )}
                    {item.status !== "matching" && item.error && (
                      <span className="scan-error" role="alert">
                        {item.error}
                      </span>
                    )}
                    <button
                      className="text-button compare-button"
                      type="button"
                      onClick={() => openInboxItem(item)}
                      disabled={item.matches.length === 0 && item.visual_matches.length === 0}
                    >
                      {item.matches.length > 0
                        ? "Compare with exact original →"
                        : item.visual_matches.length > 0
                          ? "Compare possible matches →"
                          : item.status === "processing"
                            ? "Analyzing image…"
                            : item.status === "matching"
                              ? "Waiting for match results…"
                              : item.status === "match_failed"
                                ? "Matching failed"
                                : item.error
                                  ? "Image unreadable"
                                  : "No exact or visual match"}
                    </button>
                  </div>
                </article>
              ))}
            </div>
          )}
          {inbox.scan && (inboxPageTotal > 0 || inboxFilterStatus) && (
            <div className="inbox-pagination">
              <span>
                Showing {inbox.items.length === 0 ? 0 : inboxOffset + 1}–
                {Math.min(
                  inboxOffset + inbox.items.length,
                  inboxPageTotal,
                ).toLocaleString()}
                {" of "}
                {inboxPageTotal.toLocaleString()}
              </span>
              <div>
                <button
                  className="button quiet"
                  type="button"
                  disabled={
                    busy ||
                    inboxOffset === 0 ||
                    inboxPageTotal === 0
                  }
                  onClick={() => pageInboxItems(Math.max(0, inboxOffset - INBOX_PAGE_SIZE))}
                >
                  Previous
                </button>
                <button
                  className="button quiet"
                  type="button"
                  disabled={
                    busy ||
                    inboxOffset + inbox.items.length >= inboxPageTotal
                  }
                  onClick={() => pageInboxItems(inboxOffset + INBOX_PAGE_SIZE)}
                >
                  Next
                </button>
              </div>
            </div>
          )}
        </section>
      )}
      {selectedPhoto && (
        <div className="lightbox" role="presentation" onClick={closePhotoPreview}>
          <section
            className="lightbox-content"
            role="dialog"
            aria-modal="true"
            aria-label={`Preview ${selectedPhoto.file_name}`}
            onClick={(event) => event.stopPropagation()}
          >
            <button
              className="lightbox-close"
              type="button"
              onClick={closePhotoPreview}
              aria-label="Close preview"
            >
              ×
            </button>
            {!selectedPhotoFromSource || selectedPhotoPreviewAvailable ? (
              <img
                src={`/api/photos/${selectedPhoto.id}/thumbnail?v=${previewVersion}`}
                alt={selectedPhoto.file_name}
              />
            ) : (
              <div className="lightbox-preview-unavailable">
                No cached preview is available for this photo.
              </div>
            )}
            <div className="lightbox-info">
              <h2>{selectedPhoto.file_name}</h2>
              <p>{selectedPhoto.file_path}</p>
              <label className="photo-removal-confirmation-option">
                <input
                  type="checkbox"
                  checked={skipPhotoRemovalConfirmation}
                  disabled={busy || removingPhotoId === selectedPhoto.id}
                  onChange={(event) =>
                    updateSkipPhotoRemovalConfirmation(event.target.checked)
                  }
                />
                <span>Skip removal confirmation (remember in this browser)</span>
              </label>
              {photoRemovalConfirmationId === selectedPhoto.id ? (
                <div className="photo-removal-confirmation">
                  <p>
                    Remove this catalog entry and its managed previews? The original
                    file will not be changed or moved. A later scan can add it again
                    as a new item.
                  </p>
                  <div>
                    <button
                      className="button quiet preview-remove"
                      type="button"
                      disabled={busy || removingPhotoId === selectedPhoto.id}
                      onClick={() => void removePhotoFromLibrary(selectedPhoto)}
                    >
                      {removingPhotoId === selectedPhoto.id
                        ? "Removing…"
                        : "Confirm removal"}
                    </button>
                    <button
                      className="button quiet"
                      type="button"
                      disabled={busy}
                      onClick={() => setPhotoRemovalConfirmationId(null)}
                    >
                      Cancel
                    </button>
                  </div>
                </div>
              ) : (
                <button
                  className="button quiet preview-remove"
                  type="button"
                  disabled={busy || removingPhotoId === selectedPhoto.id}
                  onClick={() => requestPhotoRemoval(selectedPhoto)}
                >
                  Remove from Library
                </button>
              )}
              {photoRemovalError && (
                <p className="job-error-detail" role="alert">
                  {photoRemovalError}
                </p>
              )}
              {selectedPhoto.processing_error && (
                <p className="job-error-detail">{selectedPhoto.processing_error}</p>
              )}
              {selectedPhoto.is_video && (
                <>
                  <p className="video-metadata">
                    Video · {formatDuration(selectedPhoto.video_duration_seconds)}
                    {selectedPhoto.video_codec ? ` · ${selectedPhoto.video_codec}` : ""}
                  </p>
                  {selectedPhoto.video_frame_count > 0 && (
                    <div className="video-storyboard">
                      {Array.from(
                        { length: selectedPhoto.video_frame_count },
                        (_, index) => (
                          <img
                            key={index}
                            src={`/api/photos/${selectedPhoto.id}/storyboard/${index}`}
                            alt={`Video frame ${index + 1}`}
                          />
                        ),
                      )}
                    </div>
                  )}
                </>
              )}
              <div className="detail-row">
                <span>{selectedPhoto.captured_at ? new Date(selectedPhoto.captured_at).toLocaleString() : "Date unknown"}</span>
                <span>{[selectedPhoto.camera_make, selectedPhoto.camera_model].filter(Boolean).join(" ") || "Camera unknown"}</span>
                <span>{selectedPhoto.lens_model || "Lens unknown"}</span>
                <span>{selectedPhoto.width && selectedPhoto.height ? `${selectedPhoto.width} × ${selectedPhoto.height}` : "Dimensions unknown"}</span>
                <span>
                  {selectedPhoto.latitude !== null && selectedPhoto.longitude !== null
                    ? `${selectedPhoto.latitude.toFixed(5)}, ${selectedPhoto.longitude.toFixed(5)}`
                    : "Location unknown"}
                </span>
              </div>
              {selectedPhoto.availability === "available" &&
                !selectedPhoto.sync_verification_pending && (
                <button
                  className="button primary preview-reprocess"
                  type="button"
                  disabled={reprocessingPhotoId === selectedPhoto.id || busy}
                  onClick={() => void rescanSourcePhoto(
                    selectedPhoto.id,
                    setNotice,
                    () => {
                      setPreviewVersion(Date.now());
                      setSelectedPhotoPreviewAvailable(true);
                    },
                  )}
                >
                  {reprocessingPhotoId === selectedPhoto.id ? "Reprocessing…" : "Reprocess photo"}
                </button>
              )}
              {selectedPhoto.availability === "missing" && (
                <p className="missing-detail">The original is unavailable; this cached preview remains in the catalog.</p>
              )}
              {selectedPhoto.sync_verification_pending && (
                <p className="missing-detail">
                  This record came from sync. Run a local Library scan before trusting original availability or reprocessing it.
                </p>
              )}
            </div>
          </section>
        </div>
      )}
      {selectedInboxItem && (
        <div className="lightbox" role="presentation" onClick={closeInboxComparison}>
          <section
            className="inbox-compare-content"
            role="dialog"
            aria-modal="true"
            aria-label={
              inboxReviewSession
                ? `Inbox ${inboxReviewSession.status === "exact_duplicate" ? "exact" : "possible match"} comparison`
                : `Compare ${selectedInboxItem.file_name}`
            }
            onClick={(event) => event.stopPropagation()}
          >
            <button
              className="lightbox-close"
              type="button"
              onClick={closeInboxComparison}
              aria-label="Close comparison"
            >
              ×
            </button>
            <div className="compare-heading">
              <h2>Inbox comparison</h2>
              <p>{selectedInboxItem.relative_path} · {selectedInboxItem.status.replaceAll("_", " ")}</p>
              {selectedInboxItem.error && <p className="scan-error">{selectedInboxItem.error}</p>}
              {inboxRetryErrors[selectedInboxItem.id] && (
                <p className="scan-error" role="alert">
                  Matching retry failed: {inboxRetryErrors[selectedInboxItem.id]}
                </p>
              )}
              {selectedInboxItem.status === "matching" && (
                <p role="status">Matching against Library…</p>
              )}
            </div>
            {inboxReviewSession && (
              <div className="review-session-toolbar">
                <span>
                  {inboxReviewSession.index + 1} of {inboxReviewSession.items.length} ·{" "}
                  {inboxReviewSession.status === "exact_duplicate" ? "Exact matches" : "Possible matches"}
                </span>
                <div>
                  {inboxReviewSession.status === "exact_duplicate" && (
                    <button
                      className="button primary"
                      type="button"
                      onClick={() => void moveAllExactInboxItemsToTrash()}
                      disabled={busy}
                    >
                      Move all exact to Trash
                    </button>
                  )}
                  <button
                    className="button quiet"
                    type="button"
                    onClick={skipInboxReviewItem}
                    disabled={busy}
                  >
                    Skip
                  </button>
                  <button
                    className="button quiet"
                    type="button"
                    onClick={stopInboxReview}
                    disabled={busy}
                  >
                    Stop
                  </button>
                </div>
              </div>
            )}
            <div className="comparison-grid">
              <figure>
                <figcaption>Incoming · {selectedInboxItem.file_name}</figcaption>
                {selectedInboxItem.thumbnail_available ? (
                  <img src={`/api/inbox/items/${selectedInboxItem.id}/thumbnail`} alt={selectedInboxItem.file_name} />
                ) : (
                  <div className="comparison-unavailable">No readable preview</div>
                )}
                <InboxPreviewDetails
                  capturedAt={selectedInboxItem.captured_at}
                  cameraMake={selectedInboxItem.camera_make}
                  cameraModel={selectedInboxItem.camera_model}
                  lensModel={selectedInboxItem.lens_model}
                  width={selectedInboxItem.width}
                  height={selectedInboxItem.height}
                  latitude={selectedInboxItem.latitude}
                  longitude={selectedInboxItem.longitude}
                  fileSize={selectedInboxItem.file_size}
                  path={selectedInboxItem.relative_path}
                  isVideo={selectedInboxItem.is_video}
                  videoDuration={selectedInboxItem.video_duration_seconds}
                  videoCodec={selectedInboxItem.video_codec}
                  videoFrameCount={selectedInboxItem.video_frame_count}
                  storyboardEndpoint={`/api/inbox/items/${selectedInboxItem.id}/storyboard`}
                />
              </figure>
              {selectedInboxItem.matches.map((match) => (
                <figure key={match.id}>
                  <figcaption>Exact original · {match.file_name}</figcaption>
                  <img src={`/api/photos/${match.id}/thumbnail`} alt={match.file_name} />
                  <InboxPreviewDetails
                    capturedAt={match.captured_at}
                    cameraMake={match.camera_make}
                    cameraModel={match.camera_model}
                    lensModel={match.lens_model}
                    width={match.width}
                    height={match.height}
                    latitude={match.latitude}
                    longitude={match.longitude}
                    fileSize={match.file_size}
                    path={match.file_path}
                    isVideo={match.is_video}
                    videoDuration={match.video_duration_seconds}
                    videoCodec={match.video_codec}
                    videoFrameCount={match.video_frame_count}
                    storyboardEndpoint={`/api/photos/${match.id}/storyboard`}
                  />
                </figure>
              ))}
              {selectedInboxItem.visual_matches.map(({ photo, distance }) => (
                <figure key={photo.id}>
                  <figcaption>Possible visual match · distance {distance}/64 · {photo.file_name}</figcaption>
                  <img src={`/api/photos/${photo.id}/thumbnail`} alt={photo.file_name} />
                  <InboxPreviewDetails
                    capturedAt={photo.captured_at}
                    cameraMake={photo.camera_make}
                    cameraModel={photo.camera_model}
                    lensModel={photo.lens_model}
                    width={photo.width}
                    height={photo.height}
                    latitude={photo.latitude}
                    longitude={photo.longitude}
                    fileSize={photo.file_size}
                    path={photo.file_path}
                    isVideo={photo.is_video}
                    videoDuration={photo.video_duration_seconds}
                    videoCodec={photo.video_codec}
                    videoFrameCount={photo.video_frame_count}
                    storyboardEndpoint={`/api/photos/${photo.id}/storyboard`}
                  />
                </figure>
              ))}
              {selectedInboxItem.matches.length === 0 &&
                selectedInboxItem.visual_matches.length === 0 &&
                !selectedInboxItem.thumbnail_available && (
                  <p className="muted-panel">
                    This {selectedInboxItem.is_video ? "video" : "image"} could not be decoded, so no preview is available.
                  </p>
                )}
            </div>
            {selectedInboxItem.status === "exact_duplicate" ||
            selectedInboxItem.status === "possible_match" ? (
              <div className="trash-action">
                <div>
                  <p>Move only this incoming file. The matched library original will remain untouched.</p>
                  <label className="trash-confirmation-option">
                    <input
                      type="checkbox"
                      checked={skipTrashConfirmation}
                      onChange={(event) =>
                        updateSkipTrashConfirmation(event.target.checked)
                      }
                    />
                    <span>Skip confirmation next time (remember in this browser)</span>
                  </label>
                </div>
                <div className="trash-action-controls">
                  <div className="trash-action-buttons">
                    {selectedInboxItem.status === "possible_match" && (
                      <button
                        className="button quiet"
                        type="button"
                        onClick={() => void retryInboxItemMatch(selectedInboxItem)}
                        disabled={busy || retryingInboxItemIds.has(selectedInboxItem.id)}
                      >
                        {retryingInboxItemIds.has(selectedInboxItem.id)
                          ? "Queueing re-match…"
                          : "Re-match against Library"}
                      </button>
                    )}
                    <button
                      className="button primary"
                      type="button"
                      onClick={() => void moveInboxItemToTrash(selectedInboxItem)}
                      disabled={busy}
                    >
                      Move incoming file to Trash
                    </button>
                  </div>
                  <span className="trash-shortcut-hint">Ctrl+X / ⌘X</span>
                </div>
              </div>
            ) : null}
          </section>
        </div>
      )}
    </main>
  );
}

export default App;
