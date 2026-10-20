# Photo Master roadmap

This document tracks completed and planned work. Checked items are complete. See [README.md](README.md) for the current feature set and setup instructions.

## Completed

- [x] Deliver the initial photo catalog with folder scanning, metadata search, previews, and source/photo availability tracking.
- [x] Run the web UI, API, database, and queue with Docker Compose; verify startup, health checks, tests, and worker pause/resume.
- [x] Add a read-only inbox scan, cached exact-file hashes, unreadable-image classification, and side-by-side comparison for byte-identical originals.
- [x] Add persistent wildcard exclusions shared by library and inbox scans, with scan-time snapshots, safe library missing-file reconciliation, and `.git` excluded by default.
- [x] Follow configured external directory symlinks in library scans with read-only mounts and cycle protection; treat unavailable or unconfigured links as incomplete scans, and leave inbox scans limited to regular files.
- [x] Support multiple configured external library symlink roots, each mounted read-only in the API and worker, so libraries can link to separate mounted host volumes.
- [x] Continue library scans safely when a configured external symlink root is unavailable:
  - Scan reachable library paths while identifying external symlink subtrees that cannot be verified, including missing or unreadable mount targets.
  - Preserve catalog photos and unsupported-file inventory under unverifiable subtrees; do not treat an empty mount path as confirmed absence or reconcile its entries as missing.
  - Report the scan as partial with an explicit warning, while allowing reachable paths to be scanned and reconciled normally.
  - Prefer preserving entries when availability is ambiguous, even if a genuinely empty external root may retain stale records until a later verified scan.
  - Cover unavailable, partially accessible, and recovered external roots, including the empty bind-path case, with tests.

## Near term

- [x] Add an Activity/workers view showing worker online state and heartbeat, active photo/job, queue totals, and recent job successes/failures with file paths and error details.
- [x] Add a Library report view summarizing cataloged metadata without rescanning originals: total photos and bytes, breakdowns by top-level folder (including library-root files), capture year, capture year-month grouped under selectable year tabs, camera, GPS present/missing, and file type; include unknown metadata buckets and byte totals for each breakdown.
- [x] Refine Library report bucket presentation:
  - Sort Top-level folder, Capture year, Camera, and Capture year-month bucket rows alphabetically.
  - Add a compact horizontal bar to each bucket row showing its photo-count percentage; use all catalog photos for top-level folder, capture year, and camera, and the selected year's photos for capture year-month; preserve bucket counts, bytes, and click-through behavior.
  - Validate the web production build and verify sorting/percentage calculations against report data.
- [x] Add a dedicated Preview issues tab for previews needing attention:
  - Include photos whose processing failed, is incomplete/stuck, or whose generated preview is missing; show processing status and any recorded error.
  - Provide an explicit bulk retry action that queues only eligible photos whose originals are currently present and accessible; skip missing originals, queued jobs, and processing jobs still reported active, while superseding stale processing records.
  - Preserve originals, surface retry/enqueue errors, and show retry progress/results so failures are not presented as successful previews.
  - Cover report totals/listing, eligibility, retries, and error cases with backend tests; type-check and production-build the UI.
- [x] Link Library report results to prefiltered Library results:
  - Make each photo-report bucket navigable to the Library view with that bucket's filter applied.
  - Extend Library search and its API to filter by top-level folder, capture year/year-month, camera, GPS presence, and file type, while preserving the existing free-text, date-range, and missing-photo filters.
  - Ensure unknown-metadata, library-root, and outside-root buckets are handled consistently with the report's grouping rules.
  - Keep unsupported-file inventory path inspection separate; those entries are not catalog photo results.
- [x] Preserve per-photo processing errors in the catalog/API so an individual corrupt or truncated file is inspectable without obscuring the rest of a scan's results.
- [x] Add indexed visual near-match candidates for inbox images. Persist eight orientation-aware perceptual hashes, rank the closest candidates despite resizing, rotation, or flipping, and show them for manual comparison without conflating them with exact matches or modifying originals.
- [x] Reduce false positives in Inbox possible visual matches without losing rotation/resize matches:
  - Keep perceptual-hash lookup and ranking, but require a complementary color-distribution fingerprint to agree before reporting a possible match.
  - Persist the additional fingerprint and refresh it for existing catalog photos during Inbox fingerprint preparation; keep exact SHA-256 matches unchanged.
  - Ensure the secondary check is invariant to image rotation and resizing, and add tests that retain a rotated/resized true match while rejecting a structurally similar but color-dissimilar image.
  - Document the tradeoff that monochrome, recolored, or strongly color-shifted copies may be less likely to appear; preserve the manual-review-only behavior.
- [x] Improve Inbox duplicate matching for cropped copies:
  - Keep whole-image visual fingerprints and add indexed overlapping, multi-scale regional perceptual fingerprints for catalog and Inbox images.
  - Match regional candidates to support same-photo duplicates that have been cropped, resized, rotated, or re-encoded into another supported format; do not require global color-histogram similarity to accept crop candidates.
  - Refresh missing regional fingerprints for existing catalog photos during Inbox fingerprint preparation; leave exact SHA-256 matching unchanged and keep visual matches as manual-review suggestions.
  - Test several crop sizes, crop combined with rotation/resizing/re-encoding, unrelated images, index lookup, and migration/refresh of existing catalog fingerprints. Document expected storage/compute overhead and that very tight crops may remain difficult.
- [ ] Add integration coverage for rescans, inaccessible sources, missing-and-returning originals, empty-scan confirmation, queue recovery, and worker pause behavior.
- [x] Support Canon CR2 RAW photos in Library and Inbox:
  - Add `.cr2` to the centralized supported-format handling so scans catalog CR2 files instead of only listing them as unsupported.
  - Use LibRaw via `rawpy` to read available capture metadata and generate an oriented RGB preview, preferring a usable embedded JPEG thumbnail and falling back to RAW rendering.
  - Keep originals read-only; compute exact SHA-256 from the original CR2 bytes and visual fingerprints from the rendered image so Inbox matching continues to distinguish exact and visual matches.
  - Surface corrupt or unreadable CR2 files through existing photo/Inbox issue reporting without failing the scan.
  - Add required native/runtime dependencies to the API, worker, and test images; cover format detection, metadata, preview/fingerprint generation, unreadable files, and Inbox matching with tests. Document supported CR2 behavior and rendering/resource tradeoffs.
  - Keep other RAW formats out of scope until CR2 behavior is validated.
- [x] Shard Library and Inbox thumbnail files into UUID-prefix subdirectories to avoid flat directories for large catalogs:
  - Store Library previews under `previews/{first-two-UUID-hex}/{UUID}.jpg` and Inbox previews under `previews/inbox/{first-two-UUID-hex}/{UUID}.jpg`.
  - Centralize preview path construction and update preview writers, API readers, missing-preview detection, and interrupted-job recovery checks; keep API URLs and original-file handling unchanged.
  - Eagerly and idempotently move existing flat Library and Inbox preview JPEGs to their sharded paths without regenerating them from originals; do not overwrite existing files, and report migration collisions or filesystem errors explicitly.
  - Update persisted preview paths during migration. New and regenerated previews use sharded paths; original files remain untouched.
  - Add backend tests for migration of existing Library and Inbox previews, collision/error handling, sharded path construction, preview availability checks, and both Library and Inbox writers.
- [x] Add a reviewed-inbox action to move the incoming file to `data/trash` while leaving matched library originals untouched; preserve relative paths, prevent overwrites, record actions, and support restore.
- [x] Add a remembered skip-confirmation option and contextual Ctrl+X/Cmd+X shortcut for moving the open reviewed inbox candidate to Trash.
- [x] Add a bulk action to move all damaged Inbox files to `data/trash/damaged/`:
  - Preserve each Inbox-relative path beneath the damaged Trash folder and retain the original path so restore returns the file to its original Inbox location.
  - Keep the action limited to damaged Inbox files; leave unreadable-file details available for review and never modify Library originals.
  - Confirm the bulk operation and report per-file successes and failures; continue processing other files after a collision or access error.
  - Keep normal Trash reconciliation and restore behavior safe for both ordinary and damaged Trash paths, and test path preservation, collisions, failures, and restore.
- [x] Reconcile recorded Trash actions against files on disk whenever the Trash API is refreshed, so manual removals update the Trash list and badge on the next UI poll.
- [x] Reconcile Inbox and Trash records against their respective folders when each view is refreshed:
  - Require the corresponding folder to be accessible before reconciling; report inspection errors rather than treating them as missing files.
  - Remove Inbox records only when their path no longer identifies a regular file, along with dependent match and file-action history; preserve records involved in an in-progress move or restore.
  - Remove stale Trash action records when their trashed file is absent or is no longer a regular file, so neither view displays phantom entries.
  - Cover missing files, inaccessible folders, dependent-record cleanup, and in-progress actions with API tests.
- [x] Add sequential Inbox comparison sessions from the completed scan's exact-match and possible-match counts:
  - Make each nonzero count clickable and open a session containing every candidate of that category, with progress through the session.
  - Provide **Skip** to advance without changing the file or database record, and **Stop** to exit while leaving unreviewed candidates untouched.
  - Keep individual comparisons from the Inbox grid and the existing explicit Move to Trash action; after a successful trash action, continue to the next session candidate.
  - Support pagination so the session covers all candidates represented by the count, and verify both categories and session actions.
- [x] Make Inbox result counts actionable whenever they are nonzero:
  - Enable Exact and Possible comparison sessions as soon as matching items exist, including while a scan is queued, running, or has failed; sessions review the candidates found so far.
  - Make Unmatched and Damaged counts filter the Inbox grid to matching items, with a clear way to return to all items.
  - Extend the Inbox API status filter to support all four categories, keep live counts and per-scan filtering consistent, test the API filters during active and completed scans, and validate the production UI build.
- [x] Show more live worker activity in the Activity view:
  - Report every concurrent task's processing stage and elapsed time, alongside photo paths and worker heartbeat/online state.
  - Show scan progress (completed versus total photos) where it can be determined reliably.
  - Make offline workers and stale active-task telemetry visibly distinct; clear active details when a task finishes.
  - Update the view using the existing polling cadence, avoid estimated completion times, and cover concurrent telemetry, formatting, and cleanup with tests.
- [x] Show detailed progress for active library and Inbox scans:
  - Report each scan's substage and current file path, plus live counters for discovered/queued library photos and Inbox images checked by match outcome.
  - Show catalog-fingerprint preparation progress against the known catalog count; do not add an extra filesystem pass merely to estimate Inbox totals.
  - Distinguish scan traversal/reconciliation from photo-processing job completion, batch transient counters while keeping the current path fresh, and show no ETA.
  - Surface scan queue/worker state and last recorded progress; provide explicit recovery for stale scans with no queued or active task.
- [x] Split Library and Inbox scans into traversal, per-file item, and photo-processing stages:
  - Have traversal tasks respect the existing exclusions, symlink, read-only, and accessibility rules, then enqueue durable per-file item work instead of classifying and processing every file inline.
  - Have item workers identify unsupported files and reconcile their inventory, or create/update supported-photo catalog records and enqueue photo-processing work when new, changed, or missing a preview.
  - Have photo workers extract metadata, generate previews, and create or refresh the fingerprints required by Inbox matching.
  - Apply the same fan-out model to Inbox files while ensuring catalog fingerprints are ready before exact/visual matching item work proceeds.
  - Track discovered and completed item work durably and finalize each scan only after traversal and required item work complete; reconcile missing photos or unseen unsupported records only after a complete, accessible scan, preserving unavailable external subtrees and empty-scan confirmation.
  - Keep tasks idempotent under redelivery, surface item/photo failures without hiding partial results, and report stage-specific progress and queue state.
  - Add tests for ordering/barriers, retries and duplicate delivery, partial/unavailable scans, exclusions, unsupported-file reconciliation, Inbox matching, and worker pause behavior.
- [x] Inventory files skipped because their formats are unsupported:
  - During existing library and Inbox traversals, persist metadata-only records for unsupported regular files: location, relative path, normalized extension (or extensionless), size, modified time, and last-seen scan.
  - Reuse scan exclusions and existing traversal/safety rules; do not read or modify file contents or add another filesystem pass.
  - Reconcile unseen inventory entries only after a complete accessible scan, keeping library and Inbox entries separate.
  - Show counts and bytes by extension/location and allow inspecting the observed paths to guide future format support.
- [x] Recover orphaned photo jobs left in `processing`:
  - Add a user-triggered recovery action in the processing/Activity UI that identifies `PhotoJob` rows marked `processing` with no active worker task.
  - Leave queued or actively executing jobs alone. Report inaccessible originals as blocked and do not enqueue until they are readable.
  - Reuse results only when the photo is marked complete, its preview exists, and its stored fingerprint size and modification time match the accessible original; enqueue all other readable photos as new tracked recovery work.
  - Preserve failed scan history, mark superseded orphaned job rows with an explanatory result, and expose counts for reused, queued, skipped-unavailable, and enqueue failures.
  - Keep the action idempotent under repeated requests and Celery redelivery, respect worker pause behavior, and cover status reconciliation, fingerprints/previews, unavailable originals, active jobs, and enqueue failures with tests.
- [ ] Refine scan progress, search and preview details, error reporting, and responsive layout based on use.

## Before regular use

- [ ] Add database schema migrations.
- [ ] Add operational safeguards and complete setup, backup, and recovery documentation.
