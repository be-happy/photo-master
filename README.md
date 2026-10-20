# Photo Master

Photo Master is a single-user, self-hosted photo catalog. It scans a configured photo folder in place, creates previews, stores searchable metadata, and lets the user browse and search the catalog through a web UI.

Original files remain in their existing folders. The catalog and generated previews are app data; losing access to an original does not automatically remove its catalog record or cached preview.

## Implemented features

- Scan the configured photo folder in place.
- Support JPEG, PNG, WebP, HEIC, and Canon CR2 RAW images.
- For CR2, read available EXIF metadata from the RAW file, prefer an embedded JPEG preview, and fall back to a half-size camera-white-balanced LibRaw render. Generate previews and visual fingerprints from that image while exact hashes remain over original bytes; original files stay read-only. RAW decoding and fallback rendering use more CPU and memory than ordinary compressed-image previews.
- Extract photo metadata, including dimensions and available camera, lens, capture-date, and GPS data; ignore malformed GPS coordinate values without interrupting photo processing; generate thumbnails/previews.
- Browse photos, inspect their details, and search/filter by file name, camera make/model, lens, capture-date range, top-level folder, file type, and GPS presence.
- Persist photo-processing jobs in a queue and control workers. Pausing workers lets current photos finish; queued photos remain pending.
- Inspect worker heartbeats and online state, each concurrent task's stage and elapsed time, and the current file path in the Activity view. Workers with no heartbeat for more than 30 minutes are hidden. Library scans report files discovered, photo jobs queued, and processing completion separately; Inbox scans report catalog fingerprint progress and checked-image match outcomes. A scan with no worker or queue task reporting it is identified with its last recorded progress and can be explicitly marked interrupted and restarted. Percentages appear only when a reliable total is available, and no completion estimates are shown. Failed processing errors are retained on catalog entries and shown in photo details.
- Split Library and Inbox scans into folder traversal and durable per-file item work. Item workers update photo records, inventory unsupported files, and queue photo-processing jobs for new or changed images or missing previews. Photo workers extract metadata, generate previews, and store exact and visual fingerprints. Inbox matching waits until catalog fingerprint work is complete. Missing-photo and unsupported-file reconciliation runs only after traversal and required item work succeed; incomplete scans preserve existing catalog state.
- Review a catalog-derived Library report with total photos and file size, plus photo-count and byte breakdowns by top-level folder, capture year, capture year-month (grouped under selectable year tabs), camera, GPS presence, and file type. Top-level folder, capture year, camera, and year-month rows are alphabetized and show percentage bars; year-month percentages are calculated within the selected year, while the other marked breakdowns use all catalog photos. Select any report bucket to open matching photos in the Library; filters include top-level folder, capture date, camera, GPS presence, and file type, including unknown-metadata, library-root, and outside-root buckets. The report summary does not scan original files.
- Inspect failed, unfinished, and missing previews in the dedicated Preview issues tab, including processing status and recorded errors. Explicitly retry all eligible entries in a bulk action; only originals currently present and readable are queued, missing originals and already queued/active jobs are skipped, and queue errors are shown. Retry progress appears in Activity; retries read but never modify originals.
- Recover photo jobs left marked `processing` without a live worker from Activity. Verified results are reused only when the preview and source-matching fingerprint are present; other readable originals are queued as tracked recovery work. Active or already queued photos are skipped; jobs with unavailable originals are marked failed with an explanation and moved to Preview issues for review and retry after access is restored.
- During existing Library and Inbox scans, inventory unsupported regular files by location, relative path, normalized extension (including extensionless files), size, and modification time. The Report view shows file counts and total bytes by location and extension, with paged path inspection. Scans collect filesystem metadata only; unsupported file contents are not opened or modified. Entries are reconciled only after a complete scan, and excluded paths are preserved. Existing files are inventoried as their folders are scanned.
- Track source and photo availability separately:
  - An inaccessible folder is marked offline; its photos are not marked missing just because the source cannot be reached.
  - A photo is marked missing only after a successful scan of an accessible source confirms the file is absent.
  - If a source that previously had photos scans as empty, require explicit confirmation before marking catalog entries missing.
  - Keep metadata and cached previews for missing photos; restore availability when the original returns.
- Run the web UI, API, processing workers, database, and queue with Docker Compose.
- Keep source photos read-only and keep extracted GPS coordinates local to the catalog.
- Follow directory symlinks in the library only when their targets are under `data/photos` or one of the explicitly configured `PHOTO_LIBRARY_SYMLINK_ROOT` / `PHOTO_LIBRARY_SYMLINK_ROOT_2` roots; external targets are mounted read-only at their host paths in the API and worker containers. Cycles are skipped. If a configured external subtree is unavailable or cannot be fully read, the scan continues through reachable paths, preserves catalog and unsupported-file records beneath that subtree, and finishes as partial with a warning; a later successful scan reconciles the subtree normally. Unconfigured or out-of-root links fail safely without missing-file reconciliation. Inbox scans do not follow symlinks.
- Scan incoming photos separately from the library; identify exact byte-for-byte duplicates, flag unreadable images, and compare exact matches with their catalog originals. Each nonzero exact, possible, unmatched, or damaged count is actionable as soon as items are found, even before the scan finishes: exact/possible counts open comparison sessions, unmatched/damaged counts filter the Inbox grid, and damaged items can all be moved in one confirmed action.
- Recover an Inbox scan left queued or scanning for at least 15 minutes when no live scan or item worker reports it; the interrupted scan remains in history and a replacement scan is started.
- Show ranked possible visual matches for resized, rotated, flipped, cropped, or re-encoded inbox photos. Whole-image candidates must agree in both perceptual structure and overall color distribution; crop candidates use indexed overlapping regional fingerprints and do not require whole-image color agreement. Regional analysis evaluates up to roughly 288 crop windows per image and stores up to eight index buckets per regional fingerprint, increasing fingerprinting time and database storage; very tight crops or crops outside the sampled windows may still be missed. Monochrome, recolored, or strongly color-shifted whole-image copies may be less likely to appear. Visual similarity is a manual-review hint, not proof of identity; exact SHA-256 matches remain separately labeled, and no originals are changed automatically. Use nonzero exact or possible counts to open a sequential comparison session as soon as candidates are found, including during an active scan. Skip advances without changing the incoming file, Stop leaves remaining candidates in the Inbox, and a successful Trash action advances to the next candidate.
- Move a reviewed exact or possible duplicate from the inbox to `data/trash`, retaining its relative path without overwriting an existing file. Use Ctrl+X (Cmd+X on Mac) in the comparison view, and optionally remember a preference to skip the confirmation in this browser. Move all damaged Inbox files together to `data/trash/damaged`, preserving their folder structure; per-file results show any collisions or access failures. The Trash view can restore ordinary and damaged files to their original Inbox paths; the matched library original is never moved. If inbox or trashed files are removed manually, the corresponding view removes their stale database records on refresh; missing Inbox entries also have their matches and file-action history removed. Folder-access errors are reported without deleting records.
- Configure a persistent shared list of wildcard exclusions for library and inbox scans, with `.git` excluded by default. Patterns match paths relative to each folder; patterns without `/` match path components at any depth, and excluded directories and their contents are skipped. Library records under excluded paths are not marked missing. Users can edit or remove the default in the Exclusions editor.

## Architecture

- **Web UI:** catalog browsing, inbox review with exact and possible-visual-match comparison, restoreable Trash view, metadata search, scan/queue status, and worker controls.
- **API:** library and inbox scan lifecycle, safe inbox-to-trash moves and restore, catalog queries and reports, photo details, worker activity, and worker controls.
- **Core processor/workers:** scan traversal, durable per-file item work, metadata extraction, preview generation, exact content hashing, visual fingerprints with indexed candidate lookup, and catalog updates. Process one library photo per job so workers can pause between photos.
- **Database:** durable photo metadata, source state, scan-item/photo-job state, and worker control state.
- **Queue:** Redis/Celery persists pending traversal, item, and photo-processing work so it survives service restarts.
- **File access and persistence:** mount `./data/photos` read-only. The API can move reviewed inbox files between `./data/inbox` and `./data/trash`; the worker sees inbox read-only. Store Library previews under `previews/{UUID-prefix}/{UUID}.jpg` and Inbox previews under `previews/inbox/{UUID-prefix}/{UUID}.jpg` within `./data/cache`. The API has write access to the cache to migrate existing flat preview files at startup into this layout without regenerating them from originals; migration never overwrites a destination and reports collisions or filesystem errors. API thumbnail URLs remain unchanged. PostgreSQL data lives under `./data/postgres`, and Redis data under `./data/redis`. These are host folders, independent of Docker-managed volumes.

### Selected implementation stack

- Python and FastAPI for the API and processing code.
- React and TypeScript for the web UI.
- PostgreSQL for catalog and job state.
- Redis and Celery for queued photo processing.
- Docker Compose to run the services together.

The app is local-first and single-user. Avoid adding multi-user accounts or changing/moving originals as part of cataloging.

## Run locally

1. Copy `.env.example` to `.env`; library, inbox, trash, thumbnails/cache, PostgreSQL, and Redis default to `./data/photos`, `./data/inbox`, `./data/trash`, `./data/cache`, `./data/postgres`, and `./data/redis`. Change the corresponding path variables if needed, and choose a URL-safe local `POSTGRES_PASSWORD`. If library symlinks point outside `data/photos`, set `PHOTO_LIBRARY_SYMLINK_ROOT` and optionally `PHOTO_LIBRARY_SYMLINK_ROOT_2` to absolute host paths containing their targets; both are mounted read-only at the same paths in the API and worker containers. Keep inbox contents as regular files; inbox symlinks are not followed.
2. Start the services with `docker compose up --build`.
3. Open the web UI at <http://localhost:8080>. The API docs are at <http://localhost:8000/docs>.
4. Select **Scan library** to catalog originals. Use the **Inbox** view and **Scan inbox** to find byte-identical originals and review possible visual matches for transformed images; candidates require manual comparison, and scanning does not modify inbox files or originals. From a candidate's comparison view, explicitly move the incoming file to Trash; the matched original in `data/photos` is never changed. Restore it from the **Trash** view. Thumbnails and service data are stored under `./data`. Back up these host folders to preserve the catalog, queue state, previews, and trashed files.
5. Use **Exclusions** to edit the shared scan pattern list (one glob per line). `.git` is excluded by default from both library and inbox scans; remove it from the saved list if that’s not wanted. Other examples: `*.tmp` excludes matching names at any depth, `**/.DS_Store` excludes matching relative paths, and `exports/` skips that directory and its contents. Blank lines and lines beginning with `#` are ignored. Changes apply to scans started after saving; each scan keeps its own pattern snapshot.

To run multiple workers, use `docker compose up --build --scale worker=2`. The pause control applies to all workers and takes effect between photos.

## Build and tests

- Build the app images: `docker compose build`
- Run backend unit tests: `docker compose --profile test run --build --rm backend-tests`
- Run one backend test: `docker compose --profile test run --build --rm backend-tests python -m pytest tests/test_processing.py -k test_create_thumbnail_resizes_and_writes_jpeg`
- Build the web UI: `docker compose build web`

Database tables are initialized from application models. On startup, the API adds the nullable photo-processing error, visual-fingerprint, and match-distance columns and creates the visual fingerprint bucket index for an existing catalog when needed; general schema migrations are not implemented yet. Further planned work is tracked in [ROADMAP.md](ROADMAP.md).
