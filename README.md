# Photo Master

Photo Master is a single-user, self-hosted photo catalog. It scans photo folders in place, creates previews, stores searchable metadata, and lets the user browse and search the catalog through a web UI.

Original files remain in their existing folders. The catalog and generated previews are app data; losing access to an original does not automatically remove its catalog record or cached preview.

## MVP scope

- Configure a photo folder and scan it in place.
- Support JPEG, PNG, WebP, and HEIC images.
- Extract photo metadata and generate thumbnails/previews.
- Browse photos and search/filter by available metadata.
- Persist scan jobs in a queue and control workers. Pausing a worker lets its current photo finish; queued photos remain pending.
- Track source and photo availability separately:
  - An inaccessible folder is marked offline; its photos are not marked missing just because the source cannot be reached.
  - A photo is marked missing only after a successful scan of an accessible source confirms the file is absent.
  - If a source that previously had photos scans as empty, require explicit confirmation before marking catalog entries missing.
  - Keep metadata and cached previews for missing photos; restore availability when the original returns.
- Run the web UI, API, processing workers, database, and queue with Docker Compose.

## Architecture

- **Web UI:** catalog browsing, preview, metadata search, scan/queue status, and worker controls.
- **API:** scan lifecycle, catalog queries, photo details, and worker controls.
- **Core processor/workers:** folder traversal, metadata extraction, preview generation, and catalog updates. Process one photo per job so workers can pause between photos.
- **Database:** durable photo metadata, source state, scan/job state, and worker control state.
- **Queue:** Redis/Celery persists pending work so it survives service restarts.
- **File access:** mount source folders read-only into the processing service. Store the database, queue data, and generated previews in persistent app storage, separate from originals.

### Selected implementation stack

- Python and FastAPI for the API and processing code.
- React and TypeScript for the web UI.
- PostgreSQL for catalog and job state.
- Redis and Celery for queued photo processing.
- Docker Compose to run the services together.

The initial version is local-first and single-user. Avoid adding multi-user accounts or changing/moving originals as part of cataloging.

## Run locally

1. Copy `.env.example` to `.env`; `PHOTO_LIBRARY_PATH` defaults to `./data/photos`. Set it to another folder if needed, and choose a URL-safe local `POSTGRES_PASSWORD`.
2. Start the services with `docker compose up --build`.
3. Open the web UI at <http://localhost:8080>. The API docs are at <http://localhost:8000/docs>.
4. Select **Scan library**. The source folder is mounted read-only; thumbnails, PostgreSQL data, and queued work use persistent Docker volumes.

To run multiple workers, use `docker compose up --build --scale worker=2`. The pause control applies to all workers and takes effect between photos.

## Build and tests

- Build the app images: `docker compose build`
- Run backend unit tests: `docker compose --profile test run --build --rm backend-tests`
- Run one backend test: `docker compose --profile test run --build --rm backend-tests python -m pytest tests/test_processing.py -k test_create_thumbnail_resizes_and_writes_jpeg`
- Build the web UI: `docker compose build web`

The initial search covers file names, camera make/model, lens, and capture-date range. GPS coordinates are extracted when present and remain local to the catalog.

## Roadmap

1. **Validate the foundation:** run services and tests, then fix any integration issues.
2. **Harden catalog processing:** add integration coverage for rescans, inaccessible sources, missing-and-returning originals, empty-scan confirmation, queue recovery, and worker pause behavior.
3. **Improve usability:** refine scan progress, search and preview details, error reporting, and responsive layout based on use.
4. **Prepare for regular use:** add schema migrations, operational safeguards, and complete setup and recovery documentation.

## Current development status

The first runnable app slice is in place. Database schema migrations and integration coverage for full scan/queue lifecycle behavior remain roadmap items.
