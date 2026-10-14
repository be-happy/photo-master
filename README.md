# Photo Master

Photo Master is a single-user, self-hosted photo catalog. It scans photo folders in place, creates previews, stores searchable metadata, and lets the user browse and search the catalog through a web UI.

Original files remain in their existing folders. The catalog and generated previews are app data; losing access to an original does not automatically remove its catalog record or cached preview.

## MVP scope

- Register and scan photo folders.
- Support JPEG, PNG, WebP, and HEIC images.
- Extract photo metadata and generate thumbnails/previews.
- Browse photos and search/filter by available metadata.
- Persist scan jobs in a queue and control workers. Pausing a worker lets its current photo finish; queued photos remain pending.
- Track source and photo availability separately:
  - An inaccessible folder is marked offline; its photos are not marked missing just because the source cannot be reached.
  - A photo is marked missing only after a successful scan of an accessible source confirms the file is absent.
  - Keep metadata and cached previews for missing photos; restore availability when the original returns.
- Run the web UI, API, processing workers, database, and queue with Docker Compose.

## Architecture

- **Web UI:** catalog browsing, preview, metadata search, scan/queue status, and worker controls.
- **API:** folder registration, scan lifecycle, catalog queries, photo details, and worker controls.
- **Core processor/workers:** folder traversal, metadata extraction, preview generation, and catalog updates. Process one photo per job so workers can pause between photos.
- **Database:** durable photo metadata, source state, scan/job state, and worker control state.
- **Queue:** persistent pending work that survives service restarts. The specific queue technology is not selected yet.
- **File access:** mount source folders read-only into the processing service. Store the database, queue data, and generated previews in persistent app storage, separate from originals.

The initial version is local-first and single-user. Avoid adding multi-user accounts or changing/moving originals as part of cataloging.

## Roadmap

1. **Define implementation choices:** select the application language/framework, database, queue, metadata extraction and image-preview libraries, and supported metadata/search fields.
2. **Build the catalog foundation:** add the Compose services and persistent storage, source registration, database schema, and safe scan reconciliation for offline and missing sources.
3. **Implement processing:** add durable per-photo jobs, metadata extraction for the supported formats, preview generation, retries, and worker pause/resume controls.
4. **Build the web experience:** provide scan and queue status, photo grid and preview, metadata details, and metadata search/filtering.
5. **Validate and document:** test scanning, rescanning, unavailable sources, missing-and-returning originals, queue recovery, and pause behavior; document setup and usage.

## Current development status

The implementation stack and build/test commands have not been selected or added yet. Update this README and `.github/copilot-instructions.md` as those decisions become concrete.
