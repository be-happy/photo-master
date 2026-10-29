# Copilot instructions for this repository

## Repository status

The repository contains an implemented first version of a single-user photo catalog. [README.md](../README.md) documents current functionality, architecture, stack, and run commands; [ROADMAP.md](../ROADMAP.md) tracks planned work.

## Build, test, and lint commands

Run commands from the repository root:

- Start all services: `docker compose up --build`
- Build images: `docker compose build`
- Backend tests: `docker compose --profile test run --build --rm backend-tests`
- One backend test: `docker compose --profile test run --build --rm backend-tests python -m pytest tests/test_processing.py -k test_create_thumbnail_resizes_and_writes_jpeg`
- Web tests: `npm --prefix web test`
- Build the web UI: `docker compose build web`

There is not yet a separate lint command. Keep this section aligned with the actual Compose services and project scripts.

## High-level architecture

The application is a local-first, single-user photo catalog running through Docker Compose. The web UI is React/TypeScript; the API and processing code use Python/FastAPI; PostgreSQL stores catalog and job state; Redis/Celery handle photo-processing jobs. Videos use a separate queue and dedicated FFmpeg-enabled worker image at concurrency one; keep FFmpeg out of the API and ordinary photo-worker images.

Keep originals in place and read-only. Catalog metadata and generated previews must survive temporary or permanent loss of access to an original. Distinguish an inaccessible source from a missing photo: only mark individual photos missing after a successful scan of an accessible source confirms absence. Each photo is a processing job; pausing workers takes effect after the current photo finishes, leaving queued work pending.

Treat `data/inbox` as read-only during scans. Exact byte hashes are definitive file matches only; metadata is supporting context, and resized/rotated/flipped lookalikes require separate visual matching and manual review. Never move inbox files to `data/trash` without an explicit user action; keep `data/photos` read-only in every flow.

See [README.md](../README.md) for implemented behavior and setup; see [ROADMAP.md](../ROADMAP.md) for planned work. Keep each aligned as the implementation evolves.

## Key conventions

- Keep original folders read-only; generated previews live under the host-backed `data/cache` folder.
- Keep inbox scans non-destructive; report exact duplicates separately from unreadable and unmatched images.
- Do not infer visual equivalence from metadata or exact hashes; future near-match candidates require visual fingerprints and user review.
- Preserve inbox-relative paths for review and for any explicitly requested future trash/restore operation.
- Keep source availability (`online`, `offline`, `error`, or `needs_confirmation`), individual photo availability (`available` or `missing`), and processing state separate.
- Only reconcile missing photos after a complete traversal of an accessible source. Partial or inaccessible scans must not mark unseen catalog entries missing.
- If a previously cataloged source scans with zero supported files, require explicit confirmation before marking photos missing.
- Make each photo a queue task so worker pause takes effect between photos; the current control is global across workers.
- Keep metadata extraction and thumbnail generation in `backend/app/processing.py`; supported extensions are centralized there.
- Keep video visual matching disabled: videos use original-byte hashes only, with storyboard frames served from managed cache storage and never used as match evidence.
- The API serves previews by photo ID from app-managed storage; do not expose source paths as file-serving routes.

## Workflow for project and feature work

For new ideas and substantive feature work, follow this approval-gated sequence:

1. Explore enough of the repository and current behavior to understand the idea and relevant constraints. Present the idea, scope, important options, and meaningful tradeoffs; do not edit the roadmap or implement yet.
2. Wait for the user's confirmation of the idea.
3. After confirmation, update or draft ROADMAP.md with the agreed scope, approach, and acceptance criteria. Present the roadmap change and wait for the user's confirmation before implementation.
4. Implement the confirmed roadmap item. Add or update tests and run applicable quality checks; review the resulting changes.
5. Update README.md to reflect implemented behavior and update ROADMAP.md to mark completed work and keep remaining work accurate.
6. Commit the completed, validated changes unless the user says otherwise.

Do not skip either confirmation gate or proceed with implementation while waiting for approval. Clarify meaningful ambiguities before presenting the idea or roadmap. Keep planning proportional, and do not impose this sequence on trivial edits or direct fixes the user has already specified in full.

As the repository gains code, keep this file current with the actual architecture, standard commands, and project-specific patterns.
