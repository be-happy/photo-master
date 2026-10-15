# Copilot instructions for this repository

## Repository status

The repository contains an implemented first version of a single-user photo catalog. [README.md](../README.md) documents current functionality, architecture, stack, and run commands; [ROADMAP.md](../ROADMAP.md) tracks planned work.

## Build, test, and lint commands

Run commands from the repository root:

- Start all services: `docker compose up --build`
- Build images: `docker compose build`
- Backend tests: `docker compose --profile test run --build --rm backend-tests`
- One backend test: `docker compose --profile test run --build --rm backend-tests python -m pytest tests/test_processing.py -k test_create_thumbnail_resizes_and_writes_jpeg`
- Build the web UI: `docker compose build web`

There is not yet a separate lint command. Keep this section aligned with the actual Compose services and project scripts.

## High-level architecture

The application is a local-first, single-user photo catalog running through Docker Compose. The web UI is React/TypeScript; the API and processing code use Python/FastAPI; PostgreSQL stores catalog and job state; Redis/Celery handle photo-processing jobs.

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
- The API serves previews by photo ID from app-managed storage; do not expose source paths as file-serving routes.

## Workflow for project and feature work

For substantive project or feature work, use this sequence, adapting it to the size of the change:

1. Explore the repository and relevant documentation; establish the current behavior and constraints.
2. Define the problem, intended users and use cases, scope, and acceptance criteria. Clarify meaningful ambiguities before implementation.
3. Develop the ideas into a roadmap or implementation approach, including architecture, data/storage and external-service choices, UX and edge cases, security and privacy, and deployment/release needs when relevant.
4. Implement the agreed scope.
5. Run the applicable tests and quality checks (including targeted single-test commands where useful), and review the resulting changes.
6. Update README.md and other directly relevant documentation to match the delivered behavior and setup; keep future work in ROADMAP.md.
7. Commit the completed, validated changes unless the user says otherwise.

Do not force planning overhead onto trivial edits. Keep the roadmap proportional, make assumptions explicit, and do not claim completion until the requested behavior is implemented and verified.

As the repository gains code, keep this file current with the actual architecture, standard commands, and project-specific patterns.
