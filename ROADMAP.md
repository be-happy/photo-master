# Photo Master roadmap

This document tracks completed and planned work. Checked items are complete. See [README.md](README.md) for the current feature set and setup instructions.

## Completed

- [x] Deliver the initial photo catalog with folder scanning, metadata search, previews, and source/photo availability tracking.
- [x] Run the web UI, API, database, and queue with Docker Compose; verify startup, health checks, tests, and worker pause/resume.
- [x] Add a read-only inbox scan, cached exact-file hashes, unreadable-image classification, and side-by-side comparison for byte-identical originals.
- [x] Add persistent wildcard exclusions shared by library and inbox scans, with scan-time snapshots, safe library missing-file reconciliation, and `.git` excluded by default.
- [x] Follow configured external directory symlinks in library scans with read-only mounts and cycle protection; treat unavailable or unconfigured links as incomplete scans, and leave inbox scans limited to regular files.

## Near term

- [ ] Add integration coverage for rescans, inaccessible sources, missing-and-returning originals, empty-scan confirmation, queue recovery, and worker pause behavior.
- [ ] Shard thumbnail files into UUID-prefix subdirectories to avoid a flat directory for large catalogs.
- [ ] Add orientation/resize/flip-resistant visual matching and rank likely original candidates for manual review.
- [ ] Add an inbox action to move reviewed files to `data/trash`, preserve relative paths, prevent overwrites, record actions, and support restore.
- [ ] Refine scan progress, search and preview details, error reporting, and responsive layout based on use.

## Before regular use

- [ ] Add database schema migrations.
- [ ] Add operational safeguards and complete setup, backup, and recovery documentation.
