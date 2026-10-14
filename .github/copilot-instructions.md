# Copilot instructions for this repository

## Repository status

This repository currently does not contain application source code, package manifests, or project documentation. No README.md, CONTRIBUTING.md, or language-specific project configuration files were found in the workspace, so there is no established product architecture or build/test workflow to document yet.

## Build, test, and lint commands

There are currently no detected build, test, or lint commands for this repository.

When project files are added, prefer the commands defined by the repo's actual package manager or language tooling instead of inventing new commands. If a project later includes scripts in package.json, pyproject.toml, Makefile, or a similar config, use those commands as the source of truth.

For a single test case, prefer the project-native command that targets the exact test file or test name, for example:
- npm or pnpm: `npm test -- --runInBand path/to/test` or a project-specific script with a file filter
- pytest: `pytest path/to/test_file.py -k test_name`
- cargo: `cargo test test_name`
- go: `go test ./path/to/package -run TestName`

## High-level architecture

The repo is currently a placeholder/empty workspace rather than a structured application. There is no multi-package layout, framework, service boundary, or domain model to describe yet.

Copilot should assume a minimal repository until source files appear. When real code is introduced, prefer understanding the actual entry points and dependency boundaries before proposing large refactors or broad project-level changes.

## Key conventions

- Keep changes narrow and repository-scoped until a project structure exists.
- Do not assume a framework, runtime, or deployment pattern that is not evidenced by files in the repo.
- If a new project is added later, align with the existing toolchain and conventions already present in those files rather than introducing alternative patterns.
- Preserve the simplest possible structure and avoid adding scaffolding or new build systems without a clear need.

## Workflow for project and feature work

For substantive project or feature work, use this sequence, adapting it to the size of the change:

1. Explore the repository and relevant documentation; establish the current behavior and constraints.
2. Define the problem, intended users and use cases, scope, and acceptance criteria. Clarify meaningful ambiguities before implementation.
3. Develop the ideas into a roadmap or implementation approach, including architecture, data/storage and external-service choices, UX and edge cases, security and privacy, and deployment/release needs when relevant.
4. Implement the agreed scope.
5. Run the applicable tests and quality checks (including targeted single-test commands where useful), and review the resulting changes.
6. Update README.md and other directly relevant documentation to match the delivered behavior and setup.
7. Commit the completed, validated changes unless the user says otherwise.

Do not force planning overhead onto trivial edits. Keep the roadmap proportional, make assumptions explicit, and do not claim completion until the requested behavior is implemented and verified.

As the repository gains code, keep this file current with the actual architecture, standard commands, and project-specific patterns.
