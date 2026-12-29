# AGENTS.md

Guidance for AI coding agents (and humans) working in this repository.

## What this project is

A local lakehouse for mobile game telemetry:

- `generators/` — deterministic synthetic event generator, Pydantic contracts, scenario configs.
- `spark/` — PySpark jobs: Bronze Kafka→Delta streaming, Silver transforms, batch dimensions, reconciliation.
- `scripts/` — CLI entrypoints, smoke tests, topic management, end-to-end verification scripts.
- `compose/` — Docker Compose definitions (`core.yml`, `airflow.yml`, `observability.yml`).
- `docs/` — architecture, data design, ingestion notes, ADRs. Read the relevant doc before changing behavior.
- `airflow/` — DAGs and Airflow image.

Everything runs locally against Docker: Kafka, MinIO (S3), Postgres, Spark master/worker.
Secrets and local config live in `.env` (gitignored). Never commit credentials.

## Commands

```bash
make up-core                 # start Kafka, MinIO, Postgres, Spark (NOT "core-up")
make up-airflow              # core + Airflow
make down                    # stop without deleting data
make nuke                    # stop and DELETE volumes (destructive)
make smoke-all               # smoke tests across services
.venv/bin/python -m pytest   # full test suite (or: uv run pytest)
```

Test layout: `generators/tests/` and `spark/tests/` (see `pyproject.toml`). Run the full
suite before finishing; run focused tests while iterating. Tests must be deterministic.

## Python style

- Python 3.12, PEP 8, 4-space indent, ~88-character lines.
- `from __future__ import annotations` at the top of modules; use modern typing
  (`list[str]`, `X | None`, `collections.abc` for abstract collections).
- Type hints on public functions and non-trivial helpers. Full type annotations are
  preferred over untyped code.
- Short, focused functions; clear names; explicit over implicit. Prefer flat code over
  deeply nested logic.
- Use `@dataclass(frozen=True, slots=True)` for small immutable value objects.
- Use Pydantic models for event/schema contracts (`generators/contracts.py`).
- Module/function docstrings on non-trivial modules and functions. Docstrings explain
  intent and contracts, not line-by-line mechanics.
- Raise specific exceptions (`ValueError`, `RuntimeError`, or project-specific errors)
  with actionable messages. Don't silently swallow failures.
- Handle time as timezone-aware UTC (`datetime.now(UTC)`); never use naive datetimes.
- Keep imports at module top unless an existing pattern requires a local import.

## Clean, understandable code over clever code

Optimize for a new engineer reading the code next week, not for minimal line count.

- Prefer straightforward, explicit implementations over dense one-liners, heavy
  metaprogramming, or premature generic frameworks.
- Avoid speculative abstraction: don't build a framework for a single use. Extract a
  shared helper only when there is a real second caller (rule of three is fine).
- Keep functions and modules small and single-purpose. A reader should understand a
  function without tracing many indirections.
- Comments explain *why* (constraints, invariants, non-obvious decisions), not *what*.
- Don't leave commented-out code or TODOs without a tracked reason.

## DRY: search before you write

**Before creating any function, class, constant, or helper, search the codebase for
existing functionality and reuse or extend it.** Do not copy-paste logic between jobs,
scripts, or tests.

Project-specific locations to check first:

- Shared Spark helpers (session setup, Delta/table ops, Kafka IO, checkpoints,
  streaming query lifecycle): `spark/utils/`.
- Event schemas, contracts, stable IDs, topic names: `generators/contracts.py` and
  `spark/schemas/`.
- Bronze/Silver models, DDL, table/column constants: `spark/streaming/*_model.py`,
  `spark/dimensions_model.py`.
- Reconciliation/comparison helpers: `spark/reconciliation.py`,
  `spark/silver_reconciliation.py`.
- Test fixtures/builders: `generators/tests/helpers.py`, `spark/tests/samples.py`.
- Entrypoint/orchestration logic: `scripts/` (keep scripts thin where practical).

Where new shared code belongs:

- Spark-only shared logic → `spark/utils/`.
- Cross-cutting Python utilities with no Spark dependency → create/reuse a shared
  Python utility package (for example `python/utils/`) rather than duplicating helpers
  in `scripts/`, `generators/`, or `spark/`. Follow the existing package layout and add
  `__init__.py` as needed.
- Domain/event contract logic → `generators/contracts.py` (single source of truth).
- **Container constraint:** the Spark image (`spark/Dockerfile`) copies only `spark/`
  and `generators/contracts.py` (plus `generators/__init__.py`) into `/opt/app`. If a
  Spark job starts importing a new shared package, update `spark/Dockerfile` too,
  otherwise driver/executor imports will fail in Docker even if local tests pass.

When extending an existing helper, preserve its current callers unless you update them
all. Avoid duplicating SQL snippets, schemas, topic names, bucket/path strings, or
verification logic.

## Testing and verification

- Add or update tests for every behavior change, especially edge cases and failure
  paths. Put tests next to the owning package (`generators/tests`, `spark/tests`).
- Prefer testing pure functions directly; keep Spark tests using the existing fixtures
  and `samples.py` builders.
- Existing end-to-end verification scripts under `scripts/` are the reference for
  Bronze/Silver/dimension expectations. Don't weaken their assertions to make a change
  pass.
- If you change schemas, Delta table definitions, checkpoints, or contracts, think
  about backward compatibility with existing local data and update docs/ADRs as needed.

## Project rules and safety

- Do not create files, refactor, or reformat unrelated code. Keep diffs focused.
- Read `docs/` (and ADRs in `docs/adr/`) before making architectural or contract changes.
- Never hardcode credentials, endpoints, or bucket/topic names that already exist as
  constants/env vars. Use `.env` / environment variables consistent with existing code.
- Data lives in Docker named volumes and `data/`; never delete volumes, data, or
  user-created files without explicit user approval.
- Preserve public function signatures and CLI behavior unless the task requires a
  change; update all callers and tests together.
- If a requirement is ambiguous or conflicts with existing patterns, ask before
  guessing.

## Definition of done

1. Reused existing functionality or placed new shared code in the right package.
2. Code is clear to a new engineer and follows the Python style rules above.
3. Tests added/updated and passing. For container-related changes, smoke-test or note
   what still needs Docker verification.
4. Relevant docs/comments updated if behavior, schema, or workflow changed.
5. Diff is minimal and focused.
