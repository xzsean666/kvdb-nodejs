# Changelog

All notable changes to `kvdb-sdk` are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and this project adheres to [Semantic Versioning](https://semver.org/).

## [1.0.0] - 2026-12-19

First stable major release unifying the Multi-Key public contract, tightening type safety, hardening all 5 database drivers, and splitting large core modules for clarity.

### Breaking Changes

- **Removed the legacy `columns` public API alias in favor of `keys`**:
  - Schema definitions: use `schema.keys` (instead of `schema.columns`).
  - Writes: use `set(key, value, { keys })` and `insert(value, { keys })`.
  - Records: read `record.keys` (instead of `record.columns`).
  - Queries: filter with `where: { keys: ..., value: ... }`.
  - Updates: `updateRecord()` receives and returns `{ value, keys }`.
  - Queue & parser public references updated to match `keys`.
- **Strict URL scheme validation**: `KVDB.open()` now throws `KvdbConfigError` for unrecognized `scheme://` URLs (e.g., `postgre://...`, `mongo://...`) instead of silently falling back to a local SQLite file.

### Added

- Zero-config `KVDB.open(url)` with native `Symbol.asyncDispose` (`await using`) support.
- `defineSchema()` helper with TypeScript inference and dotted `KeyDefinition.path` auto-sync on writes/updates.
- High-frequency DX primitives: `insert()`, `getOrThrow()`, `getOrSet()` (SingleFlight), `setIfAbsent()`, `findOne()`, `patch()`, `paginate()`, `scan()`, `keys()`, `updateMany()`, `updateWhere()`, `deleteWhere()`, `increment()`, `decrement()`, and `explain()`.
- Explicit transactions via `db.transaction()` (with `AsyncLocalStorage` propagation and nested Savepoints on SQL drivers).
- Query pushdown (`select` projections), `$all`/`$size` array operators, Keyset cursors, Redis Lua fast-paths, and native Redis Pub/Sub.
- Subpath exports: `kvdb-sdk/cache`, `kvdb-sdk/sqlite`, `kvdb-sdk/postgres`, `kvdb-sdk/mysql`, `kvdb-sdk/mongodb`, `kvdb-sdk/redis`, `kvdb-sdk/queue`, `kvdb-sdk/decorators`.
- `LICENSE` (MIT) and this `CHANGELOG.md`.

### Changed

- Migrated SQLite driver and `SqliteCacheStore` to Node.js built-in `node:sqlite` (`DatabaseSync`) — zero external dependencies and zero native compilation.
- Modularized `src/core/table.ts` into `table-read.ts`, `table-write.ts`, `table-delete.ts`, `table-batch.ts`, `table-cache.ts`, `table-dx.ts`, `table-query.ts`, and `table-mutations.ts`; modularized `src/queue/queue.ts` into `queue-schedule.ts` and `queue-admin.ts`; extracted shared SQL helpers into `src/drivers/shared/`.
- Eliminated runtime circular dependencies across `src/` and replaced nearly all explicit `any` usages and string sentinels.
- Updated `SqliteDriver` and `SqliteSchemaTable` to guard closed/disposed statement access with explicit `KvdbConnectionError` instead of unsafe casts.
- Aligned `AGENTS.md`, `docs/AI/SKILL.md`, `docs/ARCHITECTURE.md`, `docs/SPEC.md`, and `README.md` with the v1.0.0 API; archived completed task specs under `docs/AI/tasks/completed/`.

### Fixed

- MySQL `renderJsonScalar()` now preserves explicit JSON `null` instead of coercing it to string `'null'`.
- Cross-driver fixes for `ttlMs <= 0` immediate deletion semantics, `JSONB` object return consistency, ReDoS protection on MongoDB `$like`, CAS ABA guards, savepoint release handling, Pub/Sub sliding lookback deduplication, cache active-write fencing, and Keyv `ttl = 0` semantics.
- Comprehensive security, concurrency, and Multi-Key consistency fixes covered by regression suites and 5-engine Docker CI compliance tests.
