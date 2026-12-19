# Contributing to kvdb-sdk

Thank you for contributing to `kvdb-sdk`!

## Prerequisites

- Node.js `>=22.13.0` (built-in `node:sqlite`, zero native compilation required)
- pnpm `10.x`
- Optional: Docker (for running full 5-engine compliance tests against PostgreSQL, MySQL, MongoDB, and Redis)

## Local Setup & Verification

```bash
pnpm install
pnpm lint          # tsc --noEmit --noUnusedLocals --noUnusedParameters
pnpm test          # Unit tests, SQLite compliance tests, and SKILL.md doctests
pnpm build         # ESM + CJS + .d.ts bundles via tsup
pnpm examples      # Runs all 27 examples (external DB examples skip if unreachable)
```

To run the full multi-driver compliance suite against real Dockerized databases:

```bash
docker compose -f docker-compose.test.yml up -d
pnpm test:compliance:all
```

## Coding & Architecture Guidelines

- Read [`AGENTS.md`](./AGENTS.md) and [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md) before making larger changes.
- Keep modules cohesive, explicitly typed, and free of runtime circular dependencies (no file ≥ 800 lines unless well justified).
- Public Multi-Key APIs use `keys` as the single canonical term (see [`CHANGELOG.md`](./CHANGELOG.md)).
- Prefer domain-based test filenames in `test/unit/`.
- Add or update tests for every behavior change, and keep [`docs/AI/SKILL.md`](./docs/AI/SKILL.md) in sync with exported APIs (`test/unit/skill-doctest.test.ts`).

## Pull Requests

1. Keep PRs focused on one clear change.
2. Ensure `pnpm lint`, `pnpm build`, `pnpm test`, and `pnpm examples` pass locally.
3. Describe any driver-specific or breaking behavior changes in the PR summary and update `CHANGELOG.md` when applicable.
4. Use Conventional Commits style for commit titles (`feat:`, `fix:`, `docs:`, `refactor:`, `test:`).
