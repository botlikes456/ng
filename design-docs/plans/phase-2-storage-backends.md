# Phase 2 Implementation Plan — Storage Backends and Migrations

Design: [`../storage-backends.md`](../storage-backends.md)

Reference Python checkout: `/tmp/watchmen-ref` at pinned commit
`b13e2e34a9656f88c805dd43b33a7dc377a01e8c`.

Each milestone is independently testable and committed only after the local test
suite, clippy and targeted coverage pass. No implementation starts before the design
document is approved.

## Milestone 1 — SQL dialect extension + MSSQL

(Note: Oracle backend/driver/scripts are deferred; see
`design-docs/suspend-tasks.md`.)

1. Extend `ng-backend/src/sql/dialect.rs` / `render.rs` with narrow hooks (table/FROM
   rendering for hints, subquery aliases, order fallback, empty/blank expressions,
   batch-insert mode/limits, raw script execution) with default implementations that
   leave PostgreSQL/MySQL SQL output byte-for-byte unchanged.
2. Add `sql/mssql.rs`: quoting, placeholders, pagination, locks, LIKE,
   computed/date functions, type maps, schema DDL, describe-table query/parse,
   capability flags per design matrix.
3. Add MSSQL driver behind `backend-mssql` feature, factory,
   type binding/decoding, transaction/autocommit handling, `health_check`, and
   `register_builtin_backends` registration; update resolver tests.
4. Add `RawSqlConnection` public abstraction in `ng-backend` with PG/MySQL/MSSQL
   implementations (used by Milestone 4).
5. Tests: golden SQL assertions per dialect, fake-executor storage tests, schema/
   reflection tests, config mapping tests, env-gated live integration test skeletons;
   update `design-docs/suspend-tasks.md` for external DB success paths.
6. Verify PG/MySQL golden fixtures unchanged; run full tests/clippy/coverage.

## Milestone 2 — MongoDB backend

1. Add optional `mongodb` dependency + `backend-mongodb` feature in `ng-backend` and
   root facade.
2. Implement `mongo/codec.rs` (Row/Value ↔ BSON rules, Decimal128, date/time handling,
   `_id` stripping), `mongo/compiler.rs` (filters/pipelines for all request variants,
   criteria, computed literals, projection/sort/distinct/aggregates/page).
3. Implement `mongo/storage.rs` (`StorageOps`, `Storage`, schema create/drop/index/
   truncate, factory, health check, capability flags) and resolver mapping for
   `DataSourceType::Mongodb`.
4. Tests: BSON/pipeline golden unit tests, codec round-trips/errors, fake-executor
   adapter tests, env-gated `NG_TEST_MONGODB_URL` integration test + suspend note.
5. Run tests/clippy/coverage.

## Milestone 3 — Object storage backends

1. Add `BackendKind::{S3, Oss, Adls}` and resolver/config mapping; add workspace deps
   (`hmac`, `sha1`, `quick-xml`, reuse `reqwest`/`sha2`/`base64`).
2. Implement `object/` module: `ObjectStore` trait, `HttpTransport` trait + reqwest
   client, path/key builder with validation and deterministic date directory,
   `ObjectStorage` implementing `Storage` using `ng-storage::eval` for scan/query and
   criteria-based update/delete.
3. Implement provider clients: S3 SigV4 + ListObjectsV2 XML, OSS HMAC-SHA1 + XML,
   ADLS Gen2 DFS REST (SAS/key/client credentials, byte-length append/flush, error
   mapping).
4. Features `backend-s3`/`backend-oss`/`backend-adls`, factories + registration.
5. Tests: key/serialization/query unit tests, fake store + fake transport request/
   signature/XML/error tests, local HTTP signer fixtures; live cloud tests suspended.
6. Run tests/clippy/coverage.

## Milestone 4 — Migrations and metadata alignment

1. Copy upstream embedded script resources under `crates/ng-migration/resources/`
   (PG/MySQL/MSSQL meta+data scripts; no Oracle, no legacy v15→v16) with a
   deterministic build-generated manifest (dialect/phase/version/filename/order/SHA-256).
2. Implement `ng-migration`: `MigrationError`, dialect-aware statement splitter,
   ledger table, advisory lock, runner (`migrate/status/verify/adopt/dry_run`),
   Python→Rust adoption preflight (verify upstream tables/columns/data functions and
   record baseline without DDL), `ng-migrate` binary using
   `ng-backend::RawSqlConnection`.
3. Align `metadata_schema.rs` six `TableSpec`s with upstream DDL and rename snapshot
   tables to `snapshot_schedulers`/`snapshot_job_locks`; update `ng-kernel` snapshot
   services and tests; add schema-vs-script parity tests.
4. Integration tests against local PostgreSQL/MySQL: fresh apply, repeat no-op,
   checksum tamper, adopt preflight success/missing-table failure, dry-run, failure
   reporting, concurrent lock, table presence; splitter tests for PG/MySQL/MSSQL.
5. Update `README.md` module map/features, `design-docs/README.md` index,
   `design-docs/suspend-tasks.md`; update `porting/remaining-watchmen-parity-checklist.md`
   statuses locally after verification (not committed).

## Final verification

- `cargo test --workspace`, `cargo test --workspace --no-default-features`,
  `cargo test --workspace --all-features`.
- `cargo clippy --workspace --all-targets --all-features`.
- `cargo llvm-cov` target for changed crates; document any external-service exception
  points in `suspend-tasks.md`.
- Obtain user approval before committing (commit message body lists all changes, no
  `Co-Authored-By`).
