# Workspace Layout and Core Crate Split

Date: 2026-12-28

Status: Approved (2026-12-28)

## Context

`ng` is currently a single Rust crate with 109 source files (~27.8k lines) organized as
modules under `src/`:

- `model` — domain models, values/rows/pages, IDs, triggers, monitor logs
- `storage` — storage traits, criteria/sort/pager AST, schema AST, capabilities, errors
- `backend` — SQL renderers/drivers (PostgreSQL, MySQL) and in-memory backend
- `data` — topic schema/data services, metadata services, encryption, Snowflake IDs,
  storage bridge
- `kernel` — pipeline compilation, runtime, actions, monitor log sinks, scheduling,
  external writers, pipeline surface
- `config` — application and Snowflake configuration (`src/config.rs`)

The master porting plan (`porting/remaining-watchmen-parity-plan.md`) adds roughly 30 new
subsystems mirroring upstream Python packages. Each brings its own models, services,
REST routers, and heavy optional dependencies (AWS/Azure/Alibaba SDKs, MongoDB, Oracle,
MSSQL, Lance, DataFusion, Trino, etc.). Keeping everything in one crate would make
`Cargo.toml` dependency resolution, feature combinations, and compile times unmanageable,
and would blur ownership boundaries that already exist upstream.

## Requirements and constraints

1. Split the existing core into a Cargo workspace whose crates mirror upstream package
   boundaries, so later subsystems can be added as sibling crates.
2. Preserve the existing public Rust API used by `tests/`: `ng::model`, `ng::storage`,
   `ng::backend`, `ng::data`, `ng::kernel`, and `ng::config` must keep working with no
   test edits (except mechanical internal path fixes inside moved files).
3. Preserve existing behavior exactly; this is a structural refactor only. No golden
   fixture, JSON shape, SQL rendering, or runtime semantics may change.
4. Preserve Cargo features and their semantics: `backend-postgres`, `backend-mysql`,
   `test-support`, and the default feature set.
5. No dependency cycle between crates; dependencies must form a DAG.
6. Heavy dependencies must remain optional and scoped to the crates that need them.
7. Every new/modified code path must be genuinely tested; no fake passing tests. See
   `CLAUDE.md` for the project coverage rules.

## Issues found in the current structure

1. **Module cycle between `model` and `storage`.**
   - `storage` depends on `model`: `storage/{schema,ops,request,criteria,eval}.rs` use
     `model::{FactorType, Value, Page, Row}`.
   - `model` depends on `storage`: `model/{monitor,topic_snapshot}.rs` return
     `crate::storage::Pageable` via `pageable()` methods.
   - A direct crate split would therefore be rejected by Cargo.
   - Upstream Python already places `Pageable` in `watchmen-model` (`common/pagination.py`),
     while storage criteria/request types reference model values, so the cycle is a
     byproduct of the single-crate layout rather than a design requirement.

2. **`config` and `data` are mutually dependent at module level.**
   - `data/snowflake_worker.rs` and `data/snowflake_prefetch.rs` import
     `crate::config::{SnowflakeIdConfig, WorkerSlotConfig, PrefetchConfig}`.
   - `config.rs` imports `crate::data::DataError` for parse/validation errors.
   - Keeping `config` at the root crate would create a cycle `ng -> data -> ng`.

3. **Crate-internal paths are written against the old crate root.**
   - `backend` self-references `crate::backend::...`; `data` self-references
     `crate::data::context::Principal`; `kernel` self-references `crate::kernel::...`.
   - Moving modules into their own crate roots requires mechanical rewrites of `crate::`
     paths to `crate::` (self) or dependency crate names (`ng_model`, `ng_storage`,
     `ng_data_kernel`).

4. **Root-only features and test layout.**
   - Backend driver features are declared only on the root crate, while `#[cfg(feature =
     "...")]` code lives in `src/backend`.
   - Integration tests live in root `tests/` and use only the `ng::` facade, which is a
     good compatibility boundary to keep.

5. **Coverage baseline is far below the new 100% requirement.**
   - With the local PostgreSQL container (`pg18`) and local MySQL service running, full
     `cargo llvm-cov --tests --summary-only` baseline is approximately 72.32% lines,
     70.96% functions, 74.93% regions.
   - Closing the entire pre-existing gap to 100% is substantial work independent of the
     structural split and needs an explicit scope decision.

## Selected design

### Workspace members and crate dependency graph

The root package stays `ng` and becomes the workspace root and thin facade crate.
Core crates move under `crates/`:

| Crate | Source moved from | Responsibilities |
|---|---|---|
| `crates/ng-model` | `src/model` + `src/storage/{pager,error,capabilities}.rs` | Domain models, values/rows/pages, IDs, triggers, monitor logs, pagination (`Pageable`, `compute_page`, `page_offset`) and the shared storage error/capability types required by `Pageable::validate` |
| `crates/ng-storage` | `src/storage` (minus `pager.rs`, `error.rs`, `capabilities.rs`) | Neutral storage traits, criteria/sort/request/schema AST; re-exports pagination and error/capability types from `ng-model` through the original module paths |
| `crates/ng-backend` | `src/backend` | SQL dialect/render/drivers + in-memory backend; owns `backend-postgres` / `backend-mysql` features |
| `crates/ng-data-kernel` | `src/data` + `src/config.rs` | Topic/pipeline metadata services, storage bridge, encryption, Snowflake IDs, application/Snowflake config |
| `crates/ng-kernel` | `src/kernel` | Pipeline compilation, runtime, actions, monitor log, scheduling, writers, surface |
| `ng` (root) | `src/lib.rs` facade + `tests/` | Umbrella facade re-exporting core crates; retains all existing integration tests and golden fixtures |

Dependency DAG (arrows point from dependent to dependency):

```text
ng-model
   ^
ng-storage        -> ng-model
   ^
ng-backend        -> ng-model, ng-storage
ng-data-kernel    -> ng-model, ng-storage
ng-kernel         -> ng-model, ng-storage, ng-data-kernel
ng (root facade)  -> ng-model, ng-storage, ng-backend, ng-data-kernel, ng-kernel
```

There are no edges `data -> backend` or `kernel -> backend` in the current code, so the
DAG matches actual usage.

### Breaking the `model`/`storage` cycle

Move `src/storage/pager.rs` (`Pageable`, `compute_page`, `page_offset`) into
`crates/ng-model/src/pager.rs` and export it from `ng-model`'s crate root (`pub mod pager;
pub use pager::{Pageable, compute_page, page_offset};`).

`Pageable::validate` returns `StorageError` (defined in `storage/error.rs`), and
`StorageError` depends on `BackendKind`/`Capability` from `storage/capabilities.rs`. To
keep the public API (`Pageable::validate() -> Result<(), StorageError>`) unchanged without
adding a sixth crate, `storage/error.rs` and `storage/capabilities.rs` move into
`ng-model` as well (`model::error`, `model::capabilities`). They depend only on
`serde`/`thiserror` and do not reference other storage modules.

- `model/monitor.rs` and `model/topic_snapshot.rs` use `crate::pager::Pageable`.
- `pager.rs` uses `crate::error::StorageError`; `error.rs` uses
  `crate::capabilities::{BackendKind, Capability}`; `capabilities.rs` uses
  `crate::error::StorageError`.
- `ng-storage` keeps thin `pager.rs`, `error.rs`, `capabilities.rs` modules that
  `pub use ng_model::<module>::*;`, so internal `super::pager` / `super::error` /
  `super::capabilities` paths and external `ng::storage::*` paths remain valid.
- `storage/request.rs` continues to use `super::pager::Pageable` via the re-export.
- This follows upstream Python's placement of `Pageable` in the model package; the error
  and capability types move with it only because Rust's validator returns `StorageError`.

### Breaking the `config`/`data` cycle

Move `src/config.rs` into `crates/ng-data-kernel/src/config.rs` (exposed as
`ng_data_kernel::config`).

- `config.rs` changes `crate::data::DataError` to `crate::error::DataError`.
- `data/snowflake_worker.rs` and `data/snowflake_prefetch.rs` keep `crate::config::...`
  because `config` is now a sibling module in the same crate.
- The root facade adds `pub use ng_data_kernel::config;` so `ng::config` remains
  unchanged for tests and consumers.

### Root facade and API compatibility

Root `src/lib.rs` becomes:

```rust
pub use ng_backend as backend;
pub use ng_data_kernel as data;
pub use ng_data_kernel::config;
pub use ng_kernel as kernel;
pub use ng_model as model;
pub use ng_storage as storage;
```

This preserves all existing `ng::model::*`, `ng::storage::*`, `ng::backend::*`,
`ng::data::*`, `ng::kernel::*`, and `ng::config::*` paths used by the 107 existing tests
and `tests/golden/` fixtures.

### Mechanical path rewrites inside moved crates

Each moved module's `mod.rs` becomes the crate's `lib.rs`. Internal references are
rewritten mechanically with no semantic change:

| Old path | New path | Where |
|---|---|---|
| `crate::storage::Pageable` | `crate::pager::Pageable` | `ng-model` |
| `crate::model::...` | `ng_model::...` | `ng-storage`, `ng-backend`, `ng-data-kernel`, `ng-kernel` |
| `crate::storage::...` | `ng_storage::...` | `ng-backend`, `ng-data-kernel`, `ng-kernel` |
| `crate::data::...` | `crate::...` (self) in `ng-data-kernel`; `ng_data_kernel::...` in `ng-kernel` | data, kernel |
| `crate::backend::...` | `crate::...` | `ng-backend` |
| `crate::kernel::...` | `crate::...` | `ng-kernel` |
| `crate::config::...` | stays `crate::config::...` | `ng-data-kernel` |
| `crate::data::DataError` (in `config.rs`) | `crate::error::DataError` | `ng-data-kernel` |

Inline test modules (`src/backend/sql/tests.rs`, `storage_tests.rs`,
`driver/postgres.rs` tests) move with their crate and receive the same path rewrites.
No test logic changes.

### Cargo workspace configuration

- Root `Cargo.toml` declares `[workspace]` `members = ["crates/*"]`,
  `resolver = "3"`, and `[workspace.dependencies]` containing all third-party crate
  versions currently in `Cargo.toml`. Member crates reference them with
  `{ workspace = true }`.
- Each member crate's `Cargo.toml` declares only the dependencies it actually uses
  (`ng-model`: bigdecimal/chrono/indexmap/serde/serde_json; `ng-storage`: model + needed
  crates; `ng-backend`: model/storage + optional `tokio-postgres`/`deadpool-postgres`/
  `bytes`/`mysql_async` + `async-trait`/tokio; `ng-data-kernel`: model/storage + crypto/
  serde/etc.; `ng-kernel`: data/model/storage + kafka/rabbitmq/axum/reqwest/etc.).
- `ng-backend` owns the optional driver dependencies and exposes `backend-postgres` and
  `backend-mysql` features. The root `ng` package re-exports matching features
  (`backend-postgres = ["ng-backend/backend-postgres"]`,
  `backend-mysql = ["ng-backend/backend-mysql"]`, `test-support = []`) to keep
  `cargo test --no-default-features` and `--all-features` behavior unchanged.
- `Cargo.lock` stays at the workspace root.

### Future crates

Later phases add sibling crates under `crates/` (e.g. `ng-auth`, `ng-meta`, `ng-dqc`,
`ng-storage-oracle`). Each new crate depends only downward on the core crates; none of
the core crates ever depend on a new subsystem. `ng` root may later re-export selected
new crates or remain core-only depending on facade needs.

## Rationale

- Mirrors upstream Python package boundaries, making parity mapping and per-module design
  docs straightforward.
- Isolates heavy optional dependencies in their subsystem crates, keeping core test/build
  cycles fast.
- The facade preserves backward compatibility for existing tests and golden fixtures with
  zero test-logic changes, giving a strong regression barrier for a pure structural move.
- Breaking the two cycles by moving `Pageable` into the model crate and `config` into the
  data-kernel crate follows upstream placement and removes artificial cross-cutting
  dependencies. Re-exporting through the old paths keeps the public API stable.

## Rejected alternatives

1. **Keep a single crate and add modules.** Smallest immediate change, but fails the
   workspace requirement and would eventually force dozens of optional dependencies and
   feature flags into one `Cargo.toml`.
2. **Create a new low-level `ng-core`/`ng-value` crate for `Value`/`Row`/`Page` and
   `Pageable`.** Would break the `model`/`storage` cycle too, but splits the model package
   differently from upstream and creates an extra crate with no upstream analogue. Moving
   `Pageable` to `ng-model` is simpler and matches upstream.
3. **Move `config` into a separate `ng-config` crate.** Adds a crate for a single small
   file and still requires moving `DataError` or introducing a config-error type. Keeping
   `config` inside `ng-data-kernel` matches usage (only data-kernel consumes it) and
   re-exporting preserves `ng::config`.
4. **Move integration tests into each crate.** Would touch test files and imports,
   increase refactor risk, and lose the facade compatibility check. Keeping `tests/` at
   the root validates the facade is complete.
5. **One crate per old module with dependency inversion (traits in storage instead of
   values).** Would require larger behavioral refactoring and diverge from upstream; out
   of scope for a structural phase.

## Failure modes and operational requirements

- **Missing re-export in facade:** existing tests fail to compile. Mitigation: compile
  and run the full existing test suite after each crate move; keep facade paths explicit.
- **Feature forwarding mismatch:** `--no-default-features` or `--all-features` builds
  break in `ng-backend`. Mitigation: forward features on root package to `ng-backend`,
  test both build matrices.
- **Residual `crate::` paths pointing at old roots:** compile errors surface immediately;
  fix per the rewrite table.
- **Renaming files loses git history:** perform moves so git records renames where
  possible (stage with `git mv`/rename detection); keep changes mechanical.
- **Accidental behavior change in moved code:** restrict edits to paths/imports/re-exports
  and Cargo manifests; no logic edits. Review diffs for non-path changes.
- **Coverage requirement:** new/modified code must be fully tested; existing baseline is
  ~69.71% lines. A pure structural phase must not reduce coverage; closing pre-existing
  gaps requires an explicit decision (see Open question).
- **CI/developer environment issue:** `.cargo/config.toml` forces
  `NG_TEST_POSTGRES_URL`/`NG_TEST_MYSQL_URL` pointing at local databases. PostgreSQL runs
  in the local Docker container `pg18` and MySQL runs as a local service; both must be
  started before running the full test suite/coverage (e.g. `docker start pg18`), otherwise
  the DB integration tests fail with connection errors. This is an environment
  prerequisite, not a code change to hide.

## Testing strategy and acceptance criteria

1. Existing test suite (unchanged under root `tests/`) passes fully, except any
   pre-existing environment-dependent PostgreSQL integration failures which must be
   reported explicitly and not "fixed" by deleting tests.
2. `cargo test --no-default-features` passes (backend-dependent integration tests remain
   cfg-gated as before).
3. `cargo clippy --all-targets --all-features` is clean.
4. `cargo llvm-cov` coverage reaches 100% (lines, functions, branches) across all
   existing core code with genuine tests; no fake tests, exclusions, or ignored tests.
5. Public API compatibility check: `tests/` require no logic changes; golden fixtures
   unchanged; all `ng::*` module paths still resolve.
6. Workspace `Cargo.lock` resolves without duplicate/conflicting versions introduced by
   the split.

## Coverage scope decision (approved 2026-12-28)

Option **(B)** selected: Phase 0 includes driving all existing core code to 100% test
coverage (lines, functions, branches) with genuine tests. Starting baseline is ~72.32%
lines, 70.96% functions, 74.93% regions, with PostgreSQL and MySQL integration tests
passing.

## Follow-up design change (implemented 2026-12-29)

Status: Implemented. `error.rs` and `capabilities.rs` now live in `ng-storage`,
`ng-model` owns only `pager.rs` with `PageableError`, and `ng-storage` converts at the
boundary via `From<PageableError> for StorageError`.

### Problem

Putting `StorageError` and `BackendKind`/`Capability` in `ng-model` makes the model layer
aware of storage-layer error/capability concepts. They were moved only to keep
`Pageable::validate() -> Result<(), StorageError>` unchanged while breaking the
`model`/`storage` module cycle. This violates the project module-boundary design
principle: a module must not know about or import concepts it cannot see in its own
domain (`model` must not know about `storage`; storage is introduced only in the kernel
or persistence layer). The same principle applies to all modules/crates.

### Selected design

Keep storage errors inside `ng-storage` and convert at the boundary:

1. **`ng-model`** keeps only `pager.rs` (`Pageable`, `compute_page`, `page_offset`).
   `Pageable::validate()` returns a model-owned error, e.g.:

   ```rust
   pub enum PageableError {
       InvalidPageNumber,
       InvalidPageSize,
   }
   ```

   with `Display`/`Error` implementations preserving the current messages
   (`"page number must be greater than zero"`, `"page size must be greater than zero"`).

2. **`ng-storage`**:
   - Moves `error.rs` and `capabilities.rs` back into `ng-storage` (including
     `StorageError`, `ConstraintKind`, `BackendKind`, `Capability`,
     `StorageCapabilities`, and `capability_for_schema_change`).
   - Keeps `ng-storage/src/pager.rs` as `pub use ng_model::pager::*;`.
   - Adds `From<PageableError> for StorageError`, mapping to
     `StorageError::InvalidCriteria { message }` with the existing message text.

3. **Callers (`ng-backend`, `ng-kernel`)** continue using
   `request.pageable.validate()?`; `?` converts `PageableError` into `StorageError`
   through the `From` implementation. Resulting error variants and messages are unchanged.

4. Update `ng-model/Cargo.toml` (remove `thiserror` if no longer used by model code) and
   adjust module declarations/imports (`ng-model` no longer references storage errors;
   `ng-storage` owns its error and capability modules directly).

### Compatibility impact

- Only direct callers of `Pageable::validate()` observe the new return type
  `Result<(), PageableError>`; in-repo callers use `?` in functions returning
  `StorageError` and remain source-compatible.
- Public paths `ng::storage::{StorageError, BackendKind, Capability, ...}` stay unchanged
  because those types live in `ng-storage` again.
- Tests should verify `PageableError` messages and `StorageError` conversion equivalence.

### Verification when implemented

- `cargo test --workspace`, `cargo test --workspace --no-default-features`,
  `cargo clippy --workspace --all-targets --all-features`
- Coverage remains at the required level for touched files with genuine tests.
