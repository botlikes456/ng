# 南公 (NG)

[![license](https://img.shields.io/badge/license-MIT%20%2B%20commercial%20registration-lightgrey)](./LICENSE)

Rust implementation of the core 南公 capabilities: topics, topic data, SQL storage dialects, pipeline compilation, and pipeline execution. It has no runtime dependency on Python.

## Modules

The repository is a Cargo workspace. The root `ng` crate is a facade re-exporting the core
crates so existing `ng::model`, `ng::storage`, `ng::backend`, `ng::data`, `ng::kernel`, and
`ng::config` paths remain valid.

| Crate | Description |
|---|---|
| [`ng-model`](./crates/ng-model) | Domain models, values, rows, IDs, triggers, monitor logs, and pagination |
| [`ng-storage`](./crates/ng-storage) | Neutral `Storage` traits, criteria/sort/request/schema AST |
| [`ng-backend`](./crates/ng-backend) | SQL renderers and drivers, plus the in-memory backend |
| [`ng-data-kernel`](./crates/ng-data-kernel) | Topic schema, shapers, table specs, metadata services, encryption, Snowflake IDs, storage bridge, and config |
| [`ng-kernel`](./crates/ng-kernel) | Compilation, runtime, actions, monitor log sinks, dispatch scheduling, external writers, and surfaces |

## Requirements

- Rust with edition 2024 support
- PostgreSQL or MySQL only when using the corresponding SQL backend feature

## Development

```bash
cargo build
cargo test
cargo test --no-default-features
cargo clippy --workspace --all-targets --all-features
```

## Architecture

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

- `ng-model`: domain models, values, rows, IDs, triggers, monitor logs, pagination, and the
  shared storage error/capability types.
- `ng-storage`: neutral `Storage` traits, criteria/sort/request/schema AST, re-exporting
  pagination and error/capability types from `ng-model`.
- `ng-backend`: SQL renderers and drivers, plus the in-memory backend. SQL drivers are
  direct: `tokio-postgres` with `deadpool-postgres`, and `mysql_async`. There is no ORM or
  query builder; `sql::dialect::SqlDialect` owns all dialect-specific SQL generation.
- `ng-data-kernel`: topic schema, shapers, table specs, metadata services, encryption,
  Snowflake IDs, storage bridge, and application config.
- `ng-kernel`: compilation, runtime, actions, monitor log sinks, dispatch scheduling,
  external writers, and surfaces.

## Features

Root `ng` features forward to `ng-backend`:

```toml
default = ["backend-postgres", "backend-mysql"]
backend-postgres = ["ng-backend/backend-postgres"]
backend-mysql = ["ng-backend/backend-mysql"]
test-support = []
```

## Testing

```bash
cargo test
cargo test --no-default-features
cargo clippy --workspace --all-targets --all-features
```

Golden fixtures live in `tests/golden/` and cover model JSON shapes, topic table specs,
topic schema preparation, SQL rendering, and pipeline execution. They are static files and
require no Python at build or test time.

Optional database integration tests run when the following environment variables are set:

```bash
NG_TEST_POSTGRES_URL=postgres://user:password@localhost/db cargo test --test sql_integration
NG_TEST_MYSQL_URL=mysql://user:password@localhost/db cargo test --test sql_integration
```

## Design Notes

- Column names use one canonical rule everywhere: trim, lowercase, replace `.`, `-`, and
  spaces with `_`.
- Factor names containing dots describe hierarchy paths. Only flattened raw factors or
  top-level regular factors map to physical columns; nested factors remain paths into JSON
  values or in-memory trigger data.
- Schema alterations return errors instead of silently ignoring failures, and topic deletion
  does not drop data tables.
- Loop units execute sequentially by default and can be configured for bounded Tokio
  parallelism (`KernelConfig::with_loop_parallel`).
- Encryption implements AES CFB8, MD5, SHA-256, masking, and date masking, with optional
  tenant key-store lookup.

## License

Non-commercial use is licensed under MIT terms. Commercial use requires a separate
commercial license granted by the maintainer. See [LICENSE](./LICENSE).

To request a commercial license, search for the account `bradwoo8621` on WeChat and include
"request for 南公" in the friend request (GitHub: <https://github.com/bradwoo8621>).
