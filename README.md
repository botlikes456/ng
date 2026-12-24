# 南公 (NG)

[![license](https://img.shields.io/badge/license-MIT%20%2B%20commercial%20registration-lightgrey)](./LICENSE)

Rust implementation of the core 南公 capabilities: topics, topic data, SQL storage dialects, pipeline compilation, and pipeline execution. It has no runtime dependency on Python.

## Modules

| Module | Description |
|---|---|
| [model](./src/model) | Domain models, values, rows, IDs, triggers, and monitor logs |
| [storage](./src/storage) | Neutral `Storage` traits, criteria/sort/pager AST, schema AST, capabilities, and errors |
| [backend](./src/backend) | SQL renderers and drivers, plus the in-memory backend |
| [data](./src/data) | Topic schema, shapers, table specs, metadata services, encryption, Snowflake IDs, and the storage bridge |
| [kernel](./src/kernel) | Compilation, runtime, actions, monitor log sinks, dispatch scheduling, and external writers |

## Requirements

- Rust with edition 2024 support
- PostgreSQL or MySQL only when using the corresponding SQL backend feature

## Development

```bash
cargo build
cargo test
cargo test --no-default-features
cargo clippy --all-targets --all-features
```

## Architecture

```text
model
  ^        ^
storage   data
  ^         ^
backend     kernel
```

- `model`: domain models, values, rows, IDs, triggers, and monitor logs.
- `storage`: neutral `Storage` traits, criteria/sort/pager AST, schema AST, capabilities, and
  errors.
- `backend`: SQL renderers and drivers, plus the in-memory backend. SQL drivers are direct:
  `tokio-postgres` with `deadpool-postgres`, and `mysql_async`. There is no ORM or query
  builder; `backend::sql::dialect::SqlDialect` owns all dialect-specific SQL generation.
- `data`: topic schema, shapers, table specs, metadata services, encryption, Snowflake IDs,
  and the storage bridge.
- `kernel`: compilation, runtime, actions, monitor log sinks, dispatch scheduling, and
  external writers.

## Features

```toml
default = ["backend-postgres", "backend-mysql"]
backend-postgres = ["dep:tokio-postgres", "dep:deadpool-postgres", "dep:bytes"]
backend-mysql = ["dep:mysql_async"]
test-support = []
```

## Testing

```bash
cargo test
cargo test --no-default-features
cargo clippy --all-targets --all-features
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
