# Suspended Tasks

Date: 2026-12-28

Status: Suspended (awaiting environment / user decision)

## 1. Kafka / RabbitMQ live-broker test paths

### Background

The schema and error-path behavior of the Kafka and RabbitMQ connectors is implemented in
the Rust workspace and covered by unit/integration tests. The success paths that require a
live Kafka or RabbitMQ broker remain uncovered because the local environment currently has
neither broker running nor Docker images available for them (only `postgres:18.3-trixie`
exists locally, and outbound image registry access is unavailable).

Per the project testing rules in `CLAUDE.md`, these paths are not mocked or excluded with
fake tests, and no coverage exclusions were added.

### Affected code

- `crates/ng-kernel/src/surface/connectors.rs`
  - Kafka success path in `consume_kafka_once`: metadata lookup (`list_topics`), partition
    client creation, stream consumption, trigger handling, and successful return
    (around lines 136-175 and loop success line 108).
  - RabbitMQ success path in `RabbitmqConnector::run_once`: connection/channel setup,
    queue/exchange declare, queue bind, `basic_consume`, delivery handling/ack, and
    successful return (around lines 207-273 and loop success line 192).
- `crates/ng-kernel/src/writer/builtin.rs`
  - `KafkaExternalWriter::run` after successful producer creation: topic partition
    selection, partition client creation, message produce, and success return
    (around lines 204-224).

Existing tests cover validation errors, refused-address connection failures, and other
non-broker branches.

### Resume criteria and steps

Resume when local Kafka and RabbitMQ brokers are available (installed services or Docker
images). To finish this task:

1. Start local Kafka and RabbitMQ instances (for example via Docker).
2. Add environment-gated live integration tests (e.g. using broker URL env variables) that
   create a topic/queue, produce/send trigger messages, consume them through
   `KafkaConnector` / `RabbitmqConnector`, and exercise `KafkaExternalWriter::run`.
3. Assert real broker behavior and verify the previously uncovered lines and functions in
   `cargo llvm-cov --workspace --tests`.
4. Do not fake broker behavior, skip failure paths, or add coverage exclusions.

## 2. Oracle SQL backend (dialect, driver, scripts)

### Background

The Oracle storage backend (Oracle SQL dialect, schema DDL/reflection, driver,
data-scripts and metadata migration scripts) was explicitly deferred by user decision
on 2026-12-30 during Phase 2 design review. No Oracle database or runtime client is
available in the local environment, and the remaining Phase 2 scope is focused on
MSSQL, MongoDB, object storage and Python→Rust migrations.

### Affected code

None implemented yet. Deferred checklist item:

- `porting/remaining-watchmen-parity-checklist.md` section 1: Oracle SQL backend
  (dialect, DDL, CRUD, locks, pagination, capabilities).

Reference upstream packages: `watchmen-storage-oracle`, plus Oracle meta/data scripts
under `watchmen-storage-oracle`. The completed upstream analysis is retained in
`design-docs/storage-backends.md` (Oracle sections labelled deferred) for resumption.

### Resume criteria and steps

Resume when the user prioritises Oracle support and an Oracle test environment
(database and runtime client for the chosen driver) is available. To finish:

1. Add Oracle dialect/DDL/reflection/lock/pagination/computed-date rendering to
   `ng-backend` behind an optional `backend-oracle` feature following the design doc.
2. Implement the Oracle driver (e.g. `oracle` crate; ODPI-C runtime needs Oracle
   Instant Client) and register the factory/resolver mapping.
3. Embed Oracle data/meta scripts in `ng-migration`.
4. Add golden SQL tests, env-gated live integration tests (`NG_TEST_ORACLE_URL`) and
   coverage verification; document any environment-only uncovered success paths here.

## 3. MSSQL live-server success/error response paths

### Background

The MSSQL SQL dialect, schema/reflection rendering, config/DSN parsing, value
binding/decoding and factory are implemented in `ng-backend` behind the
`backend-mssql` feature and covered by unit tests. Live query execution paths that
require a running SQL Server instance are not covered locally because no SQL Server
service or container is available in the current environment.

### Affected code

- `crates/ng-backend/src/sql/driver/mssql.rs`
  - `map_mssql_error` server-error arm (requires a server `TokenError` response).
  - `fetch_with`, `execute_with`, `execute_many_with` query/execute round trips;
    `MsSqlExecutor::fetch/execute/execute_many`, `MsSqlSession` live session methods,
    `MsSqlExecutor::begin` live transaction start, and `health_check`.
  - `connect()` success path with TLS/login and `trust_cert_ca` file loading.
- `tests/sql_integration.rs` `mssql_storage_smoke_when_url_provided` (runs only when
  `NG_TEST_MSSQL_URL` is set) and the M1 raw-connection live test.

### Resume criteria and steps

Resume when a SQL Server 2012+ (2016 SP1+ for date helper scripts) test instance is
available. To finish:

1. Start a SQL Server container/service and set `NG_TEST_MSSQL_URL` (for example
   `mssql://sa:Password@localhost:1433/test?encrypt=false`).
2. Run `cargo test --workspace --all-features` to exercise the smoke/raw tests.
3. Add a live test that triggers a server error to cover the `TokenError` mapping arm.
4. Verify the uncovered lines listed above with `cargo llvm-cov --workspace --tests`.
5. Do not fake server responses, skip failure paths, or add coverage exclusions.

## 4. MongoDB live-server integration paths

### Background

The MongoDB BSON codec, aggregation/expression compiler, storage adapter, factory and config
parsing are implemented and unit-tested without a server. Success paths that require a live
MongoDB server (4.x/5.0+ for `$dateAdd`/`$dateFromParts` used by computed date criteria) and
MongoDB error response branches were not exercised locally because no MongoDB service or
container is available.

### Affected code

- `crates/ng-backend/src/mongo/storage.rs`: live find/aggregate/insert/update/delete/schema
  operations, `health_check`, command/write error mapping (`map_mongo_error` branches), and
  collection/index creation.
- `tests/backend_live.rs` `mongodb_live_smoke_when_url_provided` (runs only when
  `NG_TEST_MONGODB_URL` is set).

### Resume criteria and steps

Resume when a MongoDB server is available. Set `NG_TEST_MONGODB_URL` (including a test
database) and run:

1. `cargo test --workspace --all-features` to exercise the live smoke test.
2. Add live tests for aggregation pipelines (criteria/computed expressions, distinct,
   aggregates, pagination), index uniqueness constraint mapping, duplicate-key errors and
   schema create/drop/truncate.
3. Verify remaining uncovered live paths with `cargo llvm-cov --workspace --tests`.
4. Do not fake server responses, skip failure paths, or add coverage exclusions.

## 5. Object storage cloud live paths (S3 / OSS / ADLS)

### Background

The common object-store abstraction, key layout, client-side query adapter, S3 SigV4, OSS
HMAC-SHA1, ADLS SharedKey/SAS/client-credentials signing, XML/JSON list parsing and provider
factories are implemented and tested with fake transports. Real cloud success paths and
provider-specific error responses were not exercised because no cloud credentials/endpoints
are available.

### Affected code

- `crates/ng-backend/src/object/{s3,oss,adls}.rs`: live HTTP request success paths and
  provider error mapping, and `ReqwestTransport` against real endpoints.
- `tests/backend_live.rs`: `s3_live_smoke_when_env_provided`,
  `oss_live_smoke_when_env_provided`, `adls_live_smoke_when_env_provided`.

### Resume criteria and steps

Resume when test buckets/containers are available. Set the matching environment variables
documented in `tests/backend_live.rs` (`NG_TEST_S3_*`, `NG_TEST_OSS_*`, `NG_TEST_ADLS_*`) and:

1. Run `cargo test --workspace --all-features` to execute the object smoke tests.
2. Verify live signature/authentication, prefix pagination, delete-prefix, and 403/404/5xx
   error mapping.
3. Verify uncovered live paths with `cargo llvm-cov --workspace --tests`.
4. Do not fake cloud behavior, skip failure paths, or add coverage exclusions.

## 6. MySQL and SQL Server live migration apply paths

### Background

`ng-migration` embeds upstream PostgreSQL/MySQL/SQL Server metadata and data scripts and
implements the ledger, splitter, advisory lock, adopt preflight and runner. The full
migration flow is verified live against PostgreSQL using a disposable schema. Live MySQL
migration apply cannot run in this environment because the provided MySQL user only has
privileges on the shared `ng_test` database (no `CREATE DATABASE`), and no SQL Server service
is available. Faker-runner unit tests cover splitter/ledger/adopt/checksum/rollback logic
for all three dialects.

### Affected code

- MySQL/SQL Server script splitting and live execution paths in
  `crates/ng-migration/src/runner.rs`, `preflight.rs` queries, and
  `crates/ng-migration/tests/` live tests (PostgreSQL live test exists; add
  MySQL/SQL Server equivalents).

### Resume criteria and steps

Resume when a disposable MySQL database (`NG_TEST_MYSQL_URL` pointing at a dedicated
database or an account with `CREATE DATABASE`) and a SQL Server 2016 SP1+ instance are
available. Then:

1. Add live tests mirroring `crates/ng-migration/tests/postgres_live.rs` for MySQL and SQL
   Server (fresh apply, repeat no-op, adopt preflight, checksum tamper, cleanup).
2. Verify all embedded scripts apply cleanly and preflight passes on the fresh schema;
   record any further upstream script fixes needed.
3. Record results and close this task.
