# Storage Backends and Migrations (Phase 2)

Date: 2026-12-30

Status: Implemented (2026-12-30)

Reference Python checkout: `/tmp/watchmen-ref` at pinned commit
`b13e2e34a9656f88c805dd43b33a7dc377a01e8c`.

## Context

Phase 2 of the remaining watchmen parity plan covers checklist section 1:

- Oracle SQL backend — explicitly deferred for now; see
  [`suspend-tasks.md`](./suspend-tasks.md). Upstream findings are retained below for
  when it is resumed.
- Microsoft SQL Server backend
- MongoDB storage backend
- S3, Aliyun OSS and Azure ADLS object-storage backends
- the RDS relational storage adapter (`watchmen-storage-rds`)
- PostgreSQL/MySQL metadata migration SQL for `topics`, `pipelines`, `data_sources`,
  `key_stores`, topic snapshot tables and the remaining metadata tables
- `watchmen-migration` runner/tooling and historical upgrade scripts
- storage capability parity for remaining backends

Current state of the Rust workspace:

- `ng-storage` owns the neutral `Storage`/`StorageOps`/`StorageSession` traits, request
  and criteria AST, schema AST, capability flags and `StorageRegistry`.
- `ng-backend` owns all storage implementations: the shared SQL renderer/storage
  (`src/sql/{dialect,render,storage}.rs`), PostgreSQL and MySQL dialects/drivers behind
  `backend-postgres`/`backend-mysql` features, and the in-memory backend.
- `BackendKind` already contains `Oracle`, `MsSql`, `MongoDb` and `FileSystem`, and
  `storage_resolver`/`meta_backend_kind` already map the corresponding
  `DataSourceType` values, but no factory is registered for them. Object-store
  `DataSourceType` values (`S3`, `Oss`, `Adls`) are rejected by the resolver.
- `migrations/` contains only `postgresql/snowflake-id.sql` and
  `mysql/snowflake-id.sql`; there is no migration runner and no metadata migration SQL.
- `crates/ng-data-kernel/src/metadata_schema.rs` defines six `TableSpec`s used only by
  tests. Several diverge from the upstream DDL (see below).

## Requirements and constraints

1. Follow the module-boundary principle: neutral traits/AST stay in `ng-storage`;
   backend implementations and optional drivers stay in `ng-backend`; the migration
   runner is a separate crate that depends downward on backend primitives. No backend
   SDK is visible to `ng-model`, `ng-storage`, `ng-data-kernel` or `ng-kernel`.
2. Default builds and `--no-default-features` must not pull any new third-party driver
   or SDK. Existing features (`backend-postgres`, `backend-mysql`, `test-support`) and
   their behavior remain unchanged.
3. Preserve existing observable behavior and tests. SQL golden fixtures and the
   existing PostgreSQL/MySQL integration tests must continue to pass unchanged.
4. Production code must be panic-free (typed `StorageError`/`MigrationError` errors).
5. Port upstream observable contracts; every intentional deviation/bug fix must be
   recorded in this document and covered by a test.
6. New/changed code must be covered by genuine tests. Live-server/cloud success paths
   that cannot run in this environment are not mocked or excluded; they are recorded in
   `design-docs/suspend-tasks.md` with resume steps, mirroring the Kafka/RabbitMQ
   precedent.

## Upstream analysis

### Relational SQL layer: `watchmen-storage-rds` + dialect packages

Upstream `watchmen-storage-rds` is the shared SQLAlchemy relational implementation
(`storage_rds.py`, `topic_data_storage_rds.py`, `table_defs.py`,
`topic_table_generate.py`, `types.py`, `sort_build.py`, `dbscript_builder.py`).
`watchmen-storage-{postgresql,mysql,oracle,mssql}` are thin subclasses supplying
dialect syntax, type maps, topic table DDL/reflection and `WhereBuild` compiled literals.
The Rust `ng-backend/src/sql` module is already the counterpart of the RDS layer:
generic rendering/storage (`render.rs`/`storage.rs`) plus dialect implementations.

Contracts already present in Rust: CRUD, find/find_one/page/count/exists, selection,
aggregation/group by/distinct, sort, limit/offset, criteria AST and computed literals,
row locks, transactions/sessions, schema create/alter/drop/index/describe/truncate,
characterization/error-path tests and golden SQL fixtures.

Remaining gaps and dialect differences:

- **Oracle (deferred)**: double-quoted uppercase identifiers; `:1` numbered placeholders; 12c+
  `OFFSET ... ROWS FETCH NEXT ... ROWS ONLY`; `FOR UPDATE`, `FOR UPDATE NOWAIT`,
  `FOR UPDATE SKIP LOCKED`; `LOWER(x) LIKE LOWER(y)`; data types `NUMBER`, `VARCHAR2`,
  `CLOB` (text/JSON/object), `DATE` (date/datetime/time; no native TIME/JSON/BOOLEAN),
  `NUMBER(1)` boolean; DDL `ALTER TABLE t ADD (col type)` / `MODIFY (col type)` (no
  `ADD COLUMN`), `DROP INDEX name` without table, `TRUNCATE TABLE`; reflection from
  `USER_TAB_COLUMNS`/`USER_ALL_TAB_COLUMNS`; computed date functions from upstream
  data-scripts (`year`, `month`, `quarter`, `week`, `weekofmonth`, `weekday`,
  `yeardiff`, `monthdiff`, `datediff`, `movedate`); `IS_EMPTY` is `IS NULL` (Oracle
  treats `''` as NULL); `CONCAT` takes two arguments; no subquery `AS` alias.
- **MSSQL**: `[identifier]` quoting; `@P1` placeholders; `OFFSET ... ROWS FETCH NEXT
  ... ROWS ONLY` requires `ORDER BY` (fallback `ORDER BY (SELECT NULL)`); no
  `FOR UPDATE`/`NOWAIT`; skip-locked uses table hint `WITH (UPDLOCK, READPAST)` placed
  after the table name; `LOWER(x) LIKE LOWER(y)`; types `BIGINT/INT/SMALLINT/TINYINT`,
  `DECIMAL(p,s)`, `NVARCHAR(n)/NVARCHAR(MAX)`, `DATETIME/DATETIME2/DATE/TIME`,
  `TINYINT` boolean; `ALTER TABLE t ADD <col>`, `DROP INDEX name ON t`; reflection via
  `SYS.TABLES`/`SYS.COLUMNS`/`INFORMATION_SCHEMA.COLUMNS`; `dbo.*` date functions and
  native `YEAR/MONTH/DAY`/`DATEPART`/`DATEDIFF`/`FORMAT`; `CONVERT` typed literals.
- **JSON**: neither backend has native JSON in upstream; JSON columns are `CLOB`/
  `NVARCHAR(MAX)` with application serialization (`NativeJson` false).
- **Batch insert**: Python Oracle uses driver `executemany` (no multi-row `VALUES`);
  MSSQL supports multi-row `VALUES` but SQL Server limits statements to 1000 rows and
  2100 parameters.
- **Upstream defects to fix intentionally** (not to replicate):
  - Oracle skip-locked ignores sort/offset and uses rownum in `WHERE`;
  - Oracle non-unique indexes use the `u_` name prefix;
  - Oracle `ALTER TABLE ... ADD COLUMN` for raw/aggregation transitions;
  - MSSQL `update_topic_entity` emits invalid `CALL`;
  - topic table DDL swallows all errors;
  - Oracle `CHAR_LENGTH` uses non-existent `IFNULL`; both dialects have `CONCAT`
    higher-arity and sequential date-format replacement bugs;
  - MSSQL `MONTH_DIFF`/`DAY_DIFF` argument order is inconsistent;
  - script builders inline unescaped literals (`TO_DATE` unquoted, quote escaping
    missing, falsy values/null, decimals dropped);
  - reflection comment key mismatch (`COLUMN_COMMENTS` vs `COLUMN_COMMENT`);
  - capability/connection defaults (`host` default port 3306, hard-coded Oracle
    Instant Client directory).
- **RDS free-query API** (`FreeFinder`/`FreePager`/`FreeAggregator` with joins,
  high-order aggregate columns and SQL performance hooks) is not represented in
  `ng-storage` and has no consumer in the currently ported Rust modules. It is
  deferred to the phase that introduces its first consumer (data surface/inquiry) so
  no unused API or fake stub is added now. The RDS CRUD/query/DDL contracts are covered
  by the four SQL dialects.
- **Topic/synonym reflection**: upstream maps reflected columns/indexes to factors and
  index groups (`ask_synonym_factors`). Rust `describe_table` returns `TableSpec`; the
  reflection queries and index metadata needed to derive synonym groups will be
  completed for all four dialects (subject to the existing `TableSpec` shape).

### MongoDB (`watchmen-storage-mongodb`)

- Upstream is PyMongo via SQLAlchemy-like facades: `engine_mongo.py` wraps collections
  with `$expr` criteria, `$set` updates and aggregation pipelines; `storage_mongo.py`
  implements CRUD/find/page/count/distinct/straight aggregation; `where_build.py`
  compiles criteria and computed literals to aggregation expressions;
  `topic_document_generate.py` generates document definitions from topics.
- Documents are flat BSON with nested objects/arrays for JSON factors; the single `ID`
  column is copied to `_id` and stripped on read; decimals use `Decimal128`; dates
  become midnight datetimes (time and list-of-date handling are lossy/broken).
- Upstream problems to fix:
  - empty criteria becomes `{'$expr': None}` in most operations (unfiltered reads/updates
    break); Rust must omit the filter for empty criteria and keep rejecting empty
    criteria on update/delete;
  - transactions and row locks are no-ops/false claims (no sessions); Rust must report
    them unsupported;
  - composite primary keys cannot map to `_id`; Rust must not copy a single column to
    `_id` implicitly (let MongoDB generate `_id`, strip it on read) and keep unique
    constraints as explicit indexes;
  - process-global topic-id directory cache is keyed inconsistently; Rust uses
    `TableRef.name` derived by data-kernel, no global registration map;
  - decimal arithmetic operands are strings; broken `yearDiff` (`'&gt'`),
    `formatDate` (`'input:'`) and date-format table bugs;
  - `LIKE` sends raw regex, conflicting with `ng-storage::eval` (case-insensitive
    literal substring); Rust compiles escaped regex with `i` flag;
  - sort after projection drops sort fields; straight values leak `_id` and ignore
    aliases; multi-column distinct does not deduplicate; `truncate` drops indexes;
    `modified_count` vs matched semantics differ;
  - `find_one` scans the whole collection; page size zero can divide by zero.
- Driver choice: official `mongodb` crate, async mode, optional dependency behind
  `backend-mongodb`. A pure query/pipeline compiler is separated from the executor so
  exact BSON documents/pipelines are unit-tested without a server.

### Object storage (`watchmen-storage-s3`, `-oss`, `-adls`)

- Shared model: one JSON object per row under a table directory; rows are serialized
  with upstream `serialize_to_json` semantics (date/time/datetime ISO strings, decimal
  number/string threshold) and no compression/application encryption.
- Key layouts:
  - S3: `{s3_prefix}/{directory}/{id_}` or `{s3_prefix}/{directory}/{filename
    template}`; optional `storage_class=oos` custom endpoint/SigV4 quirks.
  - OSS: `{directory}/{id_}.json` or optional `YYYY/MM/DD/{directory}/{id_}.json`.
  - ADLS: `{file_system}/{directory}/{id_}` through DFS REST API.
- Auth/config:
  - S3: explicit keys or IAM/default chain; endpoint/region parameters.
  - OSS: access key id/secret, endpoint, bucket, OSS HMAC-SHA1 signing.
  - ADLS: `auth_type` = `sas` (SAS token), `key` (shared account key) or default
    credential; file system/container; `https://{account}.dfs.core.windows.net`.
- Operation support upstream:
  - S3: insert (put), delete by key, find_by_id, find by listing metadata with only
    equality/order predicates against metadata (not row data), count, straight values
    (returns full key), limited list, truncate prefix, schema DDL no-ops; updates and
    most lookups unsupported; `get_object` swallows all errors as `None`.
  - OSS: insert, delete by id, find_by_id, truncate prefix; all other reads/writes
    unsupported.
  - ADLS: insert, delete by id, find_by_id; missing file raises instead of `None`;
    truncate/find/update unsupported.
- Shared upstream bugs to fix intentionally:
  - S3 by-id operations treat id as full key; missing prefix renders `"None/..."`;
    `hour`/`minute`/`sec` template values use `%Y`; empty criteria matches nothing;
    `get_object` returns `None` on transient/auth errors; `find` may return `None`
    entries; `find_limited` ignores criteria/sort.
  - OSS date-directory lookup/delete uses current date so yesterday's rows are
    unreachable; truncate prefix has no trailing slash/date and can match siblings.
  - ADLS create-file uses character length instead of UTF-8 bytes and leaves partial
    files on failure; directory creation is dead code.
  - global mutable topic-id directory map is not tenant/datasource scoped; paths are
    not sanitized (`..`, absolute prefixes, collisions).
  - inconsistent shaper behavior across providers; provider errors are swallowed.
- Rust abstraction fit: `BackendKind` needs `S3`/`Oss`/`Adls` variants and resolver
  mapping; `StorageConfig` already carries endpoint/host/credentials/bucket/database and
  params.

### Migrations and metadata schema

- Upstream has no migration runner or version ledger. Dialect packages ship
  `meta-scripts/<version>/*.sql`, `data-scripts/<version>/*.sql` and
  `tenant-scripts/<version>/*.sql` for the supported SQL dialects.
- Script ordering is applied externally by shell/CI: natural version directory order,
  lexicographic filename order, meta then data scripts. Scripts are non-idempotent and
  mix DDL, seed DML and stored routines/functions; MySQL uses `DELIMITER` blocks and
  MSSQL uses `GO` batches.
- Data scripts install the date helper functions (`year`, `month`, `week`,
  `weekofmonth`, `quarter`, `weekday`, `yeardiff`, `monthdiff`, `datediff`,
  `movedate`, `drop_indexes_on_topic_changed`) already referenced by the Rust
  PostgreSQL/MySQL dialect renderers. Applying them is an operational requirement.
- `watchmen-migration/v15.x-to-v16` is a Python-on-Python data upgrade with legacy
  schema rewrites; it is explicitly out of scope. The Rust migration tool targets
  Python watchmen (current pinned schema) → Rust `ng`, where the schema is the same
  and no data transformation is needed.
- Upstream runtime `table_defs.py` (104 SQLAlchemy tables) and SQL meta-scripts drift;
  the scripts are the canonical physical schema. Rust `metadata_schema.rs` currently
  defines only six tables and diverges from them:
  - `topics`: name length 255 vs 64, description text vs varchar(1024), audit
    nullability, version nullability, missing unique `(name, tenant_id)` and secondary
    indexes.
  - `pipelines`: name length 255 vs 128, boolean column types, audit/version
    nullability, missing indexes.
  - `data_sources`: port/username/password/name lengths, nullability, indexes.
  - `key_stores`: key_type length, params JSON vs PostgreSQL varchar(1024), audit
    nullability.
  - Snapshot tables are named `topic_snapshot_schedulers`/`topic_snapshot_job_locks` in
    Rust services/specs, while upstream creates `snapshot_schedulers`/
    `snapshot_job_locks`; types/nullability/indexes and the unique key
    `(tenant_id, scheduler_id, process_date)` also differ.
  - No definitions exist for the remaining metadata tables.

## Selected design

### Crate and feature layout

Follow the existing backend pattern instead of creating one crate per backend: all
storage backends stay in `ng-backend` behind optional features, so they share the
private SQL renderer/storage and the `StorageRegistry` integration point without
exposing internals. The intended isolation from the master plan (no SDK in core builds)
is achieved by optional dependencies and Cargo features.

| Crate | Feature | New optional dependencies | Contents |
|---|---|---|---|
| `ng-backend` | `backend-mssql` | `tiberius` | MSSQL dialect (`sql/mssql.rs`), schema DDL/reflection, driver |
| `ng-backend` | `backend-mongodb` | `mongodb` | BSON/aggregation compiler, Mongo storage executor/factory |
| `ng-backend` | `backend-s3` | `reqwest`, `hmac`, `sha2`, `quick-xml` | S3 REST client (SigV4), object storage adapter |
| `ng-backend` | `backend-oss` | (reuse) + `sha1` | OSS REST client (HMAC-SHA1), adapter |
| `ng-backend` | `backend-adls` | (reuse) | ADLS Gen2 DFS REST client, adapter |
| `ng-migration` (new crate) | — | `ng-backend` | embedded script manifest, script splitter, ledger runner, `ng-migrate` binary |

- Root `ng` re-exports the new features (`backend-mssql`,
  `backend-mongodb`, etc.) with none enabled by default; `register_builtin_backends` registers every
  feature-enabled factory, including object-store factories and Mongo.
- SQL dialect modules compile under `#[cfg(any(feature = "...", test))]` like the
  existing ones, so `cargo test --no-default-features` still tests all SQL rendering
  without drivers.
- Oracle backend/driver/scripts are deferred to a suspended task (see
  [`suspend-tasks.md`](./suspend-tasks.md)).
- Object-store providers use a shared internal `ObjectStore` trait
  (`put/get/delete/delete_prefix/list`) and `HttpTransport` trait with a `reqwest`
  implementation; tests use a fake transport/object store and local HTTP server,
  exercising real URL/signing/XML/JSON logic without cloud credentials.
- `ng-migration` exposes a library API and a small `ng-migrate` binary. It depends on
  `ng-backend`'s new public raw-script executor abstraction (`RawSqlConnection` trait +
  dialect connection builders) instead of duplicating driver plumbing.

### SQL dialect extensions and MSSQL

Extend `SqlDialect` with narrow hooks that preserve existing PostgreSQL/MySQL SQL
byte-for-byte:

- `render_from_table(table, hints/lock)`: default current `quote_table`; MSSQL injects
  `WITH (UPDLOCK, READPAST)` for `RowLock::ForUpdateSkipLocked`.
- `render_subquery_alias(name)`: default `AS {name}` (reserved for future dialects
  such as Oracle, which disallows `AS`).
- `apply_order_fallback(request)`: MSSQL adds `ORDER BY (SELECT NULL)` when
  pagination is requested without sort.
- `empty_expression`, `blank_expression`, `render_like` (existing), `insert_mode` /
  `max_insert_rows`/`max_bind_params`: MSSQL multi-row chunked to <=1000 rows and
  <=2000 parameters; PG/MySQL unchanged single multi-row statement.
- `render_schema` and `parse_describe_table` overrides per dialect (already trait
  methods).

Dialect semantics (MSSQL):

| Aspect | MSSQL |
|---|---|
| Identifiers | bracketed `[name]` with `]` escaped |
| Placeholders | `@P1`, `@P2` |
| Pagination | `OFFSET n ROWS FETCH NEXT m ROWS ONLY` / `FETCH FIRST m ROWS ONLY`, with mandatory `ORDER BY (SELECT NULL)` fallback |
| Locks | RowLock/NoWait unsupported; SkipLocked via `WITH (UPDLOCK, READPAST)` |
| LIKE | `LOWER(left) LIKE LOWER(right)` |
| Empty/blank | current `CONCAT(x,'')` semantics |
| JSON | NVARCHAR(MAX) + application JSON (`NativeJson=false`) |
| Computed date funcs | upstream names + `dbo.*` where required, native `YEAR/MONTH/DAY`, `DATEPART`, `FORMAT`, `CONVERT` literals; fix `MONTH_DIFF`/`DAY_DIFF` argument order to match Rust `eval` semantics |
| DDL | `BIGINT/INT/SMALLINT/TINYINT`, `DECIMAL(p,s)`, `NVARCHAR(n)/NVARCHAR(MAX)`, `DATETIME2/DATE/TIME`, `TINYINT` bool; `ADD <col>`, `DROP INDEX name ON table` |
| Reflection | `SYS.TABLES`/`SYS.COLUMNS`/`INFORMATION_SCHEMA.COLUMNS`; `NVARCHAR(MAX)`→Json/Text, numeric→Number, date/time families mapped |

Capability matrix (only flags corresponding to actual Rust APIs; `Savepoints` is
advertised only where upstream/engine supports transactions with savepoints but no
savepoint API exists yet, so it stays consistent with existing PG/MySQL usage):

| Capability | PG | MySQL | MSSQL | MongoDB | S3/OSS/ADLS |
|---|---|---|---|---|---|
| Transactions | Y | Y | Y | N | N |
| Savepoints | Y | N (current) | N | N | N |
| RowLock / NoWait | Y / Y | Y / Y | N / N | N / N | N / N |
| SkipLocked | Y | Y | Y (UPDLOCK/READPAST) | N | N |
| SchemaCreate/Alter/Drop/Truncate | Y | Y | Y | Create/Drop/Truncate/Indexes; Alter/Reflect N | Truncate only |
| SchemaReflect | Y | Y | Y | N | N |
| Distinct/Projection/GroupBy/Aggregates | Y | Y | Y | Y | Y (client-side) |
| Criteria In/Like/Computed* | Y | Y | Y | Y (server-side) | Y (client-side eval) |
| SortMultiple/OffsetPagination/BatchInsert | Y | Y | Y (chunked) | Y | Y (client scan) |
| NativeJson | Y (jsonb/json) | Y | N | Y (BSON) | N |
| QueryHints | N (current) | Y | N | N | N |

Driver notes:

- MSSQL: `tiberius` async `Client` behind a connection mutex/pool; `@P1` parameters;
  autocommit default for non-session ops, transaction sessions via `BEGIN
  TRANSACTION`/`COMMIT`/`ROLLBACK`; typed binding/decoding for decimal/datetime/date/
  time/bit/nvarchar; JSON text stored/read as NVARCHAR(MAX).
- Implements `StorageFactory`, `Storage`, `StorageOps`, `StorageSession`, and
  `health_check`; `storage_resolver`/`storage_config_from_data_source` map
  MSSQL `DataSourceType` (already stubbed) to this factory.

### MongoDB backend

- Module `ng-backend/src/mongo` split into:
  - `bson_codec`: `Row`/`Value` ↔ BSON document conversions. Maps:
    `Null`→Null, `Bool`→Bool, `Int`→Int64, `Decimal`→Decimal128 (error on overflow),
    `String`→String, `DateTime`→BSON DateTime (UTC), `Date`→BSON DateTime at midnight
    UTC (documented lossy parity with upstream; read back as `DateTime`), `Time`→String
    `HH:MM:SS[.fff]` (documented deviation because BSON has no time type),
    `Object`/`Array`→native BSON documents/arrays recursively. `_id` is stripped from
    reads; documents are inserted without `_id` unless the row explicitly contains an
    `_id` column (no implicit single-ID copy).
  - `compiler`: pure function from `FindRequest`/`CountRequest`/`UpdateRequest`/
    `DeleteRequest`/`PageRequest`/`Insert`/`SchemaChange` to Mongo `Document`s and
    aggregation pipelines. Criteria compile to `$expr` with `$and`/`$or`, preserving
    Rust `eval` semantics for `IsEmpty`/`IsBlank`/`IN`/`LIKE` (escaped regex with `i`
    flag) and computed literals; empty criteria omits `$match` (matches all rows).
    `Find` pipeline order: match → sort → skip/limit → project (sort fields never lost);
    selection/projection returns exactly requested aliases; distinct uses `$group`
    including multi-column; straight aggregate queries use `$group` with group key and
    aggregate accumulators; page/count use separate count pipeline and clamped page.
  - `storage`: `MongoStorage`/factory using cloneable `mongodb::Client` and per-op
    collection calls; implements `StorageOps`, `Storage`:
    - `find/find_one/page/count/exists` via compiler; `find_one` limits to 2 and
      returns `TooManyRows` for >1 like SQL.
    - `insert`/`insert_many` with ordered inserts and returned inserted count.
    - `update` executes `update_many` with `$set`, returns matched/modified count as
      defined by Mongo contract (documented: returns matched count via `matched_count`
      or `modified_count`; choose `modified_count`? — selected: return matched count
      from `UpdateResult::matched_count` when available, falling back to
      `modified_count`, so no-op updates still report affected rows matching SQL).
    - `delete` executes `delete_many`, returns deleted count.
    - schema: `CreateTable` creates collection + indexes (unique/non-unique) from
      `TableSpec`; `CreateIndex`/`DropIndex` use collection index APIs; `DropTable`
      drops collection; `Truncate` uses `delete_many({})` preserving indexes;
      `AlterTable`/`describe_table` return `UnsupportedCapability` (no upstream
      equivalent; explicit capability flags false). Primary-key columns become a
      unique compound index when present (fixing upstream single-`_id` bug).
    - capability flags exactly match the matrix above; transactions/locks/savepoints
      unsupported (`begin` returns typed `UnsupportedCapability`).
- Config: `StorageConfig` maps `database`/params into `mongodb::options::ClientOptions`
  (URI from `params["url"]` or host/port/credentials/database); support `auth_source`,
  `replica_set`, `tls` params; reject malformed/missing database with typed errors.
- Optional feature `backend-mongodb`; `register_builtin_backends` registers
  `MongoStorageFactory` when enabled.

### Object storage backends

- Common module `ng-backend/src/object`:
  - `ObjectStore` trait with `put(key, bytes) -> Result<(), StorageError>`,
    `get(key) -> Result<Option<Vec<u8>>, StorageError>`,
    `delete(key) -> Result<bool, StorageError>`,
    `delete_prefix(prefix) -> Result<u64, StorageError>`,
    `list(prefix, continuation, max_keys) -> Result<ListPage, StorageError>`.
    `ObjectMeta { key, size, last_modified, etag, storage_class }`.
  - `ObjectStorage` implementing `Storage`/`StorageOps`:
    - key layout: `{prefix}/{table.name}/{id}{suffix}` where `table.name` is the
      `TableRef` name from data-kernel (replacing upstream process-global
      topicId→topicName map); path segments validated (no empty/`.`/`..`/absolute),
      namespace not used; provider-specific config from `StorageConfig.params`
      (`s3_prefix`, `filename` template with `${column}`/date placeholders fixed to
      correct `%H`/`%M`/`%S`, `date_directory`, `.json` suffix).
    - Row serialization uses `serde_json` with `Value` semantics already matching
      `DateTimeEncoder` (ISO date/time/datetime, decimal safe-number/string threshold).
      Missing `id_`/`id` on insert returns typed error.
    - `find`/`find_one`/`page`/`count`/`exists`/selection/sort/distinct evaluate against
      deserialized rows using `ng-storage::eval` and `compute_page`/`page_offset`
      (empty criteria matches all rows, fixing upstream empty-criteria false).
      `update`/`delete`: implemented by scanning matching objects and rewriting/deleting
      them through the store; documented as an intentional enhancement over upstream's
      unsupported update/delete-criteria (the only trait contract is criteria-based).
      `insert_many` writes each object in key order and returns count; partial failure
      returns typed error with keys attempted.
    - schema: `Truncate` deletes prefix and returns count; `CreateTable`/`AlterTable`/
      `DropTable`/`CreateIndex`/`DropIndex`/`describe_table` return
      `UnsupportedCapability` (upstream treat insert target schema as implicit/no-op;
      object store promises no DDL). Capability flags reflect this (only truncate and
      client-side query flags).
    - `health_check` performs a bounded list/HEAD-equivalent and maps auth/connection
      failures to `StorageError::Backend`/`Connection`.
  - Providers:
    - `S3ObjectStore`: `reqwest` + SigV4 (SHA-256/HMAC) over `HttpTransport`; supports
      path-style/virtual-host and custom endpoint/region; explicit keys from config or
      `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`; optional
      `storage_class` header and `oos` SigV4 checksum behavior; ListObjectsV2 with
      continuation token parsed via `quick-xml`; GetObject 404 → `Ok(None)`, other
      non-2xx → typed error (fixing upstream swallow); DeleteObject idempotent 404 → 0;
      DeleteObjects/batch or per-key delete for prefix.
    - `OssObjectStore`: `reqwest` + OSS HMAC-SHA1 signature; endpoint/bucket config;
      object keys `.json` with optional date directory; same XML list and error
      mapping; prefix delete uses list + batch/individual delete.
    - `AdlsObjectStore`: ADLS Gen2 DFS REST (`PUT` create file, `PATCH` append/flush
      with UTF-8 byte length, `GET`, `DELETE`, list with continuation); auth types
      `sas`, `key` (shared-key HMAC-SHA256), and `client_credentials` via Azure AD
      token endpoint using `reqwest` from env/config params (documented replacement for
      Python `DefaultAzureCredential`, which has no portable Rust equivalent); 404 →
      `Ok(None)` for get/find, delete missing → 0; no partial file left on failure
      (best-effort delete on failed append/flush).
    - `BackendKind` gains `S3`, `Oss`, `Adls`; resolver maps `DataSourceType::S3` etc.;
      `StorageConfig` from data source maps name→bucket/container, host→endpoint/region,
      username/password→credentials, params→provider options (`s3_prefix`, `filename`,
      `storage_class`, `region_name`, `auth_type`, `account_key`, `sas_token`,
      `date_directory`).
- Features: `backend-s3`, `backend-oss`, `backend-adls`. Shared HTTP/signing module
  compiled when any of them or `test` is enabled; provider modules behind their own
  features (signing/test fixtures compile in test builds).

### Migrations and metadata schema

Scope is **Python watchmen → Rust `ng` migration** plus fresh Rust installs; the
upstream `watchmen-migration/v15.x-to-v16` (Python v15 → v16 upgrade) pack is out of
scope and will not be ported.

- Python → Rust compatibility model: Rust `ng` uses the same upstream metadata schema
  and data-script helper functions as the pinned Python watchmen release. Therefore no
  data transformation is required; the migration tool must:
  1. Bootstrap a fresh database by applying the embedded upstream `meta` then `data`
     scripts in manifest order (creating metadata tables, indexes, seed rows and date
     helper functions used by computed-literal queries).
  2. Adopt an existing Python watchmen database (`adopt`/`baseline` command): run a
     read-only preflight that verifies the expected upstream metadata tables/columns
     (including `snapshot_schedulers`/`snapshot_job_locks`) and data-script functions
     exist, then record all embedded scripts as applied in the ledger without
     executing DDL. If preflight finds missing pieces, report the exact missing
     tables/columns/functions and fail with an actionable error; the operator can run
     the Python-side scripts to reach the pinned release before adopting, or run
     `migrate` to apply missing scripts when the database is empty/partial.
  3. Because Rust `metadata_schema.rs` and services align to the upstream schema
     (including snapshot table names), an adopted Python database works unchanged
     with Rust; no rename/data-copy step is generated.
- New crate `crates/ng-migration`:
  - Embedded script sets copied from the pinned reference:
    - `postgresql` meta-scripts + data-scripts (all historical version dirs, ordered)
    - `mysql` meta-scripts + data-scripts
    - `mssql` meta-scripts + data-scripts (used when the MSSQL backend is enabled)
    Oracle scripts/resources are deferred with the Oracle backend.
    A checked-in manifest (`manifest.rs` or generated at build time by a build script
    from the resource dirs) records dialect, phase, semantic version, script filename,
    relative order and SHA-256 checksum. Scripts are embedded with `include_str!` so the
    crate/binary is self-contained; duplicate numeric prefixes are ordered by explicit
    manifest order (natural version components then filename lexical) just like
    upstream shells.
  - Dialect-aware statement splitter:
    - PostgreSQL: batch execution (multi-statement allowed in a transaction);
    - MySQL: honors `DELIMITER` directives and sends stored routines as single
      statements, ignores comments;
    - MSSQL: `GO` batch separators.
  - Runner:
    - ledger table `ng_schema_migrations(dialect, phase, script_id, version, checksum,
      applied_at, execution_ms)` (primary key `(dialect, phase, script_id)`); created
      if absent before applying; checksum mismatch on an applied script returns
      `MigrationError::ChecksumMismatch`; missing applied rows are applied in manifest
      order.
    - phases applied in order: `meta`, `data`.
    - per-dialect advisory lock around migration (PG `pg_advisory_lock`, MySQL
      `GET_LOCK`, MSSQL `sp_getapplock`) to avoid concurrent migrators.
    - transactional execution where supported: PostgreSQL wraps each script in a
      transaction; MSSQL wraps each script in a transaction; MySQL DDL implicit
      commits are executed statement-by-statement with ledger recorded only after the
      whole script succeeds, and failed script reports statement index and leaves
      partial DDL for operator recovery (documented, no silent swallowing).
    - API commands: `migrate`, `status`, `verify`, `adopt`, `dry_run`; `ng-migrate`
      binary accepts `--dialect`, connection config (reusing `StorageConfig`
      environment/file conventions), `--phase`, `--adopt`, `--dry-run`.
  - Raw SQL access: `ng-backend` gains a public, minimal `RawSqlConnection` trait
    (`execute_batch`/`execute`/`query_rows`) and dialect-specific constructors/pool
    builders reused by `ng-migration`; no raw SQL is added to `ng-storage`.
- Metadata schema alignment (`ng-data-kernel/src/metadata_schema.rs`):
  - Rename Rust snapshot tables to upstream names `snapshot_schedulers` and
    `snapshot_job_locks` (update `ng-kernel/src/topic_snapshot/service.rs` and tests).
  - Align six `TableSpec`s with upstream script definitions: column widths/nullability,
    version nullability, indexes and unique keys (including
    `(tenant_id, scheduler_id, process_date)` for job locks, and removing the extra
    `frequency` column from the unique key). Where PG/MySQL upstream DDL differs
    (e.g. `process_date` timestamp vs date, `row_count` bigint vs int, `key_stores`
    params CLOB/varchar vs JSON), neutral `ColumnSpec` uses the common canonical type
    and each SQL dialect renderer maps it (documented per-column).
  - Add a parity test/fixture asserting the six specs' columns/keys match the
    corresponding upstream script definitions (parsed or golden expected data), and
    that migration application creates tables matching the specs' observable columns.
  - Remaining metadata tables are covered by embedded migration scripts; `TableSpec`
    definitions are added only when a Rust service needs programmatic creation, to
    avoid a second source of truth.

### Intentional deviations and bug fixes

All confirmed intentional fixes are listed in the sections above; summary:

- SQL: propagate DDL errors; fix MSSQL `CALL`; fix date-format translation, concat
  arity, date-diff argument order; parameterized/bound SQL only (never inline
  literals); MSSQL batch chunked; `FOR UPDATE` unsupported on MSSQL and
  `UPDLOCK, READPAST` used for skip-locked.
- Mongo: no implicit `_id` copy/composite key; empty criteria matches all; no fake
  transactions/locks; lossless-enough date/time encoding documented; `$expr` semantics
  aligned with Rust `eval` (LIKE/empty/IN); pipeline order match→sort→limit→project;
  proper multi-column distinct; `truncate` preserves indexes; matched-count update
  semantics.
- Object stores: explicit `TableRef`-based key layout with sanitized segments and
  deterministic date directories; typed errors instead of `None`/swallow; empty criteria
  matches all; client-side full criteria via `ng-storage::eval`; criteria-based
  update/delete/scan; UTF-8 byte lengths for ADLS; idempotent delete missing → 0.
- Migrations: ledger/checksum/advisory lock/adopt/dry-run and fail-fast errors added
  (upstream had none); metadata/data scripts embedded verbatim with explicit ordering;
  six metadata `TableSpec`s aligned, snapshot table names corrected, and existing
  Python watchmen databases adopted via read-only preflight without DDL replay.

## Rejected alternatives

1. **One new crate per backend (`ng-storage-mssql`, etc.)** as sketched in the master
   plan. Rejected because the shared SQL renderer/storage and `StorageRegistry`
   integration are private to `ng-backend`; splitting would require extracting another
   shared SQL crate and would make new backends inconsistent with existing PG/MySQL.
   Feature-gated modules in `ng-backend` give the same dependency isolation with less
   churn.
2. **Heavy cloud SDKs (`aws-sdk-s3`, Azure SDK, OSS SDK) in default or `ng-backend`.**
   Rejected for build weight, offline build friction and testability; a small
   transport/signing layer over `reqwest` keeps behavior explicit and verifiable with
   local/fake transports. Full boto3/Azure default credential chains are not portable;
   explicit/environment credentials and Azure client-credentials are supported instead
   (documented parity deviation).
3. **Reusing `Storage` trait for migrations (raw SQL on `ng-storage`).** Rejected
   because `ng-storage` must stay neutral and cannot own driver connections/scripts;
   the raw executor belongs in `ng-backend` and is consumed by `ng-migration`.
4. **Generating a single consolidated metadata schema instead of embedding historical
   scripts.** Rejected because the embedded script set is the canonical schema used by
   Python watchmen, and replaying it on a fresh database keeps Rust/Python schema
   parity; the ledger plus `adopt` command lets existing Python databases be adopted
   safely without re-running DDL.
5. **Copying upstream bugs for byte-for-byte SQL parity** (broken `IFNULL`, invalid
   `CALL`, unescaped script literals, silent error swallowing). Rejected per project
   rules; fixes are documented and tested.
6. **Implementing Mongo transactions with replica-set sessions or faking locks.**
   Rejected: capability must reflect reality; transactions/locks stay unsupported
   until a concrete requirement exists.

## Failure modes and operational requirements

- **Driver/runtime environment**: MSSQL requires SQL Server 2012+ (2016 SP1+ if
  upstream date data-scripts using `CREATE OR ALTER` are used); MongoDB
  requires a reachable server/database; object stores require valid credentials and
  network. Connection/auth failures map to typed `StorageError::Connection`/`Backend`
  with backend context, never panics.
- **Migrations**: non-idempotent upstream scripts are guarded by the ledger; a failed
  script in a dialect without transactional DDL (MySQL) can leave partial DDL —
  the runner reports the failing statement and never records the script as applied;
  checksum changes to applied scripts are rejected; concurrent runners are serialized
  by advisory locks; `adopt` is read-only and requires a backup/verified Python
  schema; operators should take backups before `migrate` on existing data.
- **Data-scripts/date functions**: SQL computed-date criteria depend on helper
  functions installed by `data` migration scripts; missing functions surface as backend
  query errors. Deployment docs/README must state the required migration phases.
- **Object-store partial failures**: `insert_many`/prefix delete can partially complete;
  errors list the failing key/prefix. S3/OSS XML parsing rejects malformed responses.
  Path segments are validated to prevent traversal/collision.
- **Mongo type semantics**: `Date` becomes midnight `DateTime` and `Time` becomes a
  string on read (BSON limitation); documented in the design and parity notes.
- **Coverage exceptions**: live MSSQL/Mongo/S3/OSS/ADLS success paths cannot run
  without external services/credentials in this environment; those paths are recorded
  in `design-docs/suspend-tasks.md` with env-gated test skeletons and resume steps,
  while all renderers/compilers/splitters/signers adapters are covered by pure/fake
  transport tests.

## Testing strategy

1. **SQL dialects**: extend `SQL/tests.rs`/golden fixtures with exact SQL assertions per
   dialect for CRUD, criteria/operators, computed/date functions, sort, pagination,
   locking/hints, batch insert chunking, schema DDL/alter/index/drop/truncate,
   reflection query + parse, identifier quoting and capability gating; existing
   PG/MySQL golden fixtures unchanged. `storage_tests.rs` fake executor coverage for
   dialect-specific orchestration (MSSQL chunks, lock/order fallback).
2. **Drivers**: unit test connection config/DSN mapping, type binding/decoding helpers
   and error mapping using driver-agnostic/row fixtures where possible; env-gated live
   integration tests mirroring `tests/sql_integration.rs` using
   `NG_TEST_MSSQL_URL` (skip only when unset, documented in suspend-tasks).
3. **Mongo**: pure compiler tests asserting exact BSON documents/pipelines for every
   request/criteria/computed op, codec round-trips and error paths; fake executor
   adapter tests for call sequencing/result decoding; env-gated live tests via
   `NG_TEST_MONGODB_URL` exercising CRUD/schema/indexes/aggregation/distinct.
4. **Object stores**: unit tests for key layout/path validation/serialization/filtering
   against `ng-storage::eval`/pagination; fake `ObjectStore` tests for full `Storage`
   behavior; fake `HttpTransport` tests asserting exact method/path/query/headers/
   signature/body and XML parsing for S3/OSS/ADLS; local HTTP server tests for signer
   vectors and error/404/5xx mapping. Live cloud tests are env-gated and documented as
   suspended.
5. **Migrations**: manifest ordering/checksum tests; splitter unit tests for MySQL
   `DELIMITER`, PostgreSQL multi-statement, MSSQL `GO`; runner tests
   against local PostgreSQL/MySQL (`NG_TEST_POSTGRES_URL`/`NG_TEST_MYSQL_URL`):
   fresh apply, repeat no-op, checksum tamper rejection, `adopt` preflight success/
   missing-table failure, dry-run, failure reporting, concurrent lock, and verification
   that all metadata `TableSpec` columns exist after apply.
6. **Matrix**: `cargo test`, `cargo test --no-default-features`,
   `cargo test --all-features`, `cargo clippy --workspace --all-targets --all-features`,
   and `cargo llvm-cov` 100% lines/functions/branches for new/changed code (with
   documented external-service exceptions).

## Implementation milestones

1. **SQL extension + MSSQL**: `SqlDialect` hooks; MSSQL dialect,
   schema/reflection, capability matrix, driver, factory/resolver registration,
   raw-sql executor; tests/golden fixtures. (Oracle deferred.)
2. **MongoDB**: BSON codec, compiler, storage/factory, feature wiring, resolver,
   tests.
3. **Object storage**: common object abstraction + HTTP/signing + S3/OSS/ADLS clients,
   `ObjectStorage`, resolver mapping, tests.
4. **Migrations + metadata alignment**: embed scripts/manifest, `ng-migration` runner +
   binary, PG/MySQL integration tests, metadata schema alignment and snapshot table
   rename, docs updates/suspend-task entries.

## Implementation notes (2026-12-30)

- Oracle backend/driver/scripts remain deferred; see [Suspended Tasks](./suspend-tasks.md).
- MongoDB: `SchemaAlter` is reported as supported because the shared capability enum maps
  index create/drop to `SchemaAlter`; column deltas are schemaless no-ops and index
  creation/drop are real operations. Computed date criteria use `$dateAdd`,
  `$dateFromParts`, `$toDate` and `$switch`, requiring MongoDB 5.0+.
- Object storage: an optional `suffix` config parameter overrides the provider default
  key suffix; update/delete are implemented by prefix scan and object rewrite/delete.
- Migrations: upstream PostgreSQL/MSSQL `meta/18.1.5/00003-user_group_metrics.ddl.sql`
  unconditionally dropped `user_groups.metric_ids`, which does not exist on a fresh
  install; the embedded copy guards this with `DROP COLUMN IF EXISTS` (MySQL script was
  already guarded). The embedded scripts otherwise match the pinned reference. The full
  migration flow is verified live against PostgreSQL in a disposable schema; MySQL/SQL
  Server live apply remain in [Suspended Tasks](./suspend-tasks.md).
- Metadata specs: the six `ng-data-kernel` specs now match upstream table names/columns/
  indexes (including `snapshot_schedulers`/`snapshot_job_locks` and their unique keys);
  services/tests referencing the old `topic_snapshot_*` names were updated.

## Checklist impact

Covers checklist section 1 items 1-10; records intentionally deferred sub-capabilities
(RDS free-query API until its first consumer; Mongo transactions/locks unsupported by
design; full cloud default credential chains replaced by documented credential
modes). `README.md` module map, `design-docs/README.md` index and
`design-docs/suspend-tasks.md` are updated as milestones land.
