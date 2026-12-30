# Shared Infrastructure: Utilities, Cache Manager, and Settings

Date: 2026-12-29

Status: Implemented (2026-12-29)

## Context

Phase 1 of the remaining watchmen parity plan (`porting/remaining-watchmen-parity-plan.md`)
ports the shared infrastructure used by every later subsystem:

- `watchmen-utilities` — array, datetime, JSON, numeric, string, value-expression, MDC,
  and logging helpers;
- `watchmen-data-kernel` cache package — `cacheout`-based named caches, `InternalCache`,
  `CacheService`, and the domain caches;
- kernel/meta settings and bootstrap helpers — cache heartbeat settings, meta-storage
  construction, Snowflake generator selection, and the super-admin principal.

Reference Python checkout: `/tmp/watchmen-ref` at pinned commit
`b13e2e34a9656f88c805dd43b33a7dc377a01e8c`.

## Requirements and constraints

1. New shared crates/modules must follow the module-boundary principle: `ng-utilities`
   owns generic helpers and must not depend on `ng-model`, `ng-storage`, or kernel types;
   `ng-data-kernel` cache code may depend on `ng-model`/`ng-storage` but not on higher
   layers; settings/bootstrap stays in `ng-data-kernel` and injects the
   `StorageRegistry` rather than depending on `ng-backend`.
2. Existing behavior used by already-ported pipeline code must not change.
3. Port upstream semantics where they are observable contracts; record intentional
   deviations below.
4. Every new function/branch must be covered by genuine tests (100% lines/functions/
   branches across new code). Python-only runtime helpers are mapped or documented as
   not applicable rather than stubbed.
5. Heartbeat loops that call metadata services are deferred to Phase 4 when those
   services exist. Phase 1 lands the generic cache infrastructure, registered named
   caches, typed caches for models that already exist, `CacheService` facade, and cache
   settings. No TODO stubs are added.

## Upstream analysis

### 1. `watchmen-utilities` (`packages/watchmen-utilities/src/watchmen_utilities/`)

| Python module | Lines | Responsibility | Rust target |
|---|---:|---|---|
| `array_helper.py` | 246 | `ArrayHelper` fluent list wrapper: flatten, map/filter/find/first/reduce/distinct/difference/group_by/join/sort/to_map | `ng_utilities::array_helper` |
| `datetime_helper.py` | 688 | Naive date/time parsing/formatting/truncation/arithmetic, year/month diffs, field getters, `DateTimeEncoder` | `ng_utilities::datetime_helper` |
| `json_helper.py` | 49 | JSON serialize with `DateTimeEncoder`; empty-aware deserialize | `ng_utilities::json_helper` |
| `numeric_helper.py` | 38 | numeric instance check, decimal parsing | `ng_utilities::numeric_helper` |
| `string_helper.py` | 17 | blank detection | `ng_utilities::string_helper` |
| `value_expression.py` | 271 | empty checks, typed equality/ordering between dynamic values (numeric/time/date/bool/string) | `ng_utilities::value_expression` |
| `mdc.py` | 26 | context-local key/value map for logging | `ng_utilities::mdc` |
| `logger.py`, `log_filter.py` | 93 | Python logging init + MDC filter | mapped onto `tracing` configuration helper: `ng_utilities::logging` |
| `pydantic_helper.py` | 60 | Python pydantic conveniences | not ported — Rust uses serde/toml structs |
| `event_loop_helper.py` | 29 | asyncio `run` wrapper | not ported — Rust uses tokio directly |

Observable contracts to preserve:

- `is_blank`: `None`, empty string, or whitespace-only string are blank; non-string
  scalars are converted to string first; Python `str.strip()` semantics are Unicode
  whitespace, matching Rust `str::trim`.
- `is_decimal` / `try_to_decimal`: `None` and non-parsable values are not numeric;
  strings and numbers parse to `BigDecimal`; numeric values round-trip through decimal
  text.
- `DateTimeEncoder` decimal encoding: integral values within
  `±999_999_999_999_999` become JSON integers; non-integral values within that range
  become JSON floats; values outside the range become JSON strings. Dates/times are ISO
  strings. This is the same rule already implemented by `ng_model::Value::Serialize`.
- `is_date` / `is_time` / `is_date_plus_format`: input is reduced to digits (and `+`),
  format candidates are filtered by the upstream length rule (`is_suitable_format`,
  including `%Y` +2 and `%z` +3 and `%f` when length > 14), then parsed in list order;
  `is_date_plus_format` returns the matching format string.
- Date/time utilities operate on naive `chrono::NaiveDate` / `NaiveDateTime` /
  `NaiveTime`. Timestamps (`allow_timestamp`) use the local timezone like Python
  `datetime.fromtimestamp(value, tz=None)`.
- `truncate_time`, `to_last_day_of_month`, `last_day_of_month`, `year_diff`,
  `month_diff`, `get_year/month/half_year/quarter/week_of_year/week_of_month/day_of_month/day_of_week`,
  `to_yesterday`, `to_previous_week` (Sunday-based), `to_previous_month`, all `move_*`
  functions, `move_date`, `date_might_with_prefix`.
- `translate_date_format_to_memory` maps `Y y M D h H m s W w B b p` to Python/chrono
  `%` directives using the same character-to-directive table.
- `value_expression`: empty means null/empty string/empty list/empty object; typed
  equality with bool/integer/float/decimal/string/date/datetime/time coercion; ordering
  helpers return `(can_compare, Option<result>)`; time comparisons ignore microseconds
  and date comparisons ignore time-of-day, matching upstream.
- `ArrayHelper` method semantics, including `reduce` (no seed: first element as
  accumulator, empty returns seed/None; with seed applies to all), `difference` returns
  the original list when the other list is empty, `first` returns first matching
  transformed value, `join` skips `None` entries, `to_map` last duplicate key wins.

### 2. Cache package (`packages/watchmen-data-kernel/.../cache/`)

- `cacheout` is pinned at `^0.16.0`. The base `Cache` is a FIFO ordered-dict cache
  (not LRU): `maxsize` default 256 (0 means unbounded); setting an existing key removes
  and re-inserts it at the newest end; inserting a new key when full evicts expired
  entries first and then the oldest entries until below `maxsize`; `get` does not change
  order; optional global/per-entry TTL; expired entries are purged on `get`/`has`/
  `evict`, while `keys()`/`values()`/`len()` copy the raw mapping (an expired entry may
  still be visible until purged).
- `CacheManager` stores named caches; `setup` replaces all caches; `configure` creates
  or reconfigures one; unknown lookups raise.
- Eleven named caches and maxsizes:
  `TOPIC_BY_ID` 512, `TOPIC_BY_TENANT_AND_NAME` 512, `TOPIC_SCHEMA_BY_ID` 512,
  `TOPIC_ENTITY_HELPER_BY_ID` 512, `PIPELINE_BY_ID` 1024, `PIPELINE_BY_TOPIC_ID` 512,
  `DATA_SOURCE_BY_ID` 64, `DATA_STORAGE_BUILDER_BY_ID` 64, `EXTERNAL_WRITER_BY_ID` 16,
  `TENANT_BY_ID` 32, `KEY_STORE_BY_TYPE` 32.
- `InternalCache` is a no-op facade when `KERNEL_CACHE` is disabled: `put`/`remove`/`get`
  return `None`, `keys`/`values` are empty, `clear` does nothing.
- `PipelineCache` uses `PIPELINE_BY_ID` + `pipeline_by_topic_cache`; `put` fires
  `on_pipeline_removed` for an existing pipeline, invalidates the by-topic entry for the
  incoming pipeline's topic, and fires `on_pipeline_added`; `remove` invalidates the
  removed pipeline's topic; `clear` clears both caches and fires `on_cache_cleared`
  even when empty. Listeners are de-duplicated by identity.
- `PipelineByTopicCache`: `None` means not loaded, empty list means declared no
  pipelines; `put` returns the previous list (or empty list in Rust's existing API).
- `TopicCache`: by id, by `{tenantId}-{name}`, schema by id, entity helper by id;
  `put` removes entity helper and refreshes all other entries; `remove` also clears the
  pipeline-by-topic entry for the topic id; `clear` clears all four caches and
  pipeline-by-topic.
- `DataSourceCache`: by id + storage builder by id; replacing an existing data source
  invalidates its builder; `remove` clears both; `clear` in upstream clears only by-id
  (bug, see below).
- `KeyStoreCache`: key `{tenantId}-{keyType}`; `declare_not_existing` stores a sentinel;
  `get` returns `(hit, Option<KeyStore>)`; `remove`/`clear`/`all`.
- `ExternalWriterCache` and `TenantCache`: simple by-id caches (models do not exist in
  Rust yet).
- `CacheService`: accessors for pipeline, topic, pipelines-by-topic, data-source,
  external-writer, tenant, key-store; `clear_all()` clears each high-level cache.
- `heart_beat_on_*` functions re-read each cached entity via metadata services, removing
  deleted entities and replacing entries whose `lastModifiedAt` or `version` is newer.
  `cache_heart_beat` starts a daemon thread at import time when
  `KERNEL_CACHE_HEART_BEAT` is true, sleeps `KERNEL_CACHE_HEART_BEAT_INTERVAL` seconds,
  and restarts itself recursively in `finally`.

### 3. Settings and bootstrap

- `watchmen-data-kernel/common/settings.py` `KernelSettings`: `KERNEL_CACHE`,
  `KERNEL_CACHE_HEART_BEAT`, `KERNEL_CACHE_HEART_BEAT_INTERVAL`, date formats, AES
  defaults, `IGNORE_DEFAULT_ON_RAW`, topic-storage sync flags, Trino switch.
- `watchmen-meta/common/settings.py` `MetaSettings`: super admin identity, meta-storage
  connection settings, Snowflake worker settings, AES settings, package version.
- `ask_meta_storage`, `ask_snowflake_generator`, `ask_super_admin`,
  `ask_cache_enabled`, `ask_cache_heart_beat_enabled`, `ask_cache_heart_beat_interval`
  read module-level settings populated from environment variables at import time.

## Selected design

### Part A — `crates/ng-utilities`

New workspace crate `ng-utilities` (no dependency on model/storage/kernel crates).
Dependencies: `bigdecimal`, `chrono`, `indexmap`, `serde`, `serde_json`, `thiserror`,
`tokio` (task-local MDC), `tracing`. Exposed through root facade as
`ng::utilities` (`pub use ng_utilities as utilities;`).

1. `string_helper`:
   - `is_blank<T: Display>(text: Option<T>) -> bool`, `is_not_blank<T: Display>(...)`.
   - `Display` covers `&str`, `String`, integers, floats, and `BigDecimal` like Python's
     `str(text)` coercion.
2. `numeric_helper`:
   - `is_numeric_instance`, `is_decimal`, `try_to_decimal` over `ExpressionValue`.
   - **Intentional deviation:** float inputs are converted through their decimal text
     (`value.to_string()`) in both `is_decimal` and `try_to_decimal`. Upstream
     `try_to_decimal` calls Python `Decimal(float)` directly (binary expansion), while
     `is_decimal` uses `str(float)`; this is inconsistent and produces
     `1.19999999999999995559...` for `1.2`. Rust uses the decimal text consistently.
     `BigDecimal` has no NaN/Infinity representation, so non-finite floats/text parse as
     `None` (upstream Python `Decimal` accepts them).
3. `array_helper`:
   - User decision: the Python fluent/chaining wrapper is not needed; provide idiomatic
     Rust functions rather than an `ArrayHelper<T>` chain type:
     `distinct`, `distinct_by`, `difference`, `difference_by`, `group_by`, `to_map`,
     `join_non_none`, `reduce`, `first_mapped`, and `flatten` over a typed
     `ArrayEntry<T> { Scalar(T), List(Vec<ArrayEntry<T>>) }` for mixed scalar/list
     inputs. Standard iterator methods cover map/filter/find/some/every/sort/size.
   - **Intentional improvement:** `distinct` preserves first-occurrence order instead of
     Python's arbitrary `set` order. `group_by` returns an `IndexMap` preserving key
     insertion order. `join_non_none` skips `None` entries like Python without printing
     `"None"`.
4. `datetime_helper`:
   - `DateTimeConstants` constants as `i64`/enum values matching upstream numeric values.
   - `get_current_time_in_seconds()` = local naive now with microseconds truncated.
   - `is_date_or_time_instance`, `truncate_time`, `to_last_day_of_month`,
     `last_day_of_month`, `year_diff`, `month_diff` ported statement-for-statement.
   - `is_time`, `try_to_time`, `is_suitable_format`, `is_date_plus_format`, `is_date`,
     `is_datetime`, `try_to_date`: input tidying removes every character except ASCII
     digits and `+`; format length selection and ordered attempts match upstream.
     Parsing supports the Python `strptime` directive subset used by watchmen formats:
     `%Y %y %m %d %H %I %M %S %f %p %z %b %B %a %A` plus literal characters. `%f` accepts
     1–6 digits (filled to microseconds). Invalid dates/times fail that format and fall
     through to the next candidate. `%Y`/`%y` two-digit year pivot (00–68 → 2000–2068,
     69–99 → 1969–1999) matches Python.
   - `translate_date_format_to_memory` maps each character in the upstream table;
     unmapped characters are left untouched and replacement is single-pass so `%` is not
     re-translated.
   - `get_year`, `get_month`, `get_half_year`, `get_quarter`, `get_week_of_year`
     (Sunday-first `%U` semantics), `get_week_of_month`, `get_day_of_month`,
     `get_day_of_week` (Sunday=1..Saturday=7).
   - `to_yesterday`, `to_previous_week`, `to_previous_month`.
   - `move_year/month/day_of_month/hour/minute/second`, `move_date_or_time`, `move_date`
     with upstream clamp/overflow/wrap behavior for both `NaiveTime` and `NaiveDateTime`;
     invalid command types return `DateTimeError` corresponding to Python `ValueError`.
   - `date_might_with_prefix` returns the value unchanged for an empty prefix and
     formatted `YYYY-MM-DD`, `HH:MM:SS`, or `YYYY-MM-DD HH:MM:SS` with prefix otherwise.
   - Decimal JSON encoding helper `decimal_to_json_value` implementing the
     `DateTimeEncoder` rule above.
5. `json_helper`:
   - `serialize_to_json<T: Serialize>(&T) -> Result<String, JsonError>` compact JSON,
     non-ASCII unescaped (matches `ensure_ascii=False`, `indent=None`). Struct field order
     is preserved; `serde_json::Value` objects use serde_json's map ordering (sorted
     unless the `preserve_order` feature is enabled).
   - `deserialize_from_json(Option<&str>) -> Result<Option<serde_json::Value>, JsonError>`:
     `None` or whitespace-only returns `Ok(None)`; invalid JSON returns `Err`.
   - Chrono types serialize to ISO-8601 strings via their serde impls; decimals follow
     the shared `decimal_to_json_value` rule (same as `ng_model::Value`).
6. `value_expression`:
   - `ExpressionValue` enum: `Null`, `Bool`, `Int`, `Float`, `Decimal`, `String`, `Date`,
     `Time`, `DateTime`, `Array`, `Object` with `From` conversions for primitive Rust
     types and helper constructors. Utilities stay independent of `ng-model`; a
     `From<&ng_model::Value>`/`TryFrom` conversion can be added in the phase that first
     needs it.
   - `is_empty`/`is_not_empty`; `equals_decimal`, `equals_time`, `equals_date`,
     `equals_bool`, `value_equals`, `value_not_equals`; `less_or_equals_*` and
     `greater_or_equals_*` returning `(bool, Option<bool>)`.
   - Numeric coercion compares as `BigDecimal`; string numeric parsing uses
     `numeric_helper`; date/datetime compares by date with time truncated; time compares
     with microseconds zeroed; bool accepts `1/0`, `true/false`, `t/f`, `yes/no`, `y/n`
     (case-insensitive) like upstream.
7. `mdc` and `logging`:
   - `mdc_put/get/remove/clear` operate on a context-local map. When inside an
     `mdc_scope(future)` (tokio task-local), the map is per-task; outside an async scope
     it falls back to a thread-local map. Nested/spawned tasks inherit only when wrapped
     with `mdc_scope`.
   - `logging` exposes `LogLevel` (FATAL/ERROR/WARN/INFO/DEBUG), `LoggerSettings` with
     upstream field names/defaults and `from_env` reading `LOGGER_*` variables, and
     `log_level_to_tracing` mapping FATAL/ERROR→ERROR, WARN→WARN, INFO→INFO, DEBUG→DEBUG.
     Rotating-file handler and Python formatter strings are host tracing configuration
     responsibilities and are not replicated.

Python `pydantic_helper` and `event_loop_helper` are not ported.

### Part B — Cache manager and caches in `ng-data-kernel`

New modules under `crates/ng-data-kernel/src/cache/`:

1. `cache.rs` — generic FIFO cache:
   - `Cache<K, V>` with `IndexMap<K, CacheSlot<V>>` guarding a `Mutex`/`RwLock`;
     `CacheSlot` holds value and optional expiry deadline. `K: Clone + Eq + Hash`,
     `V: Clone`.
   - `CacheOptions { maxsize: usize, ttl: Option<Duration> }` (default maxsize 256,
     ttl None). `maxsize == 0` means unbounded.
   - `new(options)`, `configure(options)` (updates settings, does not proactively evict),
     `put(key, value) -> Option<V>`, `put_with_ttl(key, value, ttl)`,
     `get(&key) -> Option<V>`, `remove(&key) -> Option<V>`, `clear()`, `keys()`,
     `values()`, `all()`, `len()`, `contains`, `evict_expired()`. Expired entries are
     removed on `get`/`contains`/`evict_expired`; `keys`/`values`/`all`/`len` copy the
     raw mapping like cacheout. Setting an existing key removes and re-inserts it at the
     newest end. Inserting a new key when full first purges expired entries, then pops
     oldest entries until below `maxsize`.
   - Injectable `CacheClock` trait (`now(&self) -> Duration`/`Instant`) with
     `MonotonicClock` default for deterministic TTL tests.
2. `manager.rs` — `CacheManager`:
   - Thread-safe named cache registry with pending (untyped) and bound entries.
     `setup_definitions(&[(name, options)])` replaces all; `define(name, options)` adds a
     pending definition; `configure(name, patch)` creates/updates pending or bound
     options; `register(name, cache)` binds a typed cache; `get_typed::<K, V>(name) ->
     Result<Arc<Cache<K, V>>, CacheError>` lazily binds a pending definition or returns a
     `TypeMismatch` for incompatible types; `names()`, `options(name)`, `clear_all()`.
   - Cache names and upstream maxsizes are exported as constants and
     `default_cache_options()` for all eleven upstream names. Typed mismatch on lookup
     returns `CacheError::TypeMismatch`.
3. `internal_cache.rs`:
   - `InternalCache<K, V>` wraps `Option<Arc<Cache<K, V>>>`. Disabled instances are
     constructed with `None` (when `CacheSettings.enabled == false`) and perform no-ops
     returning `None`/empty; enabled instances delegate. Unlike Python, the enabled flag
     is fixed at construction from validated settings instead of re-reading a global on
     every call.
4. Domain caches:
   - `PipelineCache`/`PipelineByTopicCache`: refactor existing implementations to use
     `InternalCache` (and `PipelineCache::new()` continues to create an isolated enabled
     pair with upstream maxsizes so existing tests and services are unchanged).
     `PipelineCache::from_caches(...)` allows shared/global usage; `CacheService` owns an
     `Arc<PipelineCache>` shared by `PipelineService::with_cache_service`. Existing
     listener API and existing Rust put/remove event behavior are preserved.
   - `TopicCache`: by-id, by-tenant-and-name (`{tenantId}-{name}`), schema-by-id
     (`TopicSchema`), with `put/get/get_by_name/get_schema/remove/all/clear`. `put`
     builds the schema before mutating any cache so an invalid topic leaves caches
     untouched (improvement over upstream partial mutation).
     Entity-helper cache slot (`TOPIC_ENTITY_HELPER_BY_ID`) is registered in the named
     manager now; the typed wrapper method is added when the Rust entity-helper type
     lands in a later phase.
   - `DataSourceCache`: by-id and builder cache (`DataSourceId -> ResolvedStorage`),
     `put` invalidates builder when an existing entry is replaced, `remove` clears both,
     and `clear` clears both (intentional fix of upstream's incomplete clear).
   - `KeyStoreCache`: `{tenantId}-{keyType}` key; typed sentinel
     `enum KeyStoreEntry { Found(KeyStore), Missing }`; `get` returns
     `KeyStoreLookup::{Hit(Option<KeyStore>), Miss}`; `all` returns only real
     `KeyStore` values (fixing upstream returning sentinel strings from `all`).
   - `ExternalWriterCache` / `TenantCache` and `TOPIC_ENTITY_HELPER_BY_ID` typed wrappers
     are deferred until their models/types land in Phases 3/4; the named caches are
     already registered with upstream maxsizes so no configuration work is left behind.
5. `service.rs` — `CacheService`:
   - Constructed from `CacheSettings` (`CacheService::new(settings)`), owning the
     `CacheManager` configured with the eleven named caches and typed handles for
     pipeline, pipeline-by-topic, topic, data-source, key-store caches; builds disabled
     `InternalCache`s when caching is off.
   - Accessors `pipeline()`, `pipelines_by_topic()`, `topic()`, `data_source()`,
     `key_store()`, `manager()`, and `clear_all()` clearing all high-level caches.
     External-writer/tenant accessors arrive with their models.
   - No process-global singleton: services receive `Arc<CacheService>` (or construct
     isolated caches); a binary bootstrap can create one shared instance. This avoids
     hidden global state between tests and matches the crate's injectable style.
   - Existing `PipelineService` keeps its `PipelineCache::new()` default; add
     `PipelineService::with_cache_service(Arc<CacheService>)` so future wiring can share
     the service caches without breaking current callers.
6. Heartbeat:
   - Phase 1 adds `CacheSettings` validation and documents the six upstream heartbeat
     sequences in the Phase 4 task list. No heartbeat loop is started in Phase 1 because
     the metadata update services (topic/pipeline/data-source/external-writer/tenant)
     and their `find_by_id` APIs are Phase 3/4 work; avoiding stub loops keeps code
     covered and TODO-free. Phase 4 will implement the loop with tokio interval tasks,
     cancellation, logging, and no recursive restart.

### Part C — Settings and bootstrap in `ng-data-kernel`

1. Extend `config::AppConfig` with three new `#[serde(default)]` sections, keeping
   existing `[snowflake_id]` behavior unchanged:
   - `[cache]` `CacheSettings { enabled: true, heartbeat_enabled: true,
     heartbeat_interval_seconds: 60 }`. Validation rejects interval == 0.
   - `[meta_storage]` `MetaStorageSettings` mirroring upstream defaults:
     `type = "mysql"` (`DataSourceType`), `username = "watchmen"`,
     `password = "watchmen"`, `host = "localhost"`, `port = 3306`,
     `name = "watchmen"`, `echo = false`, `ssl = false`, `ssl_ca = ""`,
     `ssl_client_cert = ""`, `ssl_client_key = ""`, `sid = ""`.
     `to_storage_config()` maps to `ng_storage::StorageConfig` using
     `DataSourceType` → `BackendKind` (`postgresql`/`snowflake`→PostgreSQL,
     `mysql`→MySQL, `oracle`, `mssql`, `mongodb`); unsupported types return
     `DataError::InvalidConfig`. Connection fields map to host/port/username/password/
     database(name)/namespace? (name is database; namespace remains from params), plus
     params for echo/ssl/sid when set.
   - `[super_admin]` `SuperAdminSettings { tenant_id: "1", user_id: "1",
     user_name: "imma-super", nick_name: "IMMA Super" }`. `principal()` returns
     `Principal` with tenant/user/name and `role = Some("superadmin")`; `nick_name` is
     kept in settings (upstream model field) and not added to `Principal` until the
     auth model phase.
2. Environment overrides:
   - `AppConfig::from_toml_str`/`from_path` remain pure (file only).
   - `AppConfig::load_default()` reads `NG_CONFIG` path (existing behavior) and then
     applies environment overrides using upstream variable names:
     `KERNEL_CACHE`, `KERNEL_CACHE_HEART_BEAT`, `KERNEL_CACHE_HEART_BEAT_INTERVAL`,
     `META_STORAGE_TYPE`, `META_STORAGE_USER_NAME`, `META_STORAGE_PASSWORD`,
     `META_STORAGE_HOST`, `META_STORAGE_PORT`, `META_STORAGE_NAME`,
     `META_STORAGE_ECHO`, `META_STORAGE_SSL`, `META_STORAGE_SSL_CA`,
     `META_STORAGE_SSL_CLIENT_CERT`, `META_STORAGE_SSL_CLIENT_KEY`,
     `META_STORAGE_SID`, `SUPER_ADMIN_TENANT_ID`, `SUPER_ADMIN_USER_ID`,
     `SUPER_ADMIN_USER_NAME`, `SUPER_ADMIN_USER_NICKNAME`.
   - Explicit environment variable beats ng.toml value; unset variable keeps file
     value; absent both uses default. Invalid boolean/integer/enum env values return a
     `DataError::InvalidConfig` naming the variable. Boolean parsing accepts
     `true/false/1/0/yes/no/on/off` case-insensitively (pydantic-compatible).
   - Precedence is implemented and tested in a pure function
     `apply_env_overrides(&mut AppConfig, &impl Fn(&str) -> Option<String>)` so tests
     do not mutate global environment.
3. Bootstrap module (`crates/ng-data-kernel/src/bootstrap.rs`):
   - `super_admin_principal(&SuperAdminSettings) -> Principal`.
   - `create_meta_storage(&StorageRegistry, &MetaStorageSettings) -> Result<Arc<dyn
     Storage>, DataError>` using `to_storage_config()` and `registry.create()`; registry
     absence/factory errors map to `DataError::Storage`.
   - `build_id_generator(Arc<dyn Storage>, &SnowflakeIdConfig) -> Result<Arc<dyn
     IdGenerator>, DataError>` choosing `WorkerSlotGenerator` or `PrefetchIdGenerator`
     by `generation_mode` (existing Snowflake design in
     `design-docs/snowflake-id-generation.md` remains authoritative).
   - Cache settings helpers: `CacheSettings::validate()`, `cache_enabled`,
     `heartbeat_enabled`, `heartbeat_interval()` (Duration).
4. `ng.toml` gains commented/documented default sections for `[cache]`,
   `[meta_storage]`, `[super_admin]` so the single config file documents all defaults.
5. Root facade `src/lib.rs` re-exports `ng_utilities as utilities`.

## Suspected problems in upstream and intentional improvements

1. **Inconsistent float-to-decimal conversion** between `is_decimal` (`str(float)`)
   and `try_to_decimal` (`Decimal(float)` binary expansion). Rust unifies on decimal
   text.
2. **`ArrayHelper.distinct` uses `set()`**, producing arbitrary order and raising on
   unhashable items; Rust preserves first-occurrence order and uses explicit equality.
3. **`ArrayHelper.join`** converts non-strings with `str()` and skips `None`; Rust
   models this for `Option<T>` so no silent `"None"` text is produced.
4. **`is_date`/`is_time` strip all non-digit/non-`+` characters**, so formats with
   literal separators (e.g. `%Y-%m-%d`) can never match tidied input. Rust keeps the
   same tidy/length rules for parity and documents this limitation; literal separators
   are only usable when parsing via chrono directly.
5. **`DateTimeEncoder` converts non-integral decimals within range to float** (lossy
   for high-precision decimals near the boundary). Preserved for wire parity with
   existing `ng_model::Value` serialization.
6. **`month_diff`/`year_diff` approximate month/year arithmetic** has special cases for
   last-day-of-month and negative year differences. Ported verbatim with Python-generated
   golden cases rather than simplified, to avoid changing rule outcomes.
7. **cacheout `keys()/values()` include expired entries** until purged. Preserved in
   `Cache` raw queries; explicit `evict_expired()` exists for maintenance.
8. **`DataSourceCache.clear` fails to clear the builder cache** (upstream only clears
   by-id). Rust `clear` clears both; `remove`/`put` behavior matches upstream.
9. **`KeyStoreCache` uses the cache key string as a sentinel value** (`declare_not_existing`
   stores the key itself); `all()` can therefore return sentinel strings mixed with
   `KeyStore` objects. Rust uses a typed `Found`/`Missing` entry and `all()` returns only
   real entries.
10. **`cache_heart_beat` catches exceptions and recursively calls itself in `finally`**,
    with no shutdown path and a daemon thread started at import. Rust will not start
    threads at import; Phase 4 implements a cancellable tokio loop using
    `CacheSettings`.
11. **Global singleton caches and import-time storage/Snowflake construction** make
    configuration implicit and tests order-dependent. Rust uses explicit
    `CacheService`/`Arc` injection and `StorageRegistry` passed to bootstrap helpers.
12. **`InternalCache` reads `ask_cache_enabled()` dynamically**, so behavior can change
    mid-flight if settings mutate. Rust snapshots the setting when constructing the
    cache service.
13. **`ask_snowflake_generator` builds a global holder at import** and reads env vars
    through pydantic. Rust keeps the existing explicit generator constructors and adds
    `build_id_generator` returning `Arc<dyn IdGenerator>`; config stays in ng.toml with
    documented env overrides.

## Rejected alternatives

1. **Put utilities inside `ng-data-kernel`** instead of a new `ng-utilities` crate:
   couples base helpers to storage/kernel concepts and contradicts the workspace layout
   plan; a base crate keeps later subsystems (dqc, indicator, inquiry) able to depend on
   utilities without pulling data-kernel.
2. **Skip array helpers and rely only on Rust iterators**: rejected for the helpers that
   have no direct std equivalent (`distinct_by`, `difference`, `group_by`, `to_map`,
   `join_non_none`, `flatten`); implemented as idiomatic free functions instead of a
   Python-style fluent wrapper (user decision).
3. **Implement LRU or HashMap-based cache**: changes upstream eviction behavior (FIFO
   ordered map) or makes eviction deterministic order impossible; rejected in favor of
   `IndexMap` FIFO.
4. **Process-global cache singletons** (`OnceLock<CacheService>`): simpler call sites,
   but hidden state, config-at-first-access race, and cross-test interference; explicit
   injection with optional shared `Arc` is chosen.
5. **Keep `value_expression` coupled to `ng_model::Value`**: would make `ng-utilities`
   depend on the model crate, violating the module-boundary principle; a utility-owned
   `ExpressionValue` avoids the dependency.
6. **Port pydantic Settings/BaseModel and asyncio helpers**: Python-runtime specifics
   with no Rust analogue; serde/toml settings structs and tokio cover the same needs.
7. **Replicate cacheout entirely** (memoize, get_many wildcard filters, LRU/LFU/MRU/RR
   classes): upstream only uses base `Cache` + `CacheManager` setup/configure/lookup;
   additional policies are not required by any watchmen module.
8. **Full env-var compatibility without ng.toml**: upstream is env-only, but this
   project's single configuration file is ng.toml; supporting both with env-over-file
   precedence preserves deployment compatibility while keeping one documented config.

## Failure modes and operational requirements

- Invalid config (interval 0, bad env value, unsupported meta storage type) fails fast
  with `DataError::InvalidConfig`; startup must surface it.
- Env override parsing is pure/testable; malformed values never silently fall back.
- Caches are bounded by upstream maxsizes; `maxsize == 0` disables eviction, so startup
  validation should avoid accidental 0 unless intentionally unbounded.
- Cache synchronization uses `parking_lot` mutexes/rwlocks, so lock access never panics
  on poisoning (consistent with the project panic-free production code rule).
- TTL uses an injectable clock; production default is monotonic time to avoid wall-clock
  jumps.
- MDC async scope: spawned tokio tasks do not inherit MDC unless wrapped; documented as
  a behavioral difference from Python contextvar propagation helpers.
- Disabling cache (`[cache] enabled = false` / `KERNEL_CACHE=false`) makes all
  `InternalCache` operations no-ops; services must remain correct by loading from
  storage, matching upstream.

## Testing strategy

1. **Utilities parity**: unit tests per module; Python-generated golden fixtures for
   `datetime_helper` parsing/moving/diffs and `value_expression` comparison matrix
   (run upstream Python modules with Python 3.9 and embed/record expected results).
   Boundary cases: empty/blank, odd formats, leap years, month-end clamping, 2-digit
   year pivot, timezone `+`/`Z` parsing, decimal thresholds, bool coercion, empty
   containers, duplicate keys in `to_map`.
2. **Cache manager**: FIFO eviction order, re-set moves to newest, `maxsize == 0`,
   lowering `maxsize` at configure, TTL expiry with fixed clock, expired entries still
   returned by raw keys/values until purge, `CacheManager` setup replace/configure/
   type mismatch/unknown name, `InternalCache` enabled vs disabled no-op semantics,
   `CacheService` maxsizes and `clear_all`.
3. **Domain caches**: pipeline cache existing tests still pass plus disabled-cache and
   shared-service tests; topic by-id/by-name/schema/invalidation; data source builder
   invalidation and both-clear fix; key-store hit/missing/declared-not-existing/all fix.
4. **Settings/bootstrap**: defaults, TOML parsing, env override precedence and invalid
   values, `MetaStorageSettings::to_storage_config` for each supported/unsupported
   backend, `create_meta_storage` with in-memory/stub registry factories and error
   mapping, super admin principal fields, `build_id_generator` mode selection (with
   in-memory storage fixtures from existing generator tests).
5. **Coverage/clippy**: `cargo test --workspace --all-features`,
   `cargo test --workspace --no-default-features`,
   `cargo clippy --workspace --all-targets --all-features`, and
   `cargo llvm-cov` 100% lines/functions/branches for all new/changed files.

## Checklist impact

Records concrete progress for checklist section 16 "Utility modules from
`watchmen-utilities` not yet covered by Rust helpers" (utilities crate) and section 4
generic cache manager / cache-service lifecycle (manager + `CacheService` facade; cache
heartbeat and invalidation hooks remain Phase 4). Task hub remains paused.
