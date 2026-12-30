# Design Documents

This directory contains design documents for capabilities in `ng`.

Each document records:

- the requirements and constraints;
- the selected design and exact semantics;
- why the design was chosen and what benefits it provides;
- rejected alternatives and the problems or extra costs they introduce;
- failure modes, operational requirements, and testing strategy.

## Index

- [Snowflake ID Generation](./snowflake-id-generation.md) — 41/12/10 Snowflake layout,
  heartbeat worker slots, prefetched ID blocks, and mode switching.
- [Application Configuration](../ng.toml) — single application configuration shared by
  runtime and tests; `[snowflake_id]` holds Snowflake settings with built-in defaults and
  commented keys for values that have no safe default.
- [Workspace Layout and Core Crate Split](./workspace-layout.md) — Phase 0 Cargo
  workspace structure, core crate boundaries, cycle-breaking, and compatibility facade.
- [Shared Infrastructure](./shared-infrastructure.md) — Phase 1 `ng-utilities` crate,
  generic FIFO cache manager and cache service, and settings/bootstrap helpers.
- [Storage Backends and Migrations](./storage-backends.md) — Phase 2 MSSQL SQL
  dialect, MongoDB and S3/OSS/ADLS backends, capability parity, Python→Rust metadata
  migrations and the `ng-migration` runner (Oracle deferred). Implementation plan:
  [Phase 2 plan](./plans/phase-2-storage-backends.md).
- [Suspended Tasks](./suspend-tasks.md) — Tasks intentionally deferred due to unavailable
  environment or out-of-scope decisions (currently live Kafka/RabbitMQ broker test paths).
