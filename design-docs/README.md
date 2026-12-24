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
- [Pipeline Feature Parity Checklist](./pipeline-parity-checklist.md) — 371-checkpoint
  Python watchmen vs Rust `ng` audit in checkbox-list form with per-feature test proof,
  Dask equivalence explanation, and functional/code coverage. No `[ ]` gaps remain.
