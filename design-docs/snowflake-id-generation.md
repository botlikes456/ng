# Snowflake ID Generation

- Status: Proposed
- Date: 2026-12-24
- Related code: `src/data/internal_id.rs`, `src/data/context.rs`

## 1. Context

`ng` needs a Snowflake ID generator that works in both of these deployment styles:

1. **Long-running processes** (services, workers, batch jobs) that can hold a worker slot and
   emit IDs locally with a heartbeat.
2. **Serverless functions** (for example AWS Lambda, including 1024 or 2048 concurrent
   instances) where processes are frozen between invocations, may be terminated without a
   graceful shutdown event, and cannot rely on a background heartbeat thread.

The original Python watchmen implementation tried three approaches over time:

- competitive worker rows with random worker IDs and a heartbeat thread;
- pre-seeded worker rows with `locked` flags, `FOR UPDATE SKIP LOCKED`, and a serverless
  special case based on `MAX_DATETIME`;
- a remote HTTP ID service (`RemoteSnowflakeGenerator`).

All three have problems for the target scenario:

- The random competitive-worker approach contends badly near saturation and is unsafe when
  a Lambda is frozen while another instance reclaims its worker ID.
- The `snowflake_workers` approach leaks slots forever when a serverless instance never
  receives a shutdown event because `MAX_DATETIME` never expires. It also hardcodes
  `data_center_id = 0` during release, writes a literal `'NOW()'` string in the
  non-serverless update path, and has no owner token, so a stale instance can release a
  slot that now belongs to another instance.
- A remote ID service is an additional always-on service with its own HA requirements.
  Multi-node HA must coordinate worker IDs or last-ID state across nodes; otherwise nodes
  generate duplicate IDs. The whole library is already built on a database, so putting a
  counter in a database table and locking it achieves the same central allocation without
  adding a new service or a new failure domain.

This design keeps two mutually exclusive generation modes and a small optional watermark
for switching between them:

- **Worker-slot mode** ("heartbeat"): each instance owns one of 4096 worker slots and emits
  IDs locally. License is managed by heartbeat and an owner token.
- **Prefetch mode** ("block allocator"): instances claim contiguous ID ranges from a single
  database row and consume them locally. No worker ownership, no heartbeat, no release
  hook.

Both modes produce IDs in the same 63-bit Snowflake layout. They are never used
concurrently inside one ID space; switching requires restarting all instances.

## 2. Preconditions and Non-Goals

### Preconditions

- The clock is monotonic and never moves backwards. Snowflake IDs fundamentally do not
  support a clock rollback; rollback is not handled beyond the existing defensive clamping
  to the last timestamp.
- All dates and date comparisons use UTC.
- Deployments run the required migration/seed scripts. The runtime does **not** create or
  verify seed rows:
  - `snowflake_workers` must contain all 4096 worker rows (0..4095);
  - `snowflake_id_allocator` must contain allocator row `allocator_id = 1`.
- The database supports `FOR UPDATE SKIP LOCKED` for row-level skip-locked scanning
  (PostgreSQL and MySQL 8 are target backends; the in-memory backend ignores locks and is
  used for deterministic tests).

### Non-Goals

- Remote HTTP ID service.
- Concurrent execution of both modes in the same ID space.
- Live migration between modes without restarting all instances.
- Clock rollback recovery or cross-day monotonicity guarantees beyond the "weak by day"
  rule described in Section 6.
- Automatic repair of missing seed data.

## 3. ID Layout

```text
 63                             22 21                        10 9          0
+---------------------------------+---------------------------+------------+
|      timestamp (41 bits)        |    worker_id (12 bits)    | sequence   |
|      milliseconds since epoch   |       0 .. 4095           | 10 bits    |
+---------------------------------+---------------------------+------------+
```

```text
ID = ((timestamp_ms - TWEPOCH) << 22) | (worker_id << 10) | sequence
```

| Field | Bits | Range | Notes |
|---|---:|---|---|
| timestamp | 41 | 0 .. 2^41-1 ms | `TWEPOCH = 1_420_041_600_000` (2015-01-01T00:00:00Z) |
| worker_id | 12 | 0 .. 4095 | 4096 worker slots; no data center bits |
| sequence | 10 | 0 .. 1023 | per worker per millisecond |

The data center field is intentionally removed. Previous watchmen layouts used 2 data
center bits + 10 worker bits. That layout is not compatible with the new 12-bit worker
field: the bit positions of both `worker_id` and `sequence` change. Tests and any code that
decodes IDs must be updated. If historical IDs must still be decoded, that requires a
separate legacy decoder and is out of scope for the new generator.

### Throughput properties

- Per worker: `2^10 = 1024` IDs per millisecond.
- Per millisecond across all 4096 workers: `4096 * 1024 = 4,194,304` IDs/ms
  (about 4.19 billion IDs/s theoretical maximum).
- The low 22 bits have `2^22 = 4,194,304` distinct values per millisecond regardless of
  how they are split between worker and sequence bits. Changing the split changes
  per-worker capacity, not total capacity per millisecond.

## 4. Shared Core and Async API

### 4.1 Shared layout core

Both modes must share one implementation of:

- layout constants (`TIMESTAMP_BITS = 41`, `WORKER_ID_BITS = 12`, `SEQUENCE_BITS = 10`,
  `TWEPOCH`);
- `pack(timestamp_ms, worker_id, sequence)` and extraction helpers;
- timestamp source abstraction (`MillisTimeSource`), so tests can use fixed/fake clocks;
- clock behavior: if the clock reports a timestamp earlier than the generator's last
  timestamp, keep the last timestamp rather than going backwards; when the 10-bit sequence
  overflows, advance to the next millisecond;
- UTC day extraction:
  - millisecond day: `now_ms / 86_400_000`;
  - ID day: `((id >> 22) + TWEPOCH) / 86_400_000`.

This ensures an ID generated by either mode has identical structure and semantics.

### 4.2 Async interface

Both modes need asynchronous database access for startup, renewal/claiming, release, and
block refill. The generator interface becomes async:

```rust
#[async_trait]
pub trait IdGenerator: Send + Sync {
    async fn next_id(&self) -> Result<i64, DataError>;
}
```

Concrete generators additionally expose lifecycle methods, for example:

```rust
impl WorkerSlotGenerator {
    async fn start(&self) -> Result<(), DataError>;
    async fn next_id(&self) -> Result<i64, DataError>;
    async fn shutdown(&self) -> Result<(), DataError>; // release slot
}

impl PrefetchIdGenerator {
    async fn start(&self) -> Result<(), DataError>;
    async fn next_id(&self) -> Result<i64, DataError>;
}
```

Rationale:

- A synchronous `next_id() -> i64` cannot renew a lease, reclaim an expired worker, or
  fetch a new block when a Lambda resumes from a freeze. Blocking inside a synchronous
  call would deadlock or starve the async runtime.
- Returning `Result` is required because ID generation can now fail safely: capacity
  exhausted, lease lost and reacquisition failed, watermark check failed, database
  unavailable.
- `start()` surfaces lease acquisition, seed-table, allocator-row, and watermark failures
  at startup instead of silently failing on the first request.

All existing call sites (`DataContext`, topic schema ID assignment, tests) must migrate to
the async API.

## 5. Mode A: Worker Slots (Heartbeat)

### 5.1 Purpose

Each instance exclusively owns one `worker_id` in 0..4095 and generates IDs locally. The
database is only consulted on claim, periodic heartbeat renewal, lease loss recovery, and
release. This is the low-DB-traffic mode for long-running processes.

### 5.2 Table and mandatory seed data

```sql
CREATE TABLE snowflake_workers (
    worker_id    SMALLINT     NOT NULL,
    enabled      SMALLINT     NOT NULL,
    last_beat_at TIMESTAMP    NOT NULL,
    owner_token  VARCHAR(64)  NULL,
    CONSTRAINT pk_snowflake_workers PRIMARY KEY (worker_id)
);
```

- `worker_id`: 0..4095, primary key.
- `enabled`: `0` = free/not held, `1` = held. Using `SMALLINT` keeps behavior consistent
  with the existing watchmen schema and avoids backend boolean differences.
- `last_beat_at`: last successful claim or heartbeat time.
- `owner_token`: opaque random token (for example 128-bit random hex) owned by the current
  holder.

Deployment script must insert exactly 4096 rows (0..4095) with `enabled = 0`,
`last_beat_at = '1970-01-01 00:00:00'`, `owner_token = NULL`. For example on PostgreSQL:

```sql
INSERT INTO snowflake_workers (worker_id, enabled, last_beat_at, owner_token)
SELECT g, 0, TIMESTAMP '1970-01-01 00:00:00', NULL
FROM generate_series(0, 4095) AS g;
```

MySQL deployments generate the same 4096 rows in the migration script (recursive CTE or
number table).

The runtime does not check row count or repair missing rows. If the table is not seeded,
claiming finds no row and fails with an ID generation/capacity error.

### 5.3 Configuration

The application has a single configuration file at [`ng.toml`](../ng.toml), shared by
runtime and tests. Snowflake settings live under its own tables (`[snowflake_id]`,
`[snowflake_id.worker_slot]`, `[snowflake_id.prefetch]`) so future features can use their
own tables and key names without collisions.

Every runtime parameter has a built-in default; parameters with no safe default (for
example, table schema/namespace or an external shutdown-release file path) are present as
commented-out keys in that file.

| Setting (under `[snowflake_id.worker_slot]`) | Default | Description |
|---|---:|---|
| `worker_table` | `snowflake_workers` | Logical worker table name |
| `background_heartbeat_enabled` | `true` | Disable for serverless environments where background tasks freeze |
| `heartbeat_interval_ms` | 60000 ms (60 s) | Heartbeat period for long-running processes |
| `heartbeat_tolerance_ms` | 30000 ms (30 s) | Extra grace added to the reclaim threshold |
| `renew_threshold_ms` | 60000 ms (60 s) | Local elapsed-time threshold before renewal; must be strictly less than `heartbeat_interval_ms + heartbeat_tolerance_ms` |
| `claim_retry_limit` | `3` | Bounded claim retries when no slot is free or storage is transiently unavailable |
| `claim_retry_base_backoff_ms` / `claim_retry_max_backoff_ms` / `claim_retry_jitter_ratio` | `100` / `5000` / `0.3` | Bounded exponential backoff with jitter |

Stale threshold = `heartbeat_interval_ms + heartbeat_tolerance_ms`.

Top-level Snowflake settings under `[snowflake_id]`:

| Setting | Default | Description |
|---|---:|---|
| `generation_mode` | `worker_slot` | `worker_slot` or `prefetch`; modes are mutually exclusive and require full restart to switch |
| `switch_watermark_enabled` | `false` | Enable watermark startup validation only for deployments that switch modes |

`renew_threshold < stale threshold` is required: a live instance must attempt renewal
before the database is allowed to reclaim its slot. Otherwise a slow heartbeat could cause
its own slot to be reclaimed while it still believes it is valid.

### 5.4 Claiming a slot

The claim condition must accept both free slots and expired held slots:

```sql
SELECT worker_id
FROM snowflake_workers
WHERE enabled = 0
   OR last_beat_at < :stale_before
ORDER BY worker_id
LIMIT 1
FOR UPDATE SKIP LOCKED;
```

where `:stale_before = :now - (beat_interval + tolerance)`.

Then, in the same transaction:

```sql
UPDATE snowflake_workers
SET enabled = 1,
    last_beat_at = :now,
    owner_token = :owner
WHERE worker_id = :worker_id;
```

Notes:

- The condition is `enabled = 0 OR last_beat_at < threshold`. Requiring
  `enabled = 0 AND last_beat_at < threshold` would make expired rows with `enabled = 1`
  unreclaimable, recreating the permanent-leak problem of the old `MAX_DATETIME` design.
- `FOR UPDATE SKIP LOCKED` lets concurrent claimers skip rows locked by other transactions
  and pick the next candidate without blocking.
- `ORDER BY worker_id` deterministically reuses lower-numbered slots. With only 4096 rows,
  scanning locked index entries is cheap. If slot count grows much larger, a randomized
  starting point or free-list can replace this.
- All timestamps are UTC values supplied by the injected clock (or database UTC time, as
  long as one source is used consistently). The tolerance absorbs clock skew and transient
  scheduling delays between instances.
- When no candidate is found: retry with bounded attempts and backoff/jitter, then return
  an explicit error. Never fall back to worker ID 0 or any fixed ID.

Capacity rationale: 4096 slots with 80–90% sustained utilization leaves 409–819 free
slots, which `SKIP LOCKED` finds quickly. It is not a mathematical guarantee: at 100%
occupancy, during a burst, or when many instances leaked slots, claiming fails and the
caller receives an error.

### 5.5 Heartbeat renewal and owner token

Long-running processes run a background task every `beat_interval`:

```sql
UPDATE snowflake_workers
SET last_beat_at = :now
WHERE worker_id = :worker_id
  AND enabled = 1
  AND owner_token = :owner;
```

- 1 row updated: heartbeat succeeded; update local `local_last_beat_at`.
- 0 rows updated: the slot was reclaimed or released; mark the local slot invalid. The
  next `next_id` must re-claim another slot before emitting.
- Database error: log and retry. The local expiry guard (Section 5.6) still stops ID
  emission once the renewal threshold passes; the instance must fail closed rather than
  continue with a possibly stale slot.

Release is also owner-conditioned:

```sql
UPDATE snowflake_workers
SET enabled = 0,
    last_beat_at = :min_time,
    owner_token = NULL
WHERE worker_id = :worker_id
  AND owner_token = :owner;
```

Why `owner_token` is required:

- Without an owner condition, a paused instance that loses its slot can later run its
  heartbeat or shutdown release and overwrite the new holder's row. The new holder would
  remain active locally while the row says unlocked, allowing a third instance to claim
  the same worker ID.
- Conditional renew/release makes stale operations harmless: they update 0 rows and the
  stale instance learns that it lost ownership.

For Lambda shutdown extensions that release a slot outside the main process, the
`worker_id` and `owner_token` can be persisted to a local file (analogous to the original
`/tmp/worker_id.txt`, but including the owner token). The release is best-effort; it is an
optimization to return slots early, not a correctness requirement.

### 5.6 Local expiry check and Lambda freeze handling

A frozen Lambda does not execute background tasks. Between invocations the execution
environment may stay frozen for an arbitrarily long time. Therefore the local check
before ID generation is mandatory in addition to any heartbeat task:

1. Before emitting each ID, compare current time with `local_last_beat_at`.
2. If `now - local_last_beat_at < renew_threshold`: emit ID locally without touching the
   database.
3. If `now - local_last_beat_at >= renew_threshold`:
   - Attempt conditional renew with the same `owner_token`.
   - If 1 row updated: update `local_last_beat_at`; continue using the same worker.
   - If 0 rows updated (slot was reclaimed) or database access fails: do not emit an ID
     with the old worker. Attempt to claim a new slot; if claiming fails, return an error.

Why this is safe under freeze:

- The database only reclaims a slot after `last_beat_at < now - (beat_interval + tolerance)`.
- The local renewal threshold is smaller than that. A resumed instance tries to renew
  before it would be allowed to emit, and renewal fails if another instance already took
  the slot.
- Because the owner check is part of renewal, the old instance cannot silently extend a
  slot now owned by someone else.
- If a single invocation runs long enough to cross the renewal threshold, the check runs
  before subsequent `next_id` calls and renews during the invocation. A time-based guard
  must not rely on a background task that the platform may freeze.

### 5.7 Failure modes and costs

| Case | Behavior |
|---|---|
| No free/expired slot | Bounded retries, then explicit error; no fixed fallback |
| Seed rows missing | Claim returns no row; startup/first-use error |
| Renew returns 0 rows | Slot lost; re-claim before next ID |
| DB down while lease still locally valid | Emit locally until renewal threshold; after that fail closed |
| DB down at startup | `start()` fails |
| Process crash without release | Slot becomes reclaimable after `beat_interval + tolerance` |
| Long freeze beyond stale threshold | Slot may be reused; resumed instance renews with old owner token, gets 0 rows, re-claims before emitting |

Costs:

- Requires 4096 pre-seeded rows and lifecycle management (heartbeat, owner token, release).
- Requires a database access path for renewal, unlike pure in-memory allocation.
- Capacity is bounded by 4096 concurrent slots per millisecond space.

### 5.8 Why this over the old V1 competitive-worker design

The old random competitive-worker design inserted/deleted rows and randomly selected an
unused worker ID. Near saturation, random collisions cause repeated query/retry loops. In
serverless deployments, a frozen live instance's row can be treated as abandoned and
replaced after the timeout; when the frozen instance resumes, two instances share one
worker ID and can generate duplicate IDs.

Pre-seeded slots with `SKIP LOCKED` avoid random collision loops, and finite lease expiry
plus owner-conditioned renewal gives a defined safety rule for frozen instances. Compared
with the old V2 `MAX_DATETIME` special case, finite leases allow abnormal terminations to
recover after the timeout instead of leaking slots forever.

## 6. Mode B: Prefetched ID Blocks

### 6.1 Purpose

Instances claim a contiguous block of IDs from one database row and consume the block
locally. This mode has no worker ownership, no heartbeat, no lease expiry, and no shutdown
release hook. It is suitable for highly elastic serverless workloads where worker-slot
lifecycle management is undesirable.

### 6.2 ID space

The layout is the same `41 / 12 / 10` 63-bit layout. The low 22 bits are treated as a flat
per-millisecond space of `2^22 = 4,194,304` values. In other words, a full ID is an
integer where incrementing by one advances the low 22 bits and naturally carries into the
timestamp bits every 4,194,304 values.

Unlike worker-slot mode, the `worker_id` field in a prefetched block is not an instance
identity. It is simply part of the allocated low-bit range. If block size is aligned to
1024, each block covers one complete `worker_id` view (`sequence` 0..1023), which keeps
decoding natural, but no ownership is implied.

### 6.3 Table and seed data

```sql
CREATE TABLE snowflake_id_allocator (
    allocator_id       SMALLINT  NOT NULL,
    last_allocated_id  BIGINT    NOT NULL,
    CONSTRAINT pk_snowflake_id_allocator PRIMARY KEY (allocator_id)
);

INSERT INTO snowflake_id_allocator (allocator_id, last_allocated_id)
VALUES (1, 0);
```

- Exactly one row (`allocator_id = 1`) is used. Multiple rows would require partitioning
  the low 22-bit space into non-overlapping ranges; they must not all start at low 0 for
  the same millisecond, or they will collide.
- `last_allocated_id` stores the maximum full 63-bit ID allocated so far. A seed value of
  `0` means no allocation has happened yet; its derived timestamp day is older than today,
  so the first claim jumps to the current millisecond.
- Deployment scripts create and seed this row; the runtime does not create it or verify
  it. A missing row is an error.

### 6.4 Block size

`block_size` is configurable, default `1024` (see the `[snowflake_id.prefetch]` table in
[`ng.toml`](../ng.toml); `allocator_table`, `allocator_id`, `lock_timeout_ms`, and
retry/backoff settings also have built-in defaults there).

- Larger blocks amortize the cost of locking the allocator row (fewer DB round trips).
- Smaller blocks reduce wasted IDs when an instance terminates with unused buffered IDs.
- A multiple of 1024 is recommended: it aligns blocks with worker-slot boundaries and
  keeps the 10-bit sequence field meaningful for inspection. Any positive size is still
  valid because the block is a contiguous integer range.
- Example: `2048` concurrent Lambdas each claiming `1024` IDs consume `2,097,152` values
  in one millisecond window, which is below the `4,194,304` per-millisecond capacity. If
  more values are claimed, low-bit carry advances the timestamp to the next millisecond.

### 6.5 Claim algorithm ("weak by day")

Generator instance state:

- `last_consumed_id: Option<i64>`: last ID actually returned to a caller;
- buffered block `[next, end)`: next value to return and exclusive end.

Claim transaction:

1. Lock the allocator row:
   ```sql
   SELECT last_allocated_id
   FROM snowflake_id_allocator
   WHERE allocator_id = 1
   FOR UPDATE;
   ```
2. Compute time values using UTC:
   ```text
   now_ms   = clock.now_millis()
   now_base = (now_ms - TWEPOCH) << 22
   today    = now_ms / 86_400_000

   id_day(id) = ((id >> 22) + TWEPOCH) / 86_400_000
   ```
3. Compute floors:
   ```text
   base_floor =
       if base is absent or id_day(last_allocated_id) < today {
           now_base
       } else {
           last_allocated_id + 1
       }

   local_floor =
       if last_consumed_id is None or id_day(last_consumed_id) < today {
           now_base
       } else {
           last_consumed_id + 1
       }

   start = max(base_floor, local_floor)
   end   = start + block_size
   ```
4. Update and commit:
   ```sql
   UPDATE snowflake_id_allocator
   SET last_allocated_id = :end_minus_one
   WHERE allocator_id = 1;
   ```
5. Store `[start, end)` as the local buffer.

Consumption:

- Each `next_id` returns the current buffer element, advances it, and sets
  `last_consumed_id` to the returned ID.
- When the buffer is empty, `next_id` performs another async claim. If claiming fails, it
  returns an error; buffered IDs already held locally remain usable until exhausted.
- The caller may pre-fill by calling `start()` at startup so schema/allocator issues
  surface immediately.

Properties:

- **Global uniqueness across instances:** every claim advances the shared
  `last_allocated_id`; the next claim starts strictly after it. No two claims can overlap.
- **Local monotonicity:** a generator's next block is always greater than its
  `last_consumed_id` when both are in the same UTC day.
- **Crash safety:** if an instance dies with unused buffered IDs, those IDs are skipped
  (gaps), never reused, so no duplicates occur.
- **No lifecycle state:** there is no lease, heartbeat, owner token, or release operation.
  A dead instance simply leaves gaps.

### 6.6 Day semantics and rationale

The floor logic deliberately weakens strict cross-day monotonicity to day granularity:

- When the stored base or local last-consumed ID belongs to an earlier UTC day, the
  generator jumps directly to the current millisecond base with low bits 0.
- Within the same UTC day, it continues from `last_allocated_id + 1` and
  `last_consumed_id + 1`.

Why:

- Timestamps already increase with time; a new day has a strictly larger timestamp under
  the non-rollback clock precondition, so resetting the low-bit cursor does not create
  duplicates.
- Not carrying old-day low-bit counters forward avoids unbounded timestamp/window
  bookkeeping and keeps the rule simple.
- It intentionally does not require cross-day monotonicity. Clock rollback is not a
  supported scenario; therefore comparisons only need to check whether a stored day is
  older than today.

Consequence to document for operators: if the persistent allocator row is reset or
clock rollback occurs outside the supported precondition, duplicates become possible.
Normal operation relies on the clock never moving backwards.

### 6.7 Concurrency, locking, and carry

- `FOR UPDATE` on the single allocator row serializes claims. Each claim transaction is
  one select + one update and is expected to be short.
- A single hot row can become a contention point when thousands of instances cold-start
  simultaneously. Larger `block_size` reduces claim frequency. If contention becomes a
  measured bottleneck, the allocator can later be sharded into non-overlapping low-bit
  ranges, but that is not part of the initial design because it adds partitioning
  complexity.
- Unlike `SKIP LOCKED` in worker-slot mode, the allocator row must not be skipped: skipping
  would mean finding no row. Use blocking `FOR UPDATE` with a lock timeout and bounded
  retry/backoff; report an explicit error if the timeout is exceeded.
- The block is allocated as consecutive full 63-bit integers. When the low 22 bits
  overflow, the carry increments the timestamp bits to the next millisecond. The resulting
  IDs remain valid and unique. The timestamp can run slightly ahead of the wall clock only
  under extreme bursts exceeding 4,194,304 IDs/ms; this is acceptable because uniqueness
  and monotonicity are preserved and the clock never rolls back.
- All timestamp arithmetic uses UTC.

### 6.8 Failure modes and costs

| Case | Behavior |
|---|---|
| Allocator row missing / seed not run | Claim errors; no IDs emitted |
| Lock timeout / DB unavailable | Retry with backoff; error when buffer is empty |
| Instance killed with buffered IDs | Unused IDs are skipped; no duplicates |
| More than 4.19M IDs/ms claimed | Timestamp carries into next ms; still valid |
| Clock rollback | Unsupported; outside preconditions |

Costs compared with worker-slot mode:

- One database transaction per block rather than per heartbeat interval.
- Buffered IDs are lost on crash (gaps).
- Single-row lock serialization under extreme concurrent cold starts.
- Worker bits no longer identify the generating instance.

Benefits compared with worker-slot mode:

- No heartbeat, lease expiry, owner token, or shutdown release hook.
- No 4096-slot capacity ceiling and no stale worker-ID collision risk.
- Easy horizontal scaling to arbitrary concurrent Lambda instances.
- Simpler lifecycle and fewer correctness states.

### 6.9 Why this over a remote ID service

A remote service would require an always-on deployment, its own HA design, and
coordination of worker IDs or last-ID state across nodes. Since `ng` already depends on a
database, the allocator row provides the same centralized, serialized allocation using
the database's existing HA and transactional guarantees. It avoids:

- a new always-on component and its operational cost;
- a new network hop and timeout failure mode;
- application-level last-ID synchronization across service nodes;
- a split-brain scenario where two service nodes hand out overlapping IDs.

The cost is one row lock transaction per block, which is amortized by prefetching.

## 7. Mode Switching and Optional Watermark

### 7.1 Modes are mutually exclusive

Worker-slot mode and prefetch mode share the same 22 low bits. In worker-slot mode,
worker `w` owns low-bit range `[w << 10, (w << 10) + 1023]` in each millisecond. Prefetch
mode distributes flat low-bit ranges across the same space. Running both at the same time
without partitioning would generate duplicate IDs.

Therefore:

- Only one mode is active in an ID space at a time.
- Switching modes requires restarting **all** instances.
- Back-and-forth switching is allowed under the same full-restart rule.

Why not support concurrent mixing:

- Static partitioning (reserving some worker IDs for prefetch) reduces heartbeat
  capacity below 4096 and adds range-skipping logic.
- A unified allocator tracking both leases and block cursors is much more complex.
- The requirement is deployment-level mode selection with full-restart switching, not
  simultaneous mixed workloads.

### 7.2 Optional watermark

A configurable `[snowflake_id] switch_watermark_enabled` flag controls switch protection:

- Disabled (default when the deployment never switches modes): no watermark reads or
  writes; zero extra cost.
- Enabled (used when switching modes): prevents a new mode from emitting IDs in the same
  millisecond as the previous mode's last allocation.

Watermark source:

- Prefetch mode already advances `snowflake_id_allocator.last_allocated_id` on every block
  claim. Its timestamp (`((last_allocated_id >> 22) + TWEPOCH)`) serves as the persisted
  watermark. No extra table is required.
- Heartbeat mode does **not** write the watermark. Under the non-rollback clock
  precondition, a heartbeat worker that exceeds 1024 IDs/ms only waits a few milliseconds
  for the next timestamp; writing a watermark on the heartbeat path would add a database
  write to a hot ID-generation path for a negligible window. Full-restart switching already
  takes enough time to pass that window in practice.

Startup check when `switch_watermark_enabled = true`:

1. Read `snowflake_id_allocator.last_allocated_id`.
2. If the row is missing: startup error (deployment/schema error).
3. If `last_allocated_id > 0`, derive `watermark_ts_ms`.
4. Compute `now_ms = clock.now_millis()`.
5. If `now_ms <= watermark_ts_ms`: **return an error immediately and block startup.**
   Do not sleep or wait in a loop; do not emit IDs; do not fall back.
6. If `now_ms > watermark_ts_ms`: proceed normally.

Rationale for fail-fast instead of waiting:

- A hidden wait makes orchestration believe the process is healthy while it is not serving.
- Failing fast exposes clock/skew/configuration problems to the supervisor and operator.
- It prevents a half-started instance from emitting overlapping IDs if the clock is not yet
  past the watermark.

Why a protection window is not added:

- Prefetch mode's persisted `last_allocated_id` already captures any timestamp carry from
  high-volume block allocation; when the startup check passes, new IDs are strictly later.
- For heartbeat-to-other switches there is no fresh watermark write; the few-millisecond
  heartbeat overrun window is covered by full-restart time under a monotonic clock.
- Adding a fixed sleep/guard would add startup latency without a deterministic guarantee
  beyond the clock precondition.

Mode-switch procedure:

1. Stop all instances of the current mode and wait for them to terminate.
2. Change configuration to the other mode.
3. Start new instances. With `switch_watermark_enabled = true`, startup checks the persisted
   watermark; if the clock has not advanced past it, startup fails and the orchestrator
   retries later.

## 8. Limitations and Operational Guidance

### 8.1 Worker-slot mode: 4096-slot ceiling and recommended node count

Worker-slot mode has a hard capacity limit of **4096 concurrently held slots** (one slot
per active instance). A 4097th instance, or any instance starting when all slots are
held and none are stale, cannot get a worker ID and fails after bounded retries.

Best practice thresholds for worker-slot mode:

| Concurrent held slots | Utilization | Residual free slots | Recommendation |
|---:|---:|---:|---|
| <= 3,276 | <= 80% | >= 820 | Recommended maximum for normal operation |
| 3,277 .. 3,686 | 80% .. 90% | 410 .. 820 | Not recommended without strict lifecycle automation; evaluate prefetch mode |
| 3,687 .. 4,096 | 90% .. 100% | 0 .. 410 | Do not use worker-slot mode; switch to prefetch mode |
| > 4,096 | > 100% | none | Impossible; claims fail |

Why the best-practice limit is about 80% (3,276 nodes) rather than 4096:

- A crashed or frozen instance keeps its slot until `beat_interval + tolerance` passes
  (default about 90 seconds). Replacement instances need free slots during that window.
- Rolling restarts can transiently hold both old and new instances at the same time. Plan
  for `active_instances + replacement_overlap + leak_buffer <= 3,276`.
- Bursts of Lambda cold starts and re-acquisition after a freeze can briefly increase
  demand for slots.
- At 90%+ utilization fewer than 410 slots remain; one large deployment or a short
  database/heartbeat stall can exhaust the pool and cause startup failures.

If the deployment may exceed the recommended ceiling — especially if it approaches or
exceeds 2048–3276 concurrent instances, or uses aggressive replacement overlap — use
prefetch mode instead of worker-slot mode. Worker-slot mode is best suited to long-running
processes with stable instance counts and clear capacity budgets.

Additional worker-slot limitations:

- Crash/freeze recovery latency is bounded below by `beat_interval + tolerance`; until the
  threshold passes, a dead instance's slot cannot be reused.
- Every long-running instance needs a heartbeat task and graceful release; stale slots
  temporarily reduce capacity until expiry.
- `ORDER BY worker_id` concentrates reuse on low-numbered slots; fine at 4096 rows, but
  randomized selection/free-list is needed if the slot pool grows much larger.
- Per worker, throughput is capped at 1024 IDs/ms; an instance exceeding that pauses until
  the next millisecond.
- Lambda shutdown release is best-effort; abnormal termination relies on lease expiry.

### 8.2 Prefetch mode limitations

- There is no 4096-node hard cap, but the single allocator row serializes block claims.
  The practical node/claim-rate ceiling is determined by database transaction latency and
  lock wait timeout, not by an ID-space limit. If sustained cold-start claim rates cause
  lock contention or retries, increase `block_size` or introduce future disjoint-range
  sharding; the initial design intentionally does not shard.
- Each instance may waste up to `block_size - 1` IDs on termination or long idle periods.
  This is safe (gaps only) but should be accounted for when choosing block size.
- Once the local buffer is exhausted, a database outage blocks further ID generation.
  Buffered IDs can still be used, but they do not extend the buffer.
- Timestamp carry under extreme bursts (> 4,194,304 IDs/ms) can place block timestamps
  slightly ahead of wall-clock time. This preserves uniqueness and monotonicity but may
  surprise tools that compare ID timestamps to current time.
- The 12-bit `worker_id` field inside prefetched IDs is not an instance identity; tooling
  and observability must not treat it as the generating node for prefetch mode.
- The 41-bit millisecond timestamp is anchored at `TWEPOCH = 2015-01-01T00:00:00Z` and
  exhausts around 2084. Any long-term deployment beyond that requires a new epoch/layout.

### 8.3 Shared limitations and operational caveats

- **Single ID space:** There are no data center bits. All instances using the same ID
  layout must share the same `snowflake_workers` / `snowflake_id_allocator` tables. Two
  isolated databases or regions would generate overlapping IDs. Multi-region uniqueness
  requires sharing the allocation database (or an external partitioning scheme not
  provided by this design).
- **No runtime seed validation:** Missing seed rows, missing allocator rows, or wrong
  schema are reported at startup/claim time, not auto-repaired. Deployment pipelines must
  own migrations and seed verification.
- **Database dependency:** Claiming, renewal, release, and block refill require the
  database. A long-running heartbeat holder can emit locally only while its lease is
  locally valid; after the renewal threshold, database failure causes fail-closed errors.
- **Backend requirements:** Production use requires transactions and
  `FOR UPDATE SKIP LOCKED` support. The in-memory backend ignores row-lock semantics and is
  suitable only for deterministic tests, not production concurrency.
- **Mode-switch downtime:** Modes cannot run concurrently. Switching requires stopping all
  instances and restarting them in the new mode; there is an intentional no-serving
  window. With watermark enabled, startup can fail fast until the clock moves past the
  watermark, so orchestrators must retry startup.
- **Watermark coverage:** The optional watermark uses the prefetch allocator's persisted
  high-water mark. Heartbeat mode does not write it, so the few-millisecond heartbeat
  overrun window and ungraceful termination rely on the non-rollback clock plus full
  restart time. There is no built-in switch guard delay.
- **Clock assumptions:** Clock rollback is unsupported. Clock skew between instances is
  absorbed only by `tolerance`; it must be configured larger than expected skew plus
  scheduling jitter. Cross-day monotonicity is intentionally weakened (per-UTC-day floor
  reset).
- **Breaking layout/API change:** Changing from `2 + 10 + 10` to `12 + 10` shifts bit
  positions and removes `data_center_id`; existing ID decoders, tests, and golden files
  must be updated. Making `IdGenerator` async and `Result`-returning is a breaking API
  change for all callers.
- **No built-in adaptive controls or observability:** Block size, heartbeat interval, and
  retry limits are static configuration; there is no automatic resizing, capacity
  reporting, or alerting. Operators should monitor free slot count/utilization, claim and
  renewal failures, watermark startup errors, allocator lock wait/retries, and buffer
  exhaustion.

## 9. Rejected Alternatives Summary

| Alternative | Problem / extra cost |
|---|---|
| Remote HTTP ID service | New always-on service and HA; cross-node worker/last-ID coordination; extra network hop and failure mode. A database row + lock already provides central allocation with existing DB HA. |
| V1 competitive random worker rows | Random retries degrade near saturation; frozen serverless instance can be reclaimed and then collide with its replacement; requires continuous heartbeat. |
| Old V2 `MAX_DATETIME` serverless mode | Slots leak forever after abnormal termination; hardcoded data center ID during release; literal `'NOW()'` timestamp bug; no owner token so stale release/renew can corrupt a new holder. |
| Concurrent worker-slot + prefetch in one ID space | Low 22-bit collision unless statically partitioned; partitioning reduces heartbeat slot capacity and complicates range allocation; unified mixed allocator is complex. |
| Wait/sleep for watermark at startup | Hides startup errors, delays readiness, makes orchestration timing-dependent; fail-fast is deterministic and signals operator action. |
| Heartbeat writing watermark | Adds a DB write to the local ID hot path for a few-millisecond overrun window that is unnecessary under a non-rollback clock. |
| DB native sequence (`nextval`/auto-increment) | Not uniformly portable across target backends and does not naturally produce 41-bit timestamp + 22-bit low-bit Snowflake layout; row lock + block is portable and preserves layout. |
| Clock rollback recovery | Snowflake does not support rollback by definition; adds complexity for an unsupported precondition. |

## 10. Testing Plan

### Layout and shared core

- Pack/unpack with 41/12/10 constants; worker range 0..4095; worker 4096 rejected.
- Sequence 1024 wraps to sequence 0 and advances timestamp by 1 ms.
- Clock moving backwards clamps to last timestamp (defensive behavior).
- UTC day derivation from milliseconds and IDs.

### Worker-slot mode

- Claims free slot; skips enabled slots; reclaims expired slot (`last_beat_at < stale_before`); never reclaims a held slot before stale threshold.
- Concurrent claims with `SKIP LOCKED` (SQL integration) and deterministic memory tests.
- Heartbeat renew success updates timestamp/local time; renew returning 0 rows marks slot lost.
- Owner-conditioned release cannot release a slot owned by another token.
- Freeze simulation: advance fake clock beyond stale threshold, reclaim slot with another instance, resume old instance; old renew updates 0 rows and old instance re-claims before emitting; no duplicate worker ID issuance.
- Long invocation crossing renew threshold renews before next ID.
- Capacity exhaustion returns explicit error; no fallback worker 0.
- Missing seed rows error; DB failure fails closed after renewal threshold.

### Prefetch mode

- First claim with seed `0` starts at current millisecond low 0.
- Same-day `last_consumed`/base continuation; old-day base or local floor jumps to current millisecond.
- Blocks are contiguous, strictly increasing, and never overlap across sequential/concurrent claims.
- Low-22 overflow carries into timestamp; IDs remain valid and increasing.
- Crash with unused buffer skips IDs with no duplicates afterward.
- Allocator row missing errors.
- Lock timeout/retry behavior.
- Large concurrent claims (simulating 1024/2048 instances) with block alignment.

### Mode switching and watermark

- Watermark disabled: no watermark read/write; mode starts normally.
- Watermark enabled and `now_ms <= watermark_ts_ms`: startup returns error immediately (no wait, no ID emission).
- Watermark enabled and `now_ms > watermark_ts_ms`: startup succeeds.
- Switch prefetch -> worker-slot -> prefetch across full restarts; no duplicate IDs and timestamps strictly advance across switches under watermark checks.
- Watermark row missing with watermark enabled errors at startup.

### Async API migration

- All callers and tests updated from synchronous `next_id` to async `Result`.
- Memory backend tests and SQL integration tests (PostgreSQL/MySQL when configured) both
  cover claim/lease/block paths.

## 11. Migration Notes

- Replace the existing `2 data center + 10 worker + 10 sequence` layout with
  `12 worker + 10 sequence`; remove `data_center_id` from the generator constructor.
- Update existing Snowflake layout tests and golden expectations.
- Add migration/seed scripts for `snowflake_workers` (4096 mandatory rows) and
  `snowflake_id_allocator` (one row).
- Update all `IdGenerator` call sites for the async `Result`-returning interface.
- No automatic schema/seed initialization in runtime code.
