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

## 2. Other deferred scope (for reference)

- **Task Hub subsystem** (`watchmen-task-hub`, `watchmen-rest-task-hub`,
  `watchmen-taskhub-client`): intentionally paused as the lowest-priority upstream draft
  prototype not integrated with the engines. See the local porting checklist in
  `porting/`.
- **JS/TS frontends and clients**: excluded from the current Rust backend + Rust CLI
  porting scope per user decision.
