-- Snowflake ID generation schema and mandatory seed data (MySQL 8+).

CREATE TABLE snowflake_workers
(
    worker_id    SMALLINT    NOT NULL,
    enabled      SMALLINT    NOT NULL,
    last_beat_at DATETIME    NOT NULL,
    owner_token  VARCHAR(64) NULL,
    CONSTRAINT pk_snowflake_workers PRIMARY KEY (worker_id)
);

SET SESSION cte_max_recursion_depth = 5000;
INSERT INTO snowflake_workers (worker_id, enabled, last_beat_at, owner_token)
WITH RECURSIVE seq (worker_id) AS (
    SELECT 0
    UNION ALL
    SELECT worker_id + 1 FROM seq WHERE worker_id < 4095
)
SELECT worker_id, 0, '1970-01-01 00:00:00', NULL FROM seq;

CREATE TABLE snowflake_id_allocator
(
    allocator_id      SMALLINT NOT NULL,
    last_allocated_id BIGINT   NOT NULL,
    CONSTRAINT pk_snowflake_id_allocator PRIMARY KEY (allocator_id)
);

INSERT INTO snowflake_id_allocator (allocator_id, last_allocated_id)
VALUES (1, 0);
