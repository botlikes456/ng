-- Snowflake ID generation schema and mandatory seed data (PostgreSQL).

CREATE TABLE snowflake_workers
(
    worker_id    SMALLINT    NOT NULL,
    enabled      SMALLINT    NOT NULL,
    last_beat_at TIMESTAMP   NOT NULL,
    owner_token  VARCHAR(64) NULL,
    CONSTRAINT pk_snowflake_workers PRIMARY KEY (worker_id)
);

INSERT INTO snowflake_workers (worker_id, enabled, last_beat_at, owner_token)
SELECT g, 0, TIMESTAMP '1970-01-01 00:00:00', NULL
FROM generate_series(0, 4095) AS g;

CREATE TABLE snowflake_id_allocator
(
    allocator_id      SMALLINT NOT NULL,
    last_allocated_id BIGINT   NOT NULL,
    CONSTRAINT pk_snowflake_id_allocator PRIMARY KEY (allocator_id)
);

INSERT INTO snowflake_id_allocator (allocator_id, last_allocated_id)
VALUES (1, 0);
