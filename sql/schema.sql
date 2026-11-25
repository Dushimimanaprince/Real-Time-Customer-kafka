
CREATE TABLE IF NOT EXISTS heartbeats (
    id          BIGSERIAL    PRIMARY KEY,
    customer_id INTEGER      NOT NULL,
    timestamp   TIMESTAMPTZ  NOT NULL,
    heart_rate  SMALLINT     NOT NULL,
    ingested_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_customer_timestamp UNIQUE (customer_id, timestamp)
);


CREATE INDEX IF NOT EXISTS idx_heartbeats_timestamp
    ON heartbeats (timestamp);