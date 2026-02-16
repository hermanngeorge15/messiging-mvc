CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- Shared tables for all benchmark scenarios
CREATE TABLE orders (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id     VARCHAR(100) NOT NULL,
    total_amount    DECIMAL(12,2) NOT NULL,
    status          VARCHAR(50) NOT NULL DEFAULT 'CREATED',
    items           JSONB NOT NULL DEFAULT '[]',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    aggregate_type  VARCHAR(100) NOT NULL,
    aggregate_id    VARCHAR(255) NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pending ON outbox_events (created_at) WHERE published_at IS NULL;

CREATE TABLE benchmark_results (
    id              UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    broker_type     VARCHAR(50) NOT NULL,
    scenario        VARCHAR(100) NOT NULL,
    message_count   INTEGER NOT NULL,
    duration_ms     BIGINT NOT NULL,
    throughput_mps  DOUBLE PRECISION NOT NULL,
    avg_latency_ms  DOUBLE PRECISION,
    p50_latency_ms  DOUBLE PRECISION,
    p95_latency_ms  DOUBLE PRECISION,
    p99_latency_ms  DOUBLE PRECISION,
    error_count     INTEGER DEFAULT 0,
    metadata        JSONB DEFAULT '{}',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- For idempotent consumer testing
CREATE TABLE processed_messages (
    message_id      VARCHAR(255) PRIMARY KEY,
    broker_type     VARCHAR(50) NOT NULL,
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- For Kafka Streams manual comparison (Scenario 5)
CREATE TABLE order_events_raw (
    event_id        VARCHAR(255) PRIMARY KEY,
    customer_id     VARCHAR(100) NOT NULL,
    total_amount    DECIMAL(12,2) NOT NULL,
    event_type      VARCHAR(100) NOT NULL,
    produced_at     TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_order_events_raw_customer ON order_events_raw (customer_id);

CREATE INDEX idx_orders_customer ON orders (customer_id);
CREATE INDEX idx_orders_status ON orders (status);
