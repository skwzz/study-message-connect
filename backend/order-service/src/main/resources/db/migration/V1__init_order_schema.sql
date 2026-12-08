CREATE SCHEMA IF NOT EXISTS order_svc;

CREATE TABLE order_svc.orders (
    id UUID PRIMARY KEY,
    customer_id VARCHAR(255) NOT NULL,
    product_code VARCHAR(255) NOT NULL,
    quantity INT NOT NULL,
    amount NUMERIC NOT NULL,
    status VARCHAR(255) NOT NULL,
    trace_id VARCHAR(255) NOT NULL,
    key_strategy VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE order_svc.outbox_events (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    aggregate_id VARCHAR(255) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    partition_key VARCHAR(255),
    event_type VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    headers JSONB NOT NULL,
    status VARCHAR(255) NOT NULL,
    retry_count INT NOT NULL DEFAULT 0,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX outbox_events_status_id_idx ON order_svc.outbox_events (status, id);
