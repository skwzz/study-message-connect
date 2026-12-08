ALTER TABLE order_svc.orders
    ADD COLUMN payment_outcome VARCHAR(32),
    ADD COLUMN inventory_outcome VARCHAR(32);

CREATE TABLE order_svc.processed_events (
    event_id UUID PRIMARY KEY,
    consumer_group VARCHAR(255) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);
