CREATE TABLE payment_svc.payments (
    id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL,
    event_id UUID NOT NULL,
    amount NUMERIC NOT NULL,
    status VARCHAR(255) NOT NULL,
    failure_reason TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE payment_svc.processed_events (
    event_id UUID PRIMARY KEY,
    consumer_group VARCHAR(255) NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
