CREATE TABLE inventory_svc.inventory_items (
    product_code VARCHAR(255) PRIMARY KEY,
    product_name VARCHAR(255) NOT NULL,
    available_qty INT NOT NULL CHECK (available_qty >= 0),
    reserved_qty INT NOT NULL CHECK (reserved_qty >= 0),
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE inventory_svc.inventory_reservations (
    order_id UUID PRIMARY KEY,
    product_code VARCHAR(255) NOT NULL,
    quantity INT NOT NULL CHECK (quantity > 0),
    status VARCHAR(255) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE inventory_svc.processed_events (
    event_id UUID PRIMARY KEY,
    consumer_group VARCHAR(255) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL
);

INSERT INTO inventory_svc.inventory_items (product_code, product_name, available_qty, reserved_qty, updated_at)
VALUES ('SKU-KEYBOARD', 'Keyboard', 100, 0, CURRENT_TIMESTAMP),
       ('SKU-MONITOR', 'Monitor', 50, 0, CURRENT_TIMESTAMP),
       ('SKU-LIMITED', 'Limited Stock Item', 2, 0, CURRENT_TIMESTAMP);
