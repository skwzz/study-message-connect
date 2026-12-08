CREATE SCHEMA IF NOT EXISTS observatory_svc;

CREATE TABLE observatory_svc.observed_events (
    id BIGSERIAL PRIMARY KEY,
    event_id VARCHAR,
    trace_id VARCHAR,
    order_id VARCHAR,
    topic VARCHAR NOT NULL,
    partition_num INT NOT NULL,
    offset_num BIGINT NOT NULL,
    message_key VARCHAR,
    event_type VARCHAR,
    producer_service VARCHAR,
    payload_raw TEXT,
    headers_json JSONB NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    UNIQUE (topic, partition_num, offset_num)
);

CREATE TABLE observatory_svc.dlt_records (
    id BIGSERIAL PRIMARY KEY,
    dlt_topic VARCHAR,
    dlt_partition INT,
    dlt_offset BIGINT,
    original_topic VARCHAR,
    original_partition INT,
    original_offset BIGINT,
    message_key VARCHAR,
    trace_id VARCHAR,
    exception_class VARCHAR,
    exception_message TEXT,
    payload_raw TEXT,
    headers_json JSONB,
    status VARCHAR,
    replayed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ
);

CREATE TABLE observatory_svc.anomalies (
    id BIGSERIAL PRIMARY KEY,
    anomaly_type VARCHAR,
    severity VARCHAR,
    trace_id VARCHAR,
    order_id VARCHAR,
    service_name VARCHAR,
    summary TEXT,
    details_json JSONB,
    detected_at TIMESTAMPTZ
);
