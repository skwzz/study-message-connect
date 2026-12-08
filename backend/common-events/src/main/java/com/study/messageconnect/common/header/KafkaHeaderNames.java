package com.study.messageconnect.common.header;

public final class KafkaHeaderNames {
    public static final String EVENT_ID = "X-Event-Id";
    public static final String TRACE_ID = "X-Trace-Id";
    public static final String EVENT_TYPE = "X-Event-Type";
    public static final String SCHEMA_VERSION = "X-Schema-Version";
    public static final String PRODUCER_SERVICE = "X-Producer-Service";
    public static final String RETRY_ATTEMPT = "X-Retry-Attempt";
    public static final String RETRY_AFTER_EPOCH_MS = "X-Retry-After-Epoch-Ms";
    public static final String REPLAYED_FROM_DLT = "X-Replayed-From-Dlt";
    public static final String REPLAY_RECORD_ID = "X-Replay-Record-Id";
    public static final String ORIGINAL_TOPIC = "X-Original-Topic";
    public static final String ORIGINAL_PARTITION = "X-Original-Partition";
    public static final String ORIGINAL_OFFSET = "X-Original-Offset";
    public static final String EXCEPTION_CLASS = "X-Exception-Class";
    public static final String EXCEPTION_MESSAGE = "X-Exception-Message";

    private KafkaHeaderNames() {
    }
}
