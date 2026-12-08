package com.study.messageconnect.common.event;

public enum AnomalyType {
    ORDERING_VIOLATION,
    DUPLICATE_PAYMENT,
    DUAL_WRITE_ORPHAN,
    POISON_PILL_ISOLATED,
    CONSUMER_LAG_SPIKE
}
