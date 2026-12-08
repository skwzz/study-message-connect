package com.study.messageconnect.common.topic;

import java.util.List;

public final class TopicNames {
    public static final String ORDER_EVENTS = "order.events";
    public static final String PAYMENT_EVENTS = "payment.events";
    public static final String INVENTORY_EVENTS = "inventory.events";
    public static final String ORDER_EVENTS_PAYMENT_RETRY_1 = "order.events.payment-retry-1";
    public static final String ORDER_EVENTS_PAYMENT_RETRY_2 = "order.events.payment-retry-2";
    public static final String ORDER_EVENTS_PAYMENT_DLT = "order.events.payment-dlt";
    public static final String ORDER_EVENTS_INVENTORY_DLT = "order.events.inventory-dlt";
    public static final String LAB_ANOMALIES = "lab.anomalies";

    public static final List<String> ALL_OBSERVED_TOPICS = List.of(
            ORDER_EVENTS,
            PAYMENT_EVENTS,
            INVENTORY_EVENTS,
            ORDER_EVENTS_PAYMENT_RETRY_1,
            ORDER_EVENTS_PAYMENT_RETRY_2,
            ORDER_EVENTS_PAYMENT_DLT,
            ORDER_EVENTS_INVENTORY_DLT,
            LAB_ANOMALIES
    );

    private TopicNames() {
    }
}
