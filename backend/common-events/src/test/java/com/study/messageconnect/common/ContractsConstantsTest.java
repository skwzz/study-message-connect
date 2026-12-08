package com.study.messageconnect.common;

import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ContractsConstantsTest {
    @Test
    void topicNamesMatchContractInObservationOrder() {
        var expected = List.of(
                "order.events",
                "payment.events",
                "inventory.events",
                "order.events.payment-retry-1",
                "order.events.payment-retry-2",
                "order.events.payment-dlt",
                "order.events.inventory-dlt",
                "lab.anomalies"
        );

        assertEquals(expected, List.of(
                TopicNames.ORDER_EVENTS,
                TopicNames.PAYMENT_EVENTS,
                TopicNames.INVENTORY_EVENTS,
                TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1,
                TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2,
                TopicNames.ORDER_EVENTS_PAYMENT_DLT,
                TopicNames.ORDER_EVENTS_INVENTORY_DLT,
                TopicNames.LAB_ANOMALIES
        ));
        assertEquals(expected, TopicNames.ALL_OBSERVED_TOPICS);
        assertThrows(UnsupportedOperationException.class, () -> TopicNames.ALL_OBSERVED_TOPICS.add("extra"));
    }

    @Test
    void kafkaHeadersMatchContract() {
        assertEquals("X-Event-Id", KafkaHeaderNames.EVENT_ID);
        assertEquals("X-Trace-Id", KafkaHeaderNames.TRACE_ID);
        assertEquals("X-Event-Type", KafkaHeaderNames.EVENT_TYPE);
        assertEquals("X-Schema-Version", KafkaHeaderNames.SCHEMA_VERSION);
        assertEquals("X-Producer-Service", KafkaHeaderNames.PRODUCER_SERVICE);
        assertEquals("X-Retry-Attempt", KafkaHeaderNames.RETRY_ATTEMPT);
        assertEquals("X-Retry-After-Epoch-Ms", KafkaHeaderNames.RETRY_AFTER_EPOCH_MS);
        assertEquals("X-Replayed-From-Dlt", KafkaHeaderNames.REPLAYED_FROM_DLT);
        assertEquals("X-Replay-Record-Id", KafkaHeaderNames.REPLAY_RECORD_ID);
        assertEquals("X-Original-Topic", KafkaHeaderNames.ORIGINAL_TOPIC);
        assertEquals("X-Original-Partition", KafkaHeaderNames.ORIGINAL_PARTITION);
        assertEquals("X-Original-Offset", KafkaHeaderNames.ORIGINAL_OFFSET);
        assertEquals("X-Exception-Class", KafkaHeaderNames.EXCEPTION_CLASS);
        assertEquals("X-Exception-Message", KafkaHeaderNames.EXCEPTION_MESSAGE);
    }

    @Test
    void chaosDefaultsMatchProductionSettings() {
        assertEquals(new OrderChaosConfig(true, false, 1), OrderChaosConfig.defaults());
        assertEquals(new PaymentChaosConfig(true, 0, false, 0L, RetryMode.NON_BLOCKING), PaymentChaosConfig.defaults());
        assertEquals(new InventoryChaosConfig(true, 0L, false), InventoryChaosConfig.defaults());
    }
}
