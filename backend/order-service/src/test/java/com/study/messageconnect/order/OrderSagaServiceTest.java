package com.study.messageconnect.order;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.event.EventEnvelope;
import com.study.messageconnect.common.event.EventType;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.topic.TopicNames;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.math.BigDecimal;
import java.util.Optional;

import static com.study.messageconnect.common.event.EventType.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class OrderSagaServiceTest {
    @Mock OrderProcessedEventRepository processedEvents;
    @Mock OrderRepository orders;
    @Mock OutboxEventRepository outbox;
    @Mock Acknowledgment ack;

    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final OrderEntity order = new OrderEntity(new OrderRequests.Create(
            "customer", "SKU-KEYBOARD", 1, BigDecimal.TEN, KeyStrategy.ORDER_ID));

    @ParameterizedTest
    @CsvSource({"PAYMENT_APPROVED, STOCK_RESERVED", "STOCK_RESERVED, PAYMENT_APPROVED"})
    void confirmsAfterBothSuccessEventsInEitherOrder(EventType first, EventType second) throws Exception {
        var saga = sagaWithOrder();
        var firstEvent = event(first);
        var secondEvent = event(second);
        accept(firstEvent);
        accept(secondEvent);

        saga.process(firstEvent, true);

        assertThat(order.getStatus()).isEqualTo(OrderEntity.Status.CREATED);
        verifyNoInteractions(outbox);

        saga.process(secondEvent, true);

        assertThat(order.getPaymentOutcome()).isEqualTo("APPROVED");
        assertThat(order.getInventoryOutcome()).isEqualTo("RESERVED");
        assertThat(order.getStatus()).isEqualTo(OrderEntity.Status.CONFIRMED);
        var payload = mapper.readTree(savedEvent(ORDER_CONFIRMED).getPayload()).path("payload");
        assertThat(payload.path("orderId").asText()).isEqualTo(order.getId().toString());
        assertThat(payload.path("confirmedAt").isValueNode()).isTrue();
    }

    @ParameterizedTest
    @CsvSource({"PAYMENT_FAILED, PAYMENT_FAILED", "STOCK_REJECTED, OUT_OF_STOCK"})
    void cancelsOnEitherFailureAndEmitsCompensation(EventType failure, String reason) throws Exception {
        var saga = sagaWithOrder();
        var failureEvent = event(failure);
        var lateSuccess = event(failure == PAYMENT_FAILED ? STOCK_RESERVED : PAYMENT_APPROVED);
        accept(failureEvent);
        accept(lateSuccess);

        saga.process(failureEvent, true);
        saga.process(lateSuccess, true);

        assertThat(order.getStatus()).isEqualTo(OrderEntity.Status.CANCELLED);
        var payload = mapper.readTree(savedEvent(ORDER_CANCELLED).getPayload()).path("payload");
        assertThat(payload.path("orderId").asText()).isEqualTo(order.getId().toString());
        assertThat(payload.path("reason").asText()).isEqualTo(reason);
    }

    @Test
    void duplicateDeliveryDoesNotReadOrUpdateTheOrderAgain() {
        var saga = sagaWithOrder();
        var failed = event(PAYMENT_FAILED);
        when(processedEvents.claim(failed.eventId(), OrderSagaService.GROUP_ID)).thenReturn(1, 0);

        saga.process(failed, true);
        var duplicate = saga.process(failed, true);

        assertThat(duplicate.outcome()).isEqualTo(OrderSagaService.Outcome.DUPLICATE);
        verify(orders).findForUpdate(order.getId());
        savedEvent(ORDER_CANCELLED);
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"PAYMENT_DUPLICATE_SKIPPED", "STOCK_RELEASED"})
    void ignoresNonSagaOutcomes(EventType type) {
        var saga = new OrderSagaService(processedEvents, orders, outbox, realPublisher());

        assertThat(saga.process(event(type), true).outcome()).isEqualTo(OrderSagaService.Outcome.IGNORED);
        verifyNoInteractions(processedEvents, orders, outbox);
    }

    @Test
    void directModePublishesTransitionThenAcknowledges() throws Exception {
        var publisher = spy(realPublisher());
        doNothing().when(publisher).publish(any(), eq(1));
        var saga = new OrderSagaService(processedEvents, orders, outbox, publisher);
        var failed = event(PAYMENT_FAILED);
        accept(failed);
        when(orders.findForUpdate(order.getId())).thenReturn(Optional.of(order));
        var chaos = new OrderChaosState();
        chaos.set(new OrderChaosConfig(false, false, 1));
        var listener = new OrderSagaListener(saga, publisher, chaos, mapper);

        listener.onEvent(mapper.valueToTree(failed), ack);

        var calls = inOrder(orders, publisher, ack);
        var outgoing = ArgumentCaptor.forClass(OutboxEventEntity.class);
        calls.verify(orders).findForUpdate(order.getId());
        calls.verify(publisher).publish(outgoing.capture(), eq(1));
        calls.verify(ack).acknowledge();
        assertThat(outgoing.getValue().getEventType()).isEqualTo(ORDER_CANCELLED);
        assertThat(listener.metrics().processedCount()).isEqualTo(1);
        verifyNoInteractions(outbox);
    }

    @Test
    void transactionFailureLeavesTheRecordUnacknowledged() {
        var saga = mock(OrderSagaService.class);
        var listener = new OrderSagaListener(saga, realPublisher(), new OrderChaosState(), mapper);
        when(saga.process(any(), eq(true))).thenThrow(new IllegalStateException("commit failed"));

        assertThatThrownBy(() -> listener.onEvent(mapper.valueToTree(event(PAYMENT_APPROVED)), ack))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("commit failed");

        verifyNoInteractions(ack);
        assertThat(listener.metrics().errorCount()).isEqualTo(1);
    }

    private OrderSagaService sagaWithOrder() {
        when(orders.findForUpdate(order.getId())).thenReturn(Optional.of(order));
        return new OrderSagaService(processedEvents, orders, outbox, realPublisher());
    }

    private OrderEventPublisher realPublisher() {
        return new OrderEventPublisher(mapper, null);
    }

    private EventEnvelope<JsonNode> event(EventType type) {
        return EventEnvelope.of(order.getTraceId(), type, "saga-test",
                JsonNodeFactory.instance.objectNode().put("orderId", order.getId().toString()));
    }

    private void accept(EventEnvelope<?> event) {
        when(processedEvents.claim(event.eventId(), OrderSagaService.GROUP_ID)).thenReturn(1);
    }

    private OutboxEventEntity savedEvent(EventType expectedType) {
        var captor = ArgumentCaptor.forClass(OutboxEventEntity.class);
        verify(outbox).save(captor.capture());
        var event = captor.getValue();
        assertThat(event.getEventType()).isEqualTo(expectedType);
        assertThat(event.getTopic()).isEqualTo(TopicNames.ORDER_EVENTS);
        assertThat(event.getPartitionKey()).isEqualTo(order.getId().toString());
        assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
        return event;
    }
}
