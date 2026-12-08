package com.study.messageconnect.order;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.event.KeyStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DataJpaTest(properties = {
        "spring.flyway.enabled=false",
        "spring.jpa.hibernate.ddl-auto=create-drop",
        "spring.datasource.url=jdbc:h2:mem:order-outbox-test;INIT=CREATE SCHEMA IF NOT EXISTS order_svc",
        "spring.datasource.username=sa",
        "spring.datasource.password="
})
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@ImportAutoConfiguration(JacksonAutoConfiguration.class)
@Import({OrderCommandService.class, OrderWriteTransaction.class, OrderChaosState.class, OrderEventPublisher.class})
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class OrderOutboxPersistenceTest {
    @Autowired OrderCommandService commands;
    @Autowired OrderRepository orders;
    @Autowired OutboxEventRepository outbox;
    @Autowired OrderChaosState chaos;
    @Autowired JdbcTemplate jdbc;
    @MockitoBean KafkaTemplate<String, String> kafka;

    @AfterEach
    void cleanUp() {
        outbox.deleteAllInBatch();
        orders.deleteAllInBatch();
        chaos.reset();
    }

    @Test
    void commitsOrderAndPendingEnvelopeTogether() {
        var result = commands.create(orderRequest());

        assertThat(result.outboxUsed()).isTrue();
        assertThat(result.published()).isFalse();
        assertThat(orders.findById(result.orderId())).isPresent();
        assertThat(outbox.findAll()).singleElement().satisfies(event -> {
            assertThat(event.getAggregateId()).isEqualTo(result.orderId().toString());
            assertThat(event.getStatus()).isEqualTo(OutboxEventEntity.Status.PENDING);
            assertThat(event.getPayload()).startsWith("{").contains(result.traceId());
        });
        verify(kafka, never()).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
    }

    @Test
    void rollsBackOrderWhenOutboxInsertFails() {
        jdbc.execute("ALTER TABLE order_svc.outbox_events ADD CONSTRAINT reject_outbox CHECK (retry_count > 0)");
        try {
            assertThatThrownBy(() -> commands.create(orderRequest())).isInstanceOf(DataIntegrityViolationException.class);
            assertThat(orders.count()).isZero();
            assertThat(outbox.count()).isZero();
            verify(kafka, never()).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
        } finally {
            jdbc.execute("ALTER TABLE order_svc.outbox_events DROP CONSTRAINT reject_outbox");
        }
    }

    @Test
    void simulatedDualWriteFailureLeavesOnlyTheCommittedOrder() {
        chaos.set(new OrderChaosConfig(false, true, 1));

        var result = commands.create(orderRequest());

        assertThat(result.outboxUsed()).isFalse();
        assertThat(result.published()).isFalse();
        assertThat(orders.findById(result.orderId())).isPresent();
        assertThat(outbox.count()).isZero();
        verify(kafka, never()).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
    }

    @Test
    void directPublishWaitsForOrderCommitAndUsesConfiguredCopies() {
        chaos.set(new OrderChaosConfig(false, false, 2));
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any())).thenAnswer(invocation -> {
            ProducerRecord<String, String> record = invocation.getArgument(0);
            assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
            assertThat(orders.findById(UUID.fromString(record.key()))).isPresent();
            return CompletableFuture.completedFuture(null);
        });

        var result = commands.create(orderRequest());

        assertThat(result.outboxUsed()).isFalse();
        assertThat(result.published()).isTrue();
        assertThat(outbox.count()).isZero();
        verify(kafka, times(2)).send(ArgumentMatchers.<ProducerRecord<String, String>>any());
    }

    private static OrderRequests.Create orderRequest() {
        return new OrderRequests.Create("customer", "SKU-KEYBOARD", 1, BigDecimal.TEN, KeyStrategy.ORDER_ID);
    }
}
