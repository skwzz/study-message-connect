package com.study.messageconnect.order;

import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.ExecutionException;

@Component
public class OutboxRelayScheduler {
    private static final int MAX_ATTEMPTS = 5;

    private final OutboxEventRepository outbox;
    private final OrderEventPublisher publisher;
    private final OrderChaosState chaos;

    public OutboxRelayScheduler(OutboxEventRepository outbox, OrderEventPublisher publisher, OrderChaosState chaos) {
        this.outbox = outbox;
        this.publisher = publisher;
        this.chaos = chaos;
    }

    @Scheduled(fixedDelay = 200)
    @Transactional
    public void relay() {
        int copies = chaos.get().duplicatePublishCount();
        for (var event : outbox.lockPendingBatch()) {
            try {
                publisher.publish(event, copies);
                event.markPublished();
            } catch (InterruptedException failure) {
                event.recordFailure(failure, MAX_ATTEMPTS);
                Thread.currentThread().interrupt();
                break;
            } catch (ExecutionException | RuntimeException failure) {
                event.recordFailure(failure, MAX_ATTEMPTS);
                if (event.getStatus() == OutboxEventEntity.Status.PENDING) {
                    break;
                }
            }
        }
    }
}
