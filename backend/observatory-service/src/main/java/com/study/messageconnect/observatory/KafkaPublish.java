package com.study.messageconnect.observatory;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

final class KafkaPublish {
    private KafkaPublish() {}

    static void confirm(Supplier<? extends CompletableFuture<?>> send) {
        try {
            send.get().get(5, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish interrupted", failure);
        } catch (TimeoutException failure) {
            throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT, "Kafka publish confirmation timed out", failure);
        } catch (ExecutionException | org.springframework.kafka.KafkaException | org.apache.kafka.common.KafkaException failure) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Kafka publish failed", failure);
        }
    }
}
