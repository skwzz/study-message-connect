package com.study.messageconnect.inventory;

import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.FixedBackOff;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.ExecutionException;

@Configuration(proxyBeanMethods = false)
public class InventoryKafkaErrorConfig {
    @Bean
    DefaultErrorHandler inventoryKafkaErrorHandler(KafkaTemplate<String, String> kafka) {
        var handler = new DefaultErrorHandler((record, exception) -> recover(kafka, record, exception),
                new FixedBackOff(0L, 0L));
        handler.addNotRetryableExceptions(DeserializationException.class, IllegalArgumentException.class,
                MessageConversionException.class);
        handler.setCommitRecovered(true);
        return handler;
    }

    private static void recover(KafkaTemplate<String, String> kafka, ConsumerRecord<?, ?> source,
                                Exception exception) {
        Throwable failure = recoveryCause(exception);
        String payload = source.value() == null ? null : source.value().toString();
        if (payload == null && failure instanceof DeserializationException malformed && malformed.getData() != null) {
            payload = new String(malformed.getData(), StandardCharsets.UTF_8);
        }

        var record = new ProducerRecord<>(TopicNames.ORDER_EVENTS_INVENTORY_DLT, (String) source.key(), payload);
        var headers = record.headers();
        for (String name : List.of(KafkaHeaderNames.TRACE_ID, KafkaHeaderNames.EVENT_ID)) {
            var header = source.headers().lastHeader(name);
            if (header != null) {
                headers.add(header);
            }
        }
        addHeader(headers, KafkaHeaderNames.ORIGINAL_TOPIC, source.topic());
        addHeader(headers, KafkaHeaderNames.ORIGINAL_PARTITION, Integer.toString(source.partition()));
        addHeader(headers, KafkaHeaderNames.ORIGINAL_OFFSET, Long.toString(source.offset()));
        addHeader(headers, KafkaHeaderNames.EXCEPTION_CLASS, failure.getClass().getName());
        addHeader(headers, KafkaHeaderNames.EXCEPTION_MESSAGE,
                failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage());
        addHeader(headers, KafkaHeaderNames.PRODUCER_SERVICE, "inventory-service");

        try {
            kafka.send(record).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Inventory DLT publish interrupted", ex);
        } catch (ExecutionException ex) {
            throw new IllegalStateException("Could not publish to inventory DLT", ex);
        }
    }

    private static Throwable recoveryCause(Exception exception) {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof DeserializationException) {
                return cause;
            }
        }
        Throwable failure = exception;
        while (failure instanceof ListenerExecutionFailedException && failure.getCause() != null) {
            failure = failure.getCause();
        }
        return failure;
    }

    private static void addHeader(Headers headers, String name, String value) {
        headers.add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
