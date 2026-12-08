package com.study.messageconnect.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.study.messageconnect.common.header.KafkaHeaderNames;
import com.study.messageconnect.common.topic.TopicNames;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.springframework.core.log.LogAccessor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.SerializationUtils;
import org.springframework.messaging.converter.MessageConversionException;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentKafkaErrorConfigTest {
    private final ObjectMapper mapper = new ObjectMapper().findAndRegisterModules();
    private final KafkaTemplate<String, String> kafka = mock();
    private final PaymentKafkaErrorConfig config = new PaymentKafkaErrorConfig();

    @BeforeEach
    void stubBroker() {
        when(kafka.send(ArgumentMatchers.<ProducerRecord<String, String>>any()))
                .thenReturn(CompletableFuture.completedFuture(null));
    }

    @Test
    void recoversDeserializationFailureImmediatelyWithRawBytesAndAnomaly() throws Exception {
        String raw = "{\"고객\": ";
        byte[] data = raw.getBytes(StandardCharsets.UTF_8);
        UUID orderId = UUID.randomUUID();
        String eventId = UUID.randomUUID().toString();
        var headers = new RecordHeaders();
        var deserializer = new ErrorHandlingDeserializer<>(new PaymentOrderDeserializer());
        var value = deserializer.deserialize(TopicNames.ORDER_EVENTS, headers, data);
        assertThat(value).isNull();
        var record = new ConsumerRecord<>(TopicNames.ORDER_EVENTS, 1, 19L, orderId.toString(), value);
        headers.forEach(record.headers()::add);
        record.headers().add(KafkaHeaderNames.TRACE_ID, "trc-poison".getBytes(StandardCharsets.UTF_8));
        record.headers().add(KafkaHeaderNames.EVENT_ID, eventId.getBytes(StandardCharsets.UTF_8));
        var failure = SerializationUtils.getExceptionFromHeader(record,
                SerializationUtils.VALUE_DESERIALIZER_EXCEPTION_HEADER,
                new LogAccessor(getClass()));
        assertThat(failure).isInstanceOf(DeserializationException.class);

        var handler = config.paymentKafkaErrorHandler(kafka, mapper);
        assertThat(handler.handleOne(new IllegalStateException("Listener failed", failure), record,
                mock(), mock())).isTrue();

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.captor();
        verify(kafka, times(2)).send(captor.capture());

        var isolated = captor.getAllValues().get(0);
        assertThat(isolated.topic()).isEqualTo(TopicNames.ORDER_EVENTS_PAYMENT_DLT);
        assertThat(isolated.key()).isEqualTo(orderId.toString());
        assertThat(isolated.value()).isEqualTo(raw);
        assertThat(header(isolated, KafkaHeaderNames.ORIGINAL_TOPIC)).isEqualTo(TopicNames.ORDER_EVENTS);
        assertThat(header(isolated, KafkaHeaderNames.ORIGINAL_PARTITION)).isEqualTo("1");
        assertThat(header(isolated, KafkaHeaderNames.ORIGINAL_OFFSET)).isEqualTo("19");
        assertThat(header(isolated, KafkaHeaderNames.PRODUCER_SERVICE)).isEqualTo("payment-service");
        assertThat(header(isolated, KafkaHeaderNames.EXCEPTION_CLASS))
                .isEqualTo(DeserializationException.class.getName());
        assertThat(header(isolated, KafkaHeaderNames.EXCEPTION_MESSAGE)).isEqualTo(failure.getMessage());
        assertThat(header(isolated, KafkaHeaderNames.TRACE_ID)).isEqualTo("trc-poison");
        assertThat(header(isolated, KafkaHeaderNames.EVENT_ID)).isEqualTo(eventId);

        var reported = captor.getAllValues().get(1);
        assertThat(reported.topic()).isEqualTo(TopicNames.LAB_ANOMALIES);
        var event = mapper.readTree(reported.value());
        assertThat(event.path("traceId").asText()).isEqualTo("trc-poison");
        assertThat(event.path("eventType").asText()).isEqualTo("ANOMALY_REPORTED");
        assertThat(header(reported, KafkaHeaderNames.EVENT_ID)).isEqualTo(event.path("eventId").asText());
        assertThat(header(reported, KafkaHeaderNames.EVENT_TYPE)).isEqualTo("ANOMALY_REPORTED");
        assertThat(event.path("payload").path("anomalyType").asText()).isEqualTo("POISON_PILL_ISOLATED");
        assertThat(event.path("payload").path("severity").asText()).isEqualTo("MEDIUM");
        assertThat(event.path("payload").path("orderId").asText()).isEqualTo(orderId.toString());
    }

    @Test
    void routesInvalidAndUnconvertibleRecordsToDltWithoutAnomaly() {
        var handler = config.paymentKafkaErrorHandler(kafka, mapper);
        for (var failure : new RuntimeException[]{new IllegalArgumentException("Unsupported schema"),
                new MessageConversionException("Unconvertible payload")}) {
            var record = new ConsumerRecord<>(TopicNames.ORDER_EVENTS, 0, 5L, "order-key", " { } ");
            assertThat(handler.handleOne(failure, record, mock(), mock())).isTrue();
        }

        ArgumentCaptor<ProducerRecord<String, String>> captured = ArgumentCaptor.captor();
        verify(kafka, times(2)).send(captured.capture());
        assertThat(captured.getAllValues()).allSatisfy(record -> {
            assertThat(record.topic()).isEqualTo(TopicNames.ORDER_EVENTS_PAYMENT_DLT);
            assertThat(record.value()).isEqualTo(" { } ");
        });
        assertThat(header(captured.getAllValues().getFirst(), KafkaHeaderNames.EXCEPTION_CLASS))
                .isEqualTo(IllegalArgumentException.class.getName());
        assertThat(header(captured.getValue(), KafkaHeaderNames.EXCEPTION_CLASS))
                .isEqualTo(MessageConversionException.class.getName());
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return PaymentKafkaPublisher.header(record.headers(), name);
    }
}
