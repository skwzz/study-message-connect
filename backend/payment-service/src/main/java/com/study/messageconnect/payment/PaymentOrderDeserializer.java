package com.study.messageconnect.payment;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

import java.nio.charset.StandardCharsets;

public final class PaymentOrderDeserializer implements Deserializer<PaymentOrderDeserializer.OrderMessage> {
    private static final ObjectReader READER = new ObjectMapper().reader()
            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .with(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);

    @Override
    public OrderMessage deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        String raw = new String(data, StandardCharsets.UTF_8);
        try {
            JsonNode json = READER.readTree(raw);
            if (json == null || json.isMissingNode()) {
                throw new SerializationException("Empty order event JSON");
            }
            return new OrderMessage(raw, json);
        } catch (JsonProcessingException ex) {
            throw new SerializationException("Invalid order event JSON", ex);
        }
    }

    public record OrderMessage(String raw, JsonNode json) {
    }
}
