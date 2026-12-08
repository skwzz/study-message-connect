package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import java.time.Duration;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class DomainServiceClient {
    public enum Service {
        ORDER("order", OrderChaosConfig.defaults()),
        PAYMENT("payment", PaymentChaosConfig.defaults()),
        INVENTORY("inventory", InventoryChaosConfig.defaults());

        final String key;
        final Object defaultChaos;

        Service(String key, Object defaultChaos) {
            this.key = key;
            this.defaultChaos = defaultChaos;
        }

        String serviceName() {
            return key + "-service";
        }
    }

    private final Map<Service, RestClient> clients;

    public DomainServiceClient(RestClient.Builder builder, @Value("${app.services.order-url}") String orderUrl,
                               @Value("${app.services.payment-url}") String paymentUrl,
                               @Value("${app.services.inventory-url}") String inventoryUrl) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(750));
        factory.setReadTimeout(Duration.ofMillis(750));
        clients = Map.of(Service.ORDER, builder.clone().requestFactory(factory).baseUrl(orderUrl).build(),
                Service.PAYMENT, builder.clone().requestFactory(factory).baseUrl(paymentUrl).build(),
                Service.INVENTORY, builder.clone().requestFactory(factory).baseUrl(inventoryUrl).build());
    }

    JsonNode state(Service service) {
        return clients.get(service).get().uri("/internal/state").retrieve().body(JsonNode.class);
    }

    ResponseEntity<JsonNode> createOrder(Object body) {
        return clients.get(Service.ORDER).post().uri("/orders").body(body).retrieve().toEntity(JsonNode.class);
    }

    ResponseEntity<JsonNode> cancelOrder(String orderId) {
        return clients.get(Service.ORDER).post().uri("/orders/{orderId}/cancel", orderId)
                .retrieve().toEntity(JsonNode.class);
    }

    ResponseEntity<JsonNode> burstOrders(Object body) {
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(Duration.ofMillis(750));
        factory.setReadTimeout(Duration.ofSeconds(120));
        return clients.get(Service.ORDER).mutate().requestFactory(factory).build()
                .post().uri("/orders/burst").body(body).retrieve().toEntity(JsonNode.class);
    }

    ResponseEntity<JsonNode> updateChaos(Service service, Object body) {
        return clients.get(service).put().uri("/internal/chaos").body(body).retrieve().toEntity(JsonNode.class);
    }

    ResponseEntity<JsonNode> relayOutboxNow() {
        return clients.get(Service.ORDER).post().uri("/internal/outbox/relay-now")
                .retrieve().toEntity(JsonNode.class);
    }

    ResponseEntity<JsonNode> controlConsumer(Service service, String action) {
        return clients.get(service).post().uri("/internal/consumers/{action}", action)
                .retrieve().toEntity(JsonNode.class);
    }

    void reset(Service service) {
        clients.get(service).post().uri("/internal/reset").retrieve().toBodilessEntity();
    }
}
