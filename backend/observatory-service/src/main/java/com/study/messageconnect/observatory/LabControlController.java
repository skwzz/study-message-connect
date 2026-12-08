package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClientException;
import org.springframework.web.server.ResponseStatusException;

import static com.study.messageconnect.observatory.DomainServiceClient.Service;

@RestController
@RequestMapping("/api")
public class LabControlController {
    private static final Logger log = LoggerFactory.getLogger(LabControlController.class);
    private final DomainServiceClient services;
    private final ServiceHealthPoller health;
    private final JdbcTemplate jdbc;

    private final AnomalyDetector detector;

    public LabControlController(DomainServiceClient services, ServiceHealthPoller health, JdbcTemplate jdbc,
                                AnomalyDetector detector) {
        this.services = services;
        this.health = health;
        this.jdbc = jdbc;
        this.detector = detector;
    }

    @PutMapping("/chaos/order")
    public ResponseEntity<JsonNode> orderChaos(@RequestBody OrderChaosConfig config) {
        return update(Service.ORDER, config);
    }

    @PutMapping("/chaos/payment")
    public ResponseEntity<JsonNode> paymentChaos(@RequestBody PaymentChaosConfig config) {
        return update(Service.PAYMENT, config);
    }

    @PutMapping("/chaos/inventory")
    public ResponseEntity<JsonNode> inventoryChaos(@RequestBody InventoryChaosConfig config) {
        return update(Service.INVENTORY, config);
    }

    private ResponseEntity<JsonNode> update(Service service, Object config) {
        var result = services.updateChaos(service, config);
        health.refresh(service);
        return result;
    }

    @PostMapping("/consumers/{service}/{action}")
    public ResponseEntity<JsonNode> consumer(@PathVariable String service, @PathVariable String action) {
        if (!List.of("pause", "resume").contains(action)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown consumer action");
        }
        Service target = switch (service) {
            case "order" -> Service.ORDER;
            case "payment" -> Service.PAYMENT;
            case "inventory" -> Service.INVENTORY;
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown consumer service");
        };
        var result = services.controlConsumer(target, action);
        health.refresh(target);
        return result;
    }

    @PostMapping("/lab/reset")
    public ResponseEntity<?> reset() {
        var failedServices = new ArrayList<String>();
        try {
            for (Service service : Service.values()) {
                try {
                    services.reset(service);
                } catch (RestClientException exception) {
                    failedServices.add(service.key);
                }
            }
            detector.reset(() -> jdbc.execute("""
                    TRUNCATE observatory_svc.observed_events, observatory_svc.dlt_records, observatory_svc.anomalies
                    """));
        } finally {
            for (Service service : Service.values()) {
                try {
                    services.controlConsumer(service, "resume");
                } catch (RestClientException exception) {
                    log.warn("Could not resume {} consumer after lab reset", service.serviceName(), exception);
                }
                health.refresh(service);
            }
        }
        if (!failedServices.isEmpty()) {
            return ResponseEntity.status(HttpStatus.BAD_GATEWAY).body(Map.of("failedServices", failedServices));
        }
        return ResponseEntity.noContent().build();
    }

    @PostMapping("/outbox/relay-now")
    public ResponseEntity<JsonNode> relayOutboxNow() {
        try {
            return services.relayOutboxNow();
        } finally {
            health.refresh(Service.ORDER);
        }
    }
}
