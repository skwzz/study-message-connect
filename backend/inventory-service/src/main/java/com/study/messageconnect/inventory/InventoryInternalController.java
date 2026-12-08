package com.study.messageconnect.inventory;

import com.study.messageconnect.common.chaos.InventoryChaosConfig;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;

@RestController
@RequestMapping("/internal")
public class InventoryInternalController {
    private final InventoryItemRepository items;
    private final InventoryReservationRepository reservations;
    private final ProcessedEventRepository processedEvents;
    private final InventoryChaosState chaos;
    private final InventoryMetrics metrics;
    private final KafkaListenerEndpointRegistry registry;
    private final TransactionTemplate transactions;

    public InventoryInternalController(InventoryItemRepository items, InventoryReservationRepository reservations,
                                       ProcessedEventRepository processedEvents, InventoryChaosState chaos,
                                       InventoryMetrics metrics, KafkaListenerEndpointRegistry registry,
                                       PlatformTransactionManager transactionManager) {
        this.items = items;
        this.reservations = reservations;
        this.processedEvents = processedEvents;
        this.chaos = chaos;
        this.metrics = metrics;
        this.registry = registry;
        this.transactions = new TransactionTemplate(transactionManager);
    }

    @GetMapping("/state")
    public State state() {
        return new State(items.findAllByOrderByProductCodeAsc(),
                reservations.findTop50ByOrderByUpdatedAtDescOrderIdDesc(),
                processedEvents.findTop50ByOrderByProcessedAtDescEventIdDesc(), chaos.get(),
                listener().isPauseRequested() ? "PAUSED" : "RUNNING", metrics.snapshot());
    }

    @GetMapping("/chaos")
    public InventoryChaosConfig getChaos() {
        return chaos.get();
    }

    @PutMapping("/chaos")
    public InventoryChaosConfig updateChaos(@RequestBody InventoryChaosConfig config) {
        if (config.artificialDelayMs() < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Inventory delay must be nonnegative");
        }
        return chaos.set(config);
    }

    @PostMapping("/consumers/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void pause() {
        listener().pause();
    }

    @PostMapping("/consumers/resume")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resume() {
        listener().resume();
    }

    @PostMapping("/reset")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void reset() {
        transactions.executeWithoutResult(status -> {
            items.clearInventoryState();
            items.saveAll(List.of(
                    new InventoryItemEntity("SKU-KEYBOARD", "Keyboard", 100),
                    new InventoryItemEntity("SKU-MONITOR", "Monitor", 50),
                    new InventoryItemEntity("SKU-LIMITED", "Limited Stock Item", 2)));
        });
        chaos.reset();
        metrics.reset();
    }

    private MessageListenerContainer listener() {
        var container = registry.getListenerContainer(OrderEventsInventoryListener.LISTENER_ID);
        if (container == null) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Inventory listener is unavailable");
        }
        return container;
    }

    public record State(List<InventoryItemEntity> inventoryItems,
                        List<InventoryReservationEntity> inventoryReservations,
                        List<ProcessedEventEntity> processedEvents, InventoryChaosConfig chaosConfig,
                        String consumerState, InventoryMetrics.Snapshot metrics) {
    }
}
