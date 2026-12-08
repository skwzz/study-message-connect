package com.study.messageconnect.observatory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.MissingNode;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;

import static com.study.messageconnect.observatory.DomainServiceClient.Service;

@Component
public class ServiceHealthPoller {
    private final DomainServiceClient client;
    private final SseBroadcaster broadcaster;
    private final Map<Service, ServiceState> states = new EnumMap<>(Service.class);

    public ServiceHealthPoller(DomainServiceClient client, SseBroadcaster broadcaster) {
        this.client = client;
        this.broadcaster = broadcaster;
        for (Service service : Service.values()) {
            states.put(service, unavailable(service));
        }
    }

    @Scheduled(fixedDelay = 3000)
    public void poll() {
        for (Service service : Service.values()) {
            refresh(service);
        }
    }

    synchronized ServiceState latest(Service service) {
        return states.get(service);
    }

    List<ServiceStatus> statuses() {
        return Arrays.stream(Service.values()).map(service -> latest(service).status()).toList();
    }

    ServiceState refresh(Service service) {
        ServiceState state;
        try {
            JsonNode data = client.state(service);
            state = data != null && data.isObject() ? available(service, data) : unavailable(service);
        } catch (RestClientException failure) {
            state = unavailable(service);
        }
        synchronized (this) {
            states.put(service, state);
        }
        broadcaster.broadcast(SseBroadcaster.Event.SERVICE_STATUS, state.status());
        return state;
    }

    private ServiceState available(Service service, JsonNode data) {
        var chaos = data.path("chaosConfig");
        var counters = data.path("metrics");
        var metrics = new ServiceMetrics(counters.path("processedCount").asLong(),
                counters.path("duplicateSkippedCount").asLong(), counters.path("errorCount").asLong());
        var status = new ServiceStatus(service.serviceName(), true,
                "PAUSED".equals(data.path("consumerState").asText()) ? "PAUSED" : "RUNNING",
                chaos.isObject() ? chaos : service.defaultChaos, metrics);
        return new ServiceState(status, data);
    }

    private ServiceState unavailable(Service service) {
        return new ServiceState(new ServiceStatus(service.serviceName(), false, "RUNNING",
                service.defaultChaos, new ServiceMetrics(0, 0, 0)), MissingNode.getInstance());
    }

    record ServiceState(ServiceStatus status, JsonNode data) {}
    public record ServiceStatus(String service, boolean up, String consumerState, Object chaosConfig,
                                ServiceMetrics metrics) {}
    public record ServiceMetrics(long processedCount, long duplicateSkippedCount, long errorCount) {}
}
