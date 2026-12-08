package com.study.messageconnect.observatory;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.topic.TopicNames;
import java.math.BigDecimal;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static com.study.messageconnect.common.event.KeyStrategy.*;
import static com.study.messageconnect.observatory.DomainServiceClient.Service;
import static com.study.messageconnect.observatory.DomainServiceClient.Service.*;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.startsWith;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class ScenarioControllerTest {
    private static final String PRODUCT = "SKU-KEYBOARD";
    private final DomainServiceClient services = mock(DomainServiceClient.class);
    private final OrderCommandController orders = mock(OrderCommandController.class);
    private final ServiceHealthPoller health = mock(ServiceHealthPoller.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(
            new ScenarioController(new ScenarioOrchestrator(services, orders, health))).build();

    @Test
    void listsMetadataForAllScenarios() throws Exception {
        mvc.perform(get("/api/scenarios"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[*].id", containsInAnyOrder(
                        "dual-write-outbox", "duplicate-idempotency", "ordering-key", "hot-partition",
                        "poison-pill", "blocking-vs-nonblocking", "slow-consumer-lag", "fanout-pause-resume",
                        "saga-compensation")))
                .andExpect(jsonPath("$[*].title", hasSize(9)))
                .andExpect(jsonPath("$[*].category", hasSize(9)))
                .andExpect(jsonPath("$[*].problemSummary", hasSize(9)))
                .andExpect(jsonPath("$[*].solutionSummary", hasSize(9)))
                .andExpect(jsonPath("$[*].observePoints", hasSize(9)))
                .andExpect(jsonPath("$[*].recommendedTab", hasSize(9)));
        verifyNoInteractions(services, orders, health);
    }

    @ParameterizedTest
    @MethodSource("phases")
    void appliesPhaseAndRunsRequestedCommands(Experiment experiment) throws Exception {
        var result = mvc.perform(post("/api/scenarios/{id}/apply", experiment.id())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"phase":"%s","autoTrigger":true}
                                """.formatted(experiment.phase())))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.scenarioId").value(experiment.id()))
                .andExpect(jsonPath("$.phase").value(experiment.phase()))
                .andExpect(jsonPath("$.autoTriggered").value(experiment.command() != Command.NONE))
                .andExpect(jsonPath("$.summary").isNotEmpty())
                .andExpect(jsonPath("$.appliedChaos.order").isMap())
                .andExpect(jsonPath("$.appliedChaos.payment").isMap())
                .andExpect(jsonPath("$.appliedChaos.inventory.idempotencyEnabled").value(true))
                .andExpect(jsonPath("$.triggeredActions", hasSize(switch (experiment.command()) {
                    case NONE -> 0;
                    case POISON -> 2;
                    default -> 1;
                })))
                .andExpect(jsonPath("$.nextStep").isNotEmpty());
        if (experiment.id().equals("poison-pill") && experiment.phase().equals("SOLUTION")) {
            result.andExpect(jsonPath("$.nextStep", startsWith("DLT Console")));
        }

        var ordered = inOrder(services, orders, health);
        for (Service service : Service.values()) {
            ordered.verify(services).updateChaos(service, service.defaultChaos);
        }
        ordered.verify(services).controlConsumer(ORDER, "resume");
        ordered.verify(services).controlConsumer(INVENTORY, "resume");
        ordered.verify(services).controlConsumer(PAYMENT, experiment.pausePayment() ? "pause" : "resume");
        for (Service service : Service.values()) {
            if (experiment.overrides().containsKey(service)) {
                ordered.verify(services).updateChaos(service, experiment.overrides().get(service));
            }
        }
        var create = new OrderCommandController.CreateOrder("cust-lab", PRODUCT, 1,
                BigDecimal.valueOf(150000), ORDER_ID);
        switch (experiment.command()) {
            case CREATE -> ordered.verify(orders).create(create);
            case CREATE_AND_CANCEL -> ordered.verify(orders, times(5)).createAndCancel(
                    new OrderCommandController.CreateAndCancel(PRODUCT, 1, experiment.key()));
            case BURST -> ordered.verify(orders).burst(
                    new OrderCommandController.BurstOrder(experiment.count(), PRODUCT, experiment.key(), 0));
            case POISON -> {
                ordered.verify(orders).inject(new OrderCommandController.PoisonPill(
                        TopicNames.ORDER_EVENTS, null, "{broken"));
                ordered.verify(orders).create(create);
            }
            case NONE -> { }
        }
        ordered.verify(health).poll();
        verifyNoMoreInteractions(services, orders, health);
    }

    @Test
    void appliesSettingsWithoutPublishingWhenAutoTriggerIsDisabled() throws Exception {
        mvc.perform(post("/api/scenarios/fanout-pause-resume/apply").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"phase":"PROBLEM","autoTrigger":false}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.autoTriggered").value(false))
                .andExpect(jsonPath("$.triggeredActions").isEmpty());

        verify(services).controlConsumer(PAYMENT, "pause");
        verifyNoInteractions(orders);
        verify(health).poll();
    }

    @Test
    void rejectsUnknownScenarioBeforeChangingState() throws Exception {
        mvc.perform(post("/api/scenarios/unknown/apply").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"phase":"PROBLEM","autoTrigger":true}
                                """))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(services, orders, health);
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "\"problem\"", "\"INVALID\"", "1"})
    void rejectsInvalidPhaseBeforeChangingState(String phase) throws Exception {
        mvc.perform(post("/api/scenarios/dual-write-outbox/apply").contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"phase":%s,"autoTrigger":true}
                                """.formatted(phase)))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(services, orders, health);
    }

    static Stream<Experiment> phases() {
        return Stream.of(
                new Experiment("dual-write-outbox", "PROBLEM", Command.CREATE,
                        Map.of(ORDER, new OrderChaosConfig(false, true, 1))),
                new Experiment("dual-write-outbox", "SOLUTION", Command.CREATE),
                new Experiment("duplicate-idempotency", "PROBLEM", Command.CREATE,
                        Map.of(ORDER, new OrderChaosConfig(true, false, 2),
                                PAYMENT, new PaymentChaosConfig(false, 0, false, 0, RetryMode.NON_BLOCKING))),
                new Experiment("duplicate-idempotency", "SOLUTION", Command.CREATE,
                        Map.of(ORDER, new OrderChaosConfig(true, false, 2))),
                new Experiment("ordering-key", "PROBLEM", Command.CREATE_AND_CANCEL, NULL, 5),
                new Experiment("ordering-key", "SOLUTION", Command.CREATE_AND_CANCEL, ORDER_ID, 5),
                new Experiment("hot-partition", "PROBLEM", Command.BURST, FIXED_KEY, 30),
                new Experiment("hot-partition", "SOLUTION", Command.BURST, ORDER_ID, 30),
                new Experiment("poison-pill", "PROBLEM", Command.POISON),
                new Experiment("poison-pill", "SOLUTION", Command.CREATE),
                retry("PROBLEM", RetryMode.BLOCKING),
                retry("SOLUTION", RetryMode.NON_BLOCKING),
                new Experiment("slow-consumer-lag", "PROBLEM", Command.BURST, ORDER_ID, 25,
                        Map.of(PAYMENT, new PaymentChaosConfig(true, 0, false, 4000, RetryMode.NON_BLOCKING))),
                new Experiment("slow-consumer-lag", "SOLUTION", Command.NONE),
                new Experiment("fanout-pause-resume", "PROBLEM", Command.BURST, ORDER_ID, 10),
                new Experiment("fanout-pause-resume", "SOLUTION", Command.NONE),
                new Experiment("saga-compensation", "PROBLEM", Command.CREATE,
                        Map.of(PAYMENT, new PaymentChaosConfig(true, 0, true, 0, RetryMode.NON_BLOCKING))),
                new Experiment("saga-compensation", "SOLUTION", Command.CREATE));
    }

    private static Experiment retry(String phase, RetryMode mode) {
        return new Experiment("blocking-vs-nonblocking", phase, Command.BURST, ORDER_ID, 6,
                Map.of(PAYMENT, new PaymentChaosConfig(true, 100, false, 0, mode)));
    }

    private enum Command { NONE, CREATE, CREATE_AND_CANCEL, BURST, POISON }

    private record Experiment(String id, String phase, Command command, KeyStrategy key, int count,
                              Map<Service, Object> overrides) {
        Experiment(String id, String phase, Command command) {
            this(id, phase, command, Map.of());
        }

        Experiment(String id, String phase, Command command, Map<Service, Object> overrides) {
            this(id, phase, command, ORDER_ID, 0, overrides);
        }

        Experiment(String id, String phase, Command command, KeyStrategy key, int count) {
            this(id, phase, command, key, count, Map.of());
        }

        boolean pausePayment() {
            return id.equals("fanout-pause-resume") && phase.equals("PROBLEM");
        }
    }
}
