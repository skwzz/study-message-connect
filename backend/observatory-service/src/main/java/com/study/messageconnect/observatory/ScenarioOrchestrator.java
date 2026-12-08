package com.study.messageconnect.observatory;

import com.study.messageconnect.common.chaos.OrderChaosConfig;
import com.study.messageconnect.common.chaos.PaymentChaosConfig;
import com.study.messageconnect.common.event.KeyStrategy;
import com.study.messageconnect.common.event.RetryMode;
import com.study.messageconnect.common.topic.TopicNames;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import static com.study.messageconnect.observatory.DomainServiceClient.Service.INVENTORY;
import static com.study.messageconnect.observatory.DomainServiceClient.Service.ORDER;
import static com.study.messageconnect.observatory.DomainServiceClient.Service.PAYMENT;

@Service
public class ScenarioOrchestrator {
    private static final String PRODUCT = "SKU-KEYBOARD";
    private final DomainServiceClient services;
    private final OrderCommandController orders;
    private final ServiceHealthPoller health;

    public ScenarioOrchestrator(DomainServiceClient services, OrderCommandController orders,
                                ServiceHealthPoller health) {
        this.services = services;
        this.orders = orders;
        this.health = health;
    }

    List<Metadata> list() {
        return Arrays.stream(Scenario.values()).map(scenario -> scenario.metadata).toList();
    }

    synchronized Result apply(String id, String phaseValue, boolean autoTrigger) {
        var scenario = Arrays.stream(Scenario.values())
                .filter(candidate -> candidate.metadata.id().equals(id))
                .findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown scenario"));
        var phase = switch (phaseValue) {
            case "PROBLEM" -> Phase.PROBLEM;
            case "SOLUTION" -> Phase.SOLUTION;
            case null, default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid scenario phase");
        };
        boolean problem = phase == Phase.PROBLEM;
        var appliedChaos = new LinkedHashMap<String, Object>();
        try {
            for (var service : DomainServiceClient.Service.values()) {
                services.updateChaos(service, service.defaultChaos);
                appliedChaos.put(service.key, service.defaultChaos);
            }
            boolean pausePayment = scenario == Scenario.FANOUT && problem;
            services.controlConsumer(ORDER, "resume");
            services.controlConsumer(INVENTORY, "resume");
            services.controlConsumer(PAYMENT, pausePayment ? "pause" : "resume");

            switch (scenario) {
                case DUAL_WRITE -> {
                    if (problem) updateChaos(ORDER, new OrderChaosConfig(false, true, 1), appliedChaos);
                }
                case DUPLICATE -> {
                    updateChaos(ORDER, new OrderChaosConfig(true, false, 2), appliedChaos);
                    if (problem) updateChaos(PAYMENT, new PaymentChaosConfig(false, 0, false, 0,
                            RetryMode.NON_BLOCKING), appliedChaos);
                }
                case RETRY -> updateChaos(PAYMENT, new PaymentChaosConfig(true, 100, false, 0,
                        problem ? RetryMode.BLOCKING : RetryMode.NON_BLOCKING), appliedChaos);
                case SLOW -> {
                    if (problem) updateChaos(PAYMENT, new PaymentChaosConfig(true, 0, false, 4000,
                            RetryMode.NON_BLOCKING), appliedChaos);
                }
                case SAGA -> {
                    if (problem) updateChaos(PAYMENT, new PaymentChaosConfig(true, 0, true, 0,
                            RetryMode.NON_BLOCKING), appliedChaos);
                }
                case ORDERING, HOT_PARTITION, POISON, FANOUT -> { }
            }

            var actions = autoTrigger ? trigger(scenario, problem) : List.<String>of();
            var metadata = scenario.metadata;
            return new Result(id, phase, !actions.isEmpty(),
                    problem ? metadata.problemSummary() : metadata.solutionSummary(),
                    Map.copyOf(appliedChaos), actions, scenario.nextStep(problem));
        } finally {
            health.poll();
        }
    }

    private void updateChaos(DomainServiceClient.Service service, Object config, Map<String, Object> appliedChaos) {
        services.updateChaos(service, config);
        appliedChaos.put(service.key, config);
    }

    private List<String> trigger(Scenario scenario, boolean problem) {
        return switch (scenario) {
            case DUAL_WRITE, DUPLICATE, SAGA -> {
                createOrder();
                yield List.of("주문 1건 생성");
            }
            case ORDERING -> {
                var key = problem ? KeyStrategy.NULL : KeyStrategy.ORDER_ID;
                var request = new OrderCommandController.CreateAndCancel(PRODUCT, 1, key);
                for (int index = 0; index < 5; index++) {
                    orders.createAndCancel(request);
                }
                yield List.of("주문 생성 및 취소 5회 (" + key + ")");
            }
            case HOT_PARTITION -> burst(30, problem ? KeyStrategy.FIXED_KEY : KeyStrategy.ORDER_ID);
            case POISON -> {
                if (problem) {
                    orders.inject(new OrderCommandController.PoisonPill(TopicNames.ORDER_EVENTS, null, "{broken"));
                }
                createOrder();
                yield problem ? List.of("잘못된 JSON 1건 발행", "정상 주문 1건 생성") : List.of("정상 주문 1건 생성");
            }
            case RETRY -> burst(6, KeyStrategy.ORDER_ID);
            case SLOW -> problem ? burst(25, KeyStrategy.ORDER_ID) : List.of();
            case FANOUT -> problem ? burst(10, KeyStrategy.ORDER_ID) : List.of();
        };
    }

    private void createOrder() {
        orders.create(new OrderCommandController.CreateOrder("cust-lab", PRODUCT, 1,
                BigDecimal.valueOf(150000), KeyStrategy.ORDER_ID));
    }

    private List<String> burst(int count, KeyStrategy key) {
        orders.burst(new OrderCommandController.BurstOrder(count, PRODUCT, key, 0));
        return List.of("주문 " + count + "건 일괄 발행 (" + key + ")");
    }

    public enum Phase { PROBLEM, SOLUTION }

    public record Metadata(String id, String title, String category, String problemSummary, String solutionSummary,
                           List<String> observePoints, String recommendedTab) {}

    public record Result(String scenarioId, Phase phase, boolean autoTriggered, String summary,
                         Map<String, Object> appliedChaos, List<String> triggeredActions, String nextStep) {}

    private enum Scenario {
        DUAL_WRITE("dual-write-outbox", "Dual-Write와 Transactional Outbox", "발행 정합성",
                "주문은 DB에 커밋되지만 Kafka 발행이 누락됩니다.",
                "주문과 Outbox 레코드를 함께 저장하고 Relay가 이벤트를 발행합니다.",
                "topology", "Orphan Anomaly", "Outbox 상태와 주문 이벤트"),
        DUPLICATE("duplicate-idempotency", "중복 전달과 멱등성", "컨슈머 정합성",
                "동일 이벤트가 결제에서 두 번 처리됩니다.",
                "같은 이벤트를 두 번 발행하고 결제 컨슈머가 중복을 건너뜁니다.",
                "topology", "동일 주문의 결제 내역", "중복 스킵 카운트"),
        ORDERING("ordering-key", "이벤트 순서와 Partition Key", "파티셔닝",
                "키가 없으면 주문 생성과 취소가 서로 다른 파티션에 기록될 수 있습니다.",
                "주문 ID를 키로 사용해 같은 파티션에서 생성과 취소 순서를 유지합니다.",
                "trace", "생성·취소 이벤트의 Partition과 Offset", "Ordering Violation"),
        HOT_PARTITION("hot-partition", "Hot Partition", "파티셔닝",
                "고정 키가 주문을 한 파티션에 집중시킵니다.",
                "주문 ID 키로 주문을 여러 파티션에 분산합니다.",
                "lag", "파티션별 Offset 증가량", "파티션별 Consumer Lag"),
        POISON("poison-pill", "Poison Pill과 DLT", "오류 격리",
                "잘못된 JSON이 주문 이벤트 역직렬화에 실패합니다.",
                "실패 레코드는 DLT에 격리되고 정상 주문은 계속 처리됩니다.",
                "dlt", "역직렬화 예외와 Raw Payload", "정상 후속 주문 처리"),
        RETRY("blocking-vs-nonblocking", "Blocking과 Non-blocking Retry", "재시도",
                "동기 재시도가 이후 레코드 처리를 지연시킵니다.",
                "Retry Topic으로 실패 레코드를 옮겨 메인 토픽 처리를 이어갑니다.",
                "lag", "payment-group Lag", "Retry Topic과 DLT"),
        SLOW("slow-consumer-lag", "느린 컨슈머와 Lag", "컨슈머 성능",
                "결제 처리 지연으로 Consumer Lag가 쌓입니다.",
                "결제 처리 지연을 제거해 밀린 이벤트를 따라잡습니다.",
                "lag", "payment-group Lag", "Consumer Group 상태"),
        FANOUT("fanout-pause-resume", "Fan-out과 독립 Offset", "컨슈머 그룹",
                "결제를 일시중지해도 재고 그룹은 주문 처리를 계속합니다.",
                "결제 그룹이 재개되면 미처리 Offset부터 따라잡습니다.",
                "lag", "결제·재고 그룹의 Committed Offset", "결제 그룹 Lag"),
        SAGA("saga-compensation", "Saga 보상 트랜잭션", "분산 트랜잭션",
                "결제 거절로 주문이 취소되면 재고 예약을 보상합니다.",
                "정상 결제와 재고 예약이 완료되면 새 주문이 확정됩니다.",
                "trace", "ORDER_CANCELLED와 STOCK_RELEASED", "정상 주문의 ORDER_CONFIRMED");

        private final Metadata metadata;

        Scenario(String id, String title, String category, String problem, String solution, String tab,
                 String... observePoints) {
            metadata = new Metadata(id, title, category, problem, solution, List.of(observePoints), tab);
        }

        String nextStep(boolean problem) {
            if (this == POISON && !problem) {
                return "DLT Console에서 격리된 레코드의 페이로드를 수정하고 Replay하세요.";
            }
            return "관측 포인트를 확인하세요. " + String.join(", ", metadata.observePoints());
        }
    }
}
