# Ch 04. Fan-out · Key 기반 순서 보장 · Saga Choreography & 보상 트랜잭션

> **대상 Phase**: Phase 2 (`inventory-service` + `order-service` Saga 구현 완료)  
> **학습 목표**: 하나의 토픽(`order.events`)을 서로 다른 Consumer Group(`payment-group`, `inventory-group`)이 독립적으로 소비하는 **Fan-out 구조**, Partition Key(`orderId` vs `NULL`)에 따른 **순서 보장과 순서 역전(`ORDERING_VIOLATION`) 탐지**, 그리고 결제·재고 결과를 모아 확정(`ORDER_CONFIRMED`)하거나 보상 취소(`ORDER_CANCELLED` → `STOCK_RELEASED`)하는 **Event Choreography Saga**를 실제 코드로 따라간다.

---

## 1. 실무 배경: 왜 Fan-out·순서 보장·Saga 보상이 중요한가?

1. **Fan-out과 독립 오프셋 (Consumer Group 격리)**
   - 주문 1건이 생성되면 결제 서비스와 재고 서비스가 각자 일을 처리해야 한다.
   - 두 서비스가 **서로 다른 `group.id`(`payment-group`, `inventory-group`)**로 `order.events`를 구독하면, 브로커는 동일 메시지를 양쪽 그룹에 모두 전달하고 각 그룹의 Committed Offset을 완전히 독립적으로 관리한다.
   - 따라서 결제 서비스가 `PAUSE`되거나 장애가 나더라도 재고 서비스는 지연 없이 자기 오프셋을 전진시킬 수 있다.
2. **Partition Key와 메시지 순서 역전 (`ORDERING_VIOLATION`)**
   - Kafka는 토픽 전체가 아니라 **단일 파티션 내부에서만 FIFO 순서를 보장**한다.
   - `ORDER_CREATED`와 `ORDER_CANCELLED`가 모두 `key = orderId`로 발행되면 같은 파티션에 적재되어 반드시 생성 → 취소 순서로 소비된다.
   - 반대로 Key를 `NULL`(Round-Robin)로 발행하면 두 이벤트가 서로 다른 파티션(`P0`, `P2`)에 분산되고, 멀티 스레드 컨슈머(`concurrency: 3`)에서 `ORDER_CANCELLED`가 `ORDER_CREATED`보다 먼저 처리되는 **순서 역전 장애**가 발생한다.
3. **분산 트랜잭션 없는 정합성: Saga Choreography & 보상**
   - 결제는 성공했는데 재고가 품절(`STOCK_REJECTED`)이거나, 재고는 예약(`STOCK_RESERVED`)됐는데 결제가 거절(`PAYMENT_FAILED`)될 수 있다.
   - `order-service`의 `order-saga-group`이 양쪽 결과 토픽(`payment.events`, `inventory.events`)을 구독해 둘 다 성공하면 `ORDER_CONFIRMED`, 한쪽이라도 실패하면 `ORDER_CANCELLED` 보상 이벤트를 발행하고, `inventory-service`가 이를 받아 예약했던 재고를 원복(`STOCK_RELEASED`)한다.
   - 또한 두 결과 이벤트가 **서로 다른 컨슈머 스레드에서 동시에 도착**할 수 있으므로, `orders` 행을 **비관적 락(`SELECT ... FOR UPDATE`)**으로 잠가 Lost Update를 방지한다.

### 1.1 사가(Saga) 패턴이란?

**사가(Saga) 패턴**은 마이크로서비스(MSA)처럼 DB가 서비스마다 분리된 환경에서, 단일 `@Transactional` 롤백 대신 **"각 서비스의 로컬 트랜잭션 + 중간 실패 시 이전 작업을 되돌리는 보상 트랜잭션(Compensating Transaction)"**으로 최종 데이터 정합성을 맞추는 실무 패턴이다.

- **모놀리식 vs MSA**:
  - 단일 DB(모놀리식)에서는 주문 저장·재고 차감·결제를 하나의 `@Transactional`로 묶어 결제 실패 시 DB가 자동 `ROLLBACK` 해준다.
  - 분리된 DB(`order_svc`, `payment_svc`, `inventory_svc`)에서는 이미 커밋된 재고 예약을 DB 수준에서 자동 롤백할 수 없으므로, 결제 실패(`PAYMENT_FAILED`)를 감지하면 `ORDER_CANCELLED` 보상 이벤트를 발행해 `inventory-service`가 예약 재고를 다시 돌려놓는(`STOCK_RELEASED`) **반대 동작 트랜잭션**을 실행한다.
- **두 가지 구현 방식 비교**:

| 방식 | 비유 | 동작 방식 | 특징 |
|---|---|---|---|
| **코레오그래피 (Choreography)** | 무용수들이 음악(이벤트)에 맞춰 각자 춤춤 | 중앙 지휘자 없이 각 서비스가 **Kafka 이벤트를 발행·구독**하며 다음 단계와 보상을 연쇄 수행 | 서비스 간 결합도가 낮고 Kafka 이벤트 스트리밍에 적합 (**이 프로젝트 방식**) |
| **오케스트레이션 (Orchestration)** | 오케스트라 지휘자가 한 명씩 지시 | 별도 **Saga Orchestrator**가 "결제 → 재고 예약 → 실패 시 재고 해제" 순서를 중앙에서 명령 | 복잡한 업무 흐름을 한곳에서 파악하기 쉬우나 지휘자 서비스에 로직 집중 |

---

## 2. 동작 흐름 다이어그램 (Mermaid)

### 2.1 정상 확정 vs Saga 보상 시퀀스

```mermaid
sequenceDiagram
    participant O as order-service (order-saga-group)
    participant K as Kafka Broker
    participant P as payment-service (payment-group)
    participant I as inventory-service (inventory-group)

    O->>K: order.events [ORDER_CREATED, key=orderId]
    par Independent Fan-out
        K->>P: payment-group consumes
        K->>I: inventory-group consumes
    end

    rect rgba(16, 185, 129, 0.14)
        Note over O,I: 정상 경로 (양측 성공 -> 확정)
        P->>K: payment.events [PAYMENT_APPROVED]
        I->>K: inventory.events [STOCK_RESERVED]
        K->>O: order-saga-group (SELECT FOR UPDATE)
        O->>K: order.events [ORDER_CONFIRMED via Outbox]
    end

    rect rgba(244, 63, 94, 0.14)
        Note over O,I: 보상 경로 (결제 실패 -> 예약 재고 해제)
        P->>K: payment.events [PAYMENT_FAILED]
        I->>K: inventory.events [STOCK_RESERVED]
        K->>O: order-saga-group detects failure
        O->>K: order.events [ORDER_CANCELLED via Outbox]
        K->>I: inventory-group consumes ORDER_CANCELLED
        I->>K: inventory.events [STOCK_RELEASED]
    end
```

### 2.2 Key=`NULL`일 때 순서 역전(`ORDERING_VIOLATION`) 탐지 흐름

```mermaid
flowchart LR
    REQ["Create + Immediate Cancel (Key=NULL)"]
    REQ --> P0["order.events P0: ORDER_CREATED"]
    REQ --> P2["order.events P2: ORDER_CANCELLED"]
    P2 -->|"먼저 소비됨"| INV["inventory-service (concurrency=3)"]
    INV -->|"reservations에 orderId 없음"| ANOM["lab.anomalies: ORDERING_VIOLATION (HIGH)"]
    ANOM --> OBS["observatory-service -> SSE ANOMALY_DETECTED"]
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 재고 예약·품절·보상 해제 및 순서 역전 탐지 (`OrderEventsInventoryListener`)

- **파일 위치**: [OrderEventsInventoryListener.java](../../backend/inventory-service/src/main/java/com/study/messageconnect/inventory/OrderEventsInventoryListener.java#L141-L175)
- **핵심 포인트**:
  - 품절 시에도 `Status.REJECTED` 예약 이력을 저장해 두어, 이후 Saga 보상 `ORDER_CANCELLED`가 도착했을 때 정상적인 보상 스킵(`status != RESERVED`)과 진짜 순서 역전(`reservation == null`)을 정확히 구분한다.
  - `reservation == null`이면 `ORDER_CANCELLED`가 `ORDER_CREATED`보다 먼저 도착한 것이므로 즉시 `lab.anomalies`로 `ORDERING_VIOLATION`을 발행한다.
  - *(실무 참고: Ch 03에서 정리한 것처럼, 실제 운영 환경에서는 `inventory-service`의 결과 이벤트 발행에도 `order-service`와 동일하게 Outbox 패턴을 적용해 DB 트랜잭션과 Kafka 네트워크 I/O를 분리하는 것이 정석이다.)*

```java
        int available = item == null ? 0 : item.getAvailableQty();
        if (available < quantity || config.forceOutOfStock()) {
            // 품절 거절도 REJECTED로 기록해 두어야 뒤따르는 정상 Saga 취소와 순서 역전을 구분할 수 있다.
            reservations.save(new InventoryReservationEntity(orderId, code, quantity, Status.REJECTED));
            return EventEnvelope.of(traceId, EventType.STOCK_REJECTED, SERVICE,
                    new StockRejectedPayload(orderId, code, quantity, available, "OUT_OF_STOCK"));
        }

        item.reserve(quantity);
        reservations.save(new InventoryReservationEntity(orderId, code, quantity, Status.RESERVED));
        return EventEnvelope.of(traceId, EventType.STOCK_RESERVED, SERVICE,
                new StockReservedPayload(orderId, code, quantity, item.getAvailableQty()));
```

```java
    private EventEnvelope<?> release(String traceId, UUID orderId) {
        var reservation = reservations.findByOrderId(orderId).orElse(null);
        if (reservation == null) {
            return EventEnvelope.of(traceId, EventType.ANOMALY_REPORTED, SERVICE,
                    new AnomalyReportedPayload(AnomalyType.ORDERING_VIOLATION, AnomalySeverity.HIGH, orderId, SERVICE,
                            "ORDER_CANCELLED arrived before ORDER_CREATED for orderId=" + orderId,
                            Map.of("expectedState", "RESERVED", "actualState", "NOT_FOUND")));
        }
        if (reservation.getStatus() != Status.RESERVED) {
            return null;
        }
        ...
        item.release(quantity);
        reservation.release();
        return EventEnvelope.of(traceId, EventType.STOCK_RELEASED, SERVICE,
                new StockReleasedPayload(orderId, code, quantity, item.getAvailableQty()));
    }
```

### 3.2 비관적 락(`findForUpdate`) + Outbox 기반 Saga 상태 전이 (`OrderSagaService`)

- **파일 위치**: [OrderSagaService.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OrderSagaService.java#L31-L78)
- **핵심 포인트**:
  - `payment.events`와 `inventory.events`는 별도 토픽·스레드에서 동시에 도착할 수 있으므로 `orders.findForUpdate(orderId)`로 행 잠금을 걸어 두 결과를 안전하게 병합한다.
  - `ORDER_CONFIRMED`와 보상 `ORDER_CANCELLED` 역시 `outbox.save(outgoing)`로 Outbox 트랜잭션에 함께 저장한다.

```java
    @Transactional
    public Result process(EventEnvelope<JsonNode> event, boolean outboxEnabled) {
        ...
        if (processedEvents.claim(eventId, GROUP_ID) == 0) {
            return new Result(Outcome.DUPLICATE, null);
        }

        // 결제·재고 결과 이벤트가 서로 다른 컨슈머 스레드에서 동시 도착할 수 있으므로 행 잠금 사용
        var order = orders.findForUpdate(orderId).orElse(null);
        if (order == null) {
            return new Result(Outcome.IGNORED, null);
        }

        order.recordOutcome(type);
        var outgoing = transition(order);
        if (outgoing != null && outboxEnabled) {
            outbox.save(outgoing);
            outgoing = null;
        }
        return new Result(Outcome.PROCESSED, outgoing);
    }
```

### 3.3 다중 토픽 Saga 리스너 (`OrderSagaListener`)

- **파일 위치**: [OrderSagaListener.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OrderSagaListener.java#L39-L56)
- **핵심 포인트**: 하나의 리스너가 `payment.events`와 `inventory.events`를 함께 구독하고, `saga.process(...)` DB 커밋이 완료된 직후에만 `ack.acknowledge()`를 호출한다.

```java
    @KafkaListener(id = LISTENER_ID, topics = {TopicNames.PAYMENT_EVENTS, TopicNames.INVENTORY_EVENTS},
            groupId = OrderSagaService.GROUP_ID)
    public void onEvent(JsonNode value, Acknowledgment ack) {
        var config = chaos.get();
        var result = saga.process(mapper.convertValue(value, ENVELOPE), config.outboxEnabled());
        ...
        ack.acknowledge();
    }
```

---

## 4. 직접 따라하기 (Hands-on Check)

1. **Fan-out 독립 오프셋 확인**:
   - `Lag Monitor` 탭에서 `payment-group`의 `Pause` 버튼을 누른 뒤 주문을 5건 발행한다.
   - `order.events` 파티션 바에서 `payment-group`의 Lag는 5로 쌓이는 동안 `inventory-group`은 Lag 0으로 정상 전진한다. `Resume`을 누르면 밀린 5건을 따라잡고 주문이 `CONFIRMED`로 전환된다.
2. **Saga 보상 트랜잭션 확인**:
   - 시드 재고가 2개인 `SKU-LIMITED`를 수량 5로 주문하거나, `payment-service`에 `forceDecline: true`를 설정하고 주문한다.
   - `Trace & State` 탭에서 `ORDER_CREATED → STOCK_RESERVED → PAYMENT_FAILED → ORDER_CANCELLED → STOCK_RELEASED` 워터폴과 `inventory_items`의 가용 재고 원복을 확인한다.
3. **순서 깨짐(`ORDERING_VIOLATION`) 실험**:
   - `POST /api/orders/create-and-cancel`을 `keyStrategy: "NULL"`로 여러 번 호출하면, 서로 다른 파티션에서 취소가 먼저 도착할 때 `Trace & State` 상단에 적색 `ORDERING_VIOLATION` 경고가 표시된다.

---

## 5. 핵심 설정값 치트시트

| 패턴 / 설정 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| 독립 Consumer Group | `payment-group` / `inventory-group` / `order-saga-group` | 동일 토픽을 서비스별로 독립 오프셋으로 Fan-out 소비 |
| `concurrency` | `3` (파티션 3개와 1:1) | 파티션 단위 병렬 처리 극대화; 단 Key=`NULL`일 때 순서 역전 가능성 증가 |
| `SELECT ... FOR UPDATE` | `orders.findForUpdate(orderId)` | 병렬 도착하는 결제/재고 결과 이벤트의 동시 상태 갱신 충돌(Lost Update) 방지 |
| `Status.REJECTED` 예약 기록 | `inventory_reservations` | 품절 후 정상 Saga 취소와 순서 역전(`NOT_FOUND`)을 정확히 구별 |
