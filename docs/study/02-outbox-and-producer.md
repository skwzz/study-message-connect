# Ch 02. 실무 Producer 설정 · Key 전략 · Transactional Outbox Pattern

> **대상 Phase**: Phase 1 (`order-service`) + Phase 4 (`dual-write-outbox` 원클릭 시나리오 & `POST /api/outbox/relay-now`) 완료  
> **학습 목표**: 현업에서 가장 자주 발생하는 **Dual-Write 정합성 깨짐(DB 커밋 O / Kafka 발행 X)**을 Transactional Outbox Pattern으로 해결하는 원리와, Partition Key 전략(`ORDER_ID` / `CUSTOMER_ID` / `FIXED_KEY` / `NULL`)이 파티션 분배 및 순서 보장에 미치는 영향을 실제 코드로 따라간다.

---

## 1. 실무 배경: 왜 단순 `DB 저장 + Kafka send`는 위험한가?

1. **Dual-Write 문제**
   - DB 트랜잭션과 Kafka 브로커 발행은 서로 다른 분산 시스템이므로 하나의 ACID 트랜잭션으로 묶을 수 없다.
   - DB 커밋 직후 네트워크 단절이나 애플리케이션 크래시가 발생하면 **DB에는 주문이 존재하지만 결제·재고 서비스는 아무 이벤트도 받지 못하는 고아 주문(Orphan Order)**이 생긴다.
2. **Transactional Outbox 해결 원리**
   - 주문(`orders`)과 발행할 이벤트(`outbox_events`, `status = PENDING`)를 **동일한 PostgreSQL 로컬 트랜잭션** 안에서 함께 저장한다.
   - 별도 릴레이 스케줄러(`OutboxRelayScheduler`)가 `FOR UPDATE SKIP LOCKED`로 `PENDING` 레코드를 안전하게 잠그고 Kafka에 발행한 뒤, 브로커 ACK를 받은 레코드만 `PUBLISHED`로 전이한다.
   - 다중 인스턴스로 `order-service`를 확장해도 `SKIP LOCKED` 덕분에 서로 다른 인스턴스가 같은 Outbox 행을 중복 잠금하지 않는다.
3. **Partition Key 전략과 순서·편중 트레이드오프**
   - Kafka는 **같은 파티션 안에서만 순서를 보장**한다. `orderId`를 Key로 고정하면 동일 주문의 `ORDER_CREATED` → `ORDER_CANCELLED`가 항상 같은 파티션에 순차 적재된다.
   - 반대로 Key를 `FIXED_KEY`로 고정하면 Hot Partition 편중이 발생하고, `NULL`로 두면 Round-Robin으로 분산되어 순서가 깨질 수 있다.

---

## 2. 동작 흐름 다이어그램 (Mermaid)

```mermaid
sequenceDiagram
    participant C as Client / Observatory
    participant SVC as OrderCommandService
    participant TX as OrderWriteTransaction
    participant DB as PostgreSQL (order_svc)
    participant RELAY as OutboxRelayScheduler
    participant PUB as OrderEventPublisher
    participant K as Kafka (order.events)

    rect rgba(16, 185, 129, 0.14)
        Note over C,K: Production Mode (outboxEnabled = true)
        C->>SVC: POST /orders
        SVC->>TX: create(request, outboxEnabled=true)
        TX->>DB: BEGIN -> INSERT orders + INSERT outbox_events(PENDING) -> COMMIT
        SVC-->>C: 201 Created (outboxUsed=true, published=false)
        loop Every 200ms
            RELAY->>DB: SELECT ... WHERE status=PENDING LIMIT 50 FOR UPDATE SKIP LOCKED
            RELAY->>PUB: publish(event, copies)
            PUB->>K: send(ProducerRecord + X-Event-Id/X-Trace-Id headers).get()
            K-->>PUB: Broker ACK (acks=all)
            RELAY->>DB: UPDATE outbox_events SET status=PUBLISHED
        end
    end

    rect rgba(244, 63, 94, 0.14)
        Note over C,K: Chaos Mode (outboxEnabled=false, simulateDualWriteFailure=true)
        C->>SVC: POST /orders
        SVC->>TX: create(request, outboxEnabled=false)
        TX->>DB: INSERT orders -> COMMIT
        Note right of SVC: Kafka 발행 생략 -> DB에만 주문 존재하는 Orphan 상태 재현
        SVC-->>C: 201 Created (outboxUsed=false, published=false)
    end
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 Outbox 모드 vs Direct Dual-Write 분기 (`OrderCommandService`)

- **파일 위치**: [OrderCommandService.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OrderCommandService.java#L60-L76)
- **핵심 포인트**: `OrderWriteTransaction`에서 DB 커밋이 끝난 뒤 `finish()`가 실행된다. `outboxEnabled=true`면 이미 동일 트랜잭션에 Outbox가 저장됐으므로 직접 발행하지 않고 릴레이에 맡기며, `outboxEnabled=false`일 때만 커밋 후 직접 발행(또는 `simulateDualWriteFailure`로 실패 주입)을 수행한다.

```java
    private OrderResult finish(OrderWriteTransaction.WriteResult written, OrderChaosConfig config) {
        var order = written.order();
        boolean published = false;
        if (written.event() != null && !config.outboxEnabled() && !config.simulateDualWriteFailure()) {
            published = publishDirectly(written.event(), config.duplicatePublishCount());
        }
        return new OrderResult(order.getId(), order.getTraceId(), order.getStatus(),
                config.outboxEnabled() && written.event() != null, published);
    }
```

### 3.2 동시성 안전 Outbox 배치 잠금 (`FOR UPDATE SKIP LOCKED`)

- **파일 위치**: [OutboxEventRepository.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OutboxEventRepository.java#L7-L13)
- **핵심 포인트**: PostgreSQL의 `FOR UPDATE SKIP LOCKED`를 사용해 다중 릴레이 스레드/인스턴스 환경에서도 잠긴 행을 기다리지 않고 건너뛰며 `id ASC` 순서대로 최대 50건씩 처리한다.

```java
public interface OutboxEventRepository extends JpaRepository<OutboxEventEntity, Long> {
    @Query(value = """
            SELECT * FROM order_svc.outbox_events
            WHERE status = 'PENDING' ORDER BY id ASC LIMIT 50 FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEventEntity> lockPendingBatch();
}
```

### 3.3 Outbox 릴레이 스케줄러 및 순서 보존 실패 처리

- **파일 위치**: [OutboxRelayScheduler.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OutboxRelayScheduler.java#L23-L42)
- **핵심 포인트**: 200ms 주기로 대기 배치를 읽어 Kafka ACK를 확인한 뒤 `markPublished()`를 호출한다. 재시도 가능한 오류가 발생해 상태가 아직 `PENDING`이면 루프를 즉시 `break`해 뒤따르는 이벤트가 앞선 실패 이벤트를 추월하지 않도록 순서를 지킨다. 5회 실패 시 `FAILED`로 격리한다.

```java
    @Scheduled(fixedDelay = 200)
    @Transactional
    public void relay() {
        int copies = chaos.get().duplicatePublishCount();
        for (var event : outbox.lockPendingBatch()) {
            try {
                publisher.publish(event, copies);
                event.markPublished();
            } catch (ExecutionException | RuntimeException failure) {
                event.recordFailure(failure, MAX_ATTEMPTS);
                if (event.getStatus() == OutboxEventEntity.Status.PENDING) {
                    break;
                }
            }
        }
    }
```

### 3.4 표준 Kafka 헤더 전파 & `__TypeId__` 미사용 직렬화

- **파일 위치**: [OrderEventPublisher.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OrderEventPublisher.java#L29-L53)
- **핵심 포인트**: Java 클래스명 헤더(`__TypeId__`)에 의존하지 않고 순수 JSON 문자열(`StringSerializer`)과 표준 5종 헤더(`X-Event-Id`, `X-Trace-Id`, `X-Event-Type`, `X-Schema-Version`, `X-Producer-Service`)를 붙여 발행한 뒤 `kafka.send(record).get()`으로 브로커 ACK를 동기 확인한다.

```java
    void publish(OutboxEventEntity event, int copies) throws InterruptedException, ExecutionException {
        for (int copy = 0; copy < copies; copy++) {
            var record = new ProducerRecord<>(event.getTopic(), event.getPartitionKey(), event.getPayload());
            event.getHeaders().forEach((name, value) ->
                    record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
            kafka.send(record).get();
        }
    }
```

### 3.5 Partition Key 전략 분기 (`KeyStrategyResolver`)

- **파일 위치**: [KeyStrategyResolver.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/KeyStrategyResolver.java#L9-L16)

```java
    public static String resolve(KeyStrategy strategy, UUID orderId, String customerId) {
        return switch (strategy) {
            case ORDER_ID -> orderId.toString();
            case CUSTOMER_ID -> customerId;
            case FIXED_KEY -> "hot-key-001";
            case NULL -> null;
        };
    }
```

---

## 4. 직접 따라하기 (Hands-on Check)

1. 인프라 기동 후 `order-service`(:8081), `observatory-service`(:8080), `frontend`(:5173)를 실행한다.
2. **정상 Outbox 확인**: Topology 상단 Quick Action Bar에서 `KeyStrategy = ORDER_ID`로 단건 주문 발행 → `GET /api/state/snapshot`에서 `orders`와 `outbox_events(status=PUBLISHED)`가 1:1로 생성되고 `order.events`로 흘러가는지 확인한다.
3. **Dual-Write 고아 주문 재현**: `PUT /api/chaos/order`에 `{ "outboxEnabled": false, "simulateDualWriteFailure": true, "duplicatePublishCount": 1 }` 적용 후 주문 발행 → 응답의 `outboxUsed=false, published=false`와 DB에만 주문이 남은 상태를 비교한다.
4. **자동화 테스트 확인**: `.\backend\gradlew.bat -p backend :order-service:test --no-daemon` (`OrderOutboxPersistenceTest`, `KeyStrategyResolverTest`, `OutboxRelaySchedulerTest`).

---

## 5. 핵심 설정값 치트시트

| 설정 키 / 패턴 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| `acks` | `all` | 리더뿐 아니라 모든 ISR 복제본 기록 완료 후 ACK 반환 |
| `enable.idempotence` | `true` | Producer 재시도로 인한 브로커 중복 저장 및 순서 역전 방지 |
| `compression.type` | `lz4` | 낮은 CPU 비용으로 브로커 네트워크·디스크 I/O 절감 |
| `FOR UPDATE SKIP LOCKED` | Outbox Relay 쿼리 | 다중 인스턴스 릴레이 시 락 경합 없이 병렬 소비 |
| `StringSerializer` (JSON) | Value Serializer | 서비스 간 Java 패키지 결합(`__TypeId__`) 제거 및 범용 JSON 계약 유지 |
