# Ch 03. Manual ACK & Consumer Idempotency (중복 결제 방어)

> **대상 Phase**: Phase 1 기초 구현 + Phase 3 Poison Pill/Retry/Outbox 주의 주석 반영 완료  
> **학습 목표**: Kafka의 기본 전달 보장인 **At-Least-Once** 환경에서 왜 동일 메시지가 2회 이상 도착할 수밖에 없는지, 그리고 **`AckMode.MANUAL_IMMEDIATE` + `processed_events` 원자적 선점(`ON CONFLICT DO NOTHING`)**으로 이중 결제를 어떻게 원천 차단하는지 코드로 확인한다.

---

## 1. 실무 배경: 왜 중복 소비가 발생하고 어떻게 막는가?

1. **자동 커밋(`enable-auto-commit=true`)의 함정**
   - 컨슈머가 메시지를 `poll()`로 가져온 직후 백그라운드 주기에 오프셋이 먼저 커밋되어 버리면, 비즈니스 로직/DB 저장 중 예외가 터졌을 때 해당 메시지가 **영구 유실(At-Most-Once)**된다.
   - 따라서 현업에서는 반드시 `enable-auto-commit: false`와 `AckMode.MANUAL_IMMEDIATE`를 사용해 **DB 트랜잭션 커밋과 다운스트림 발행이 모두 끝난 직후에만 오프셋을 커밋**한다.
2. **At-Least-Once와 중복 전달 필연성**
   - DB 커밋은 성공했는데 오프셋 커밋 직전 리밸런싱·프로세스 재시작·네트워크 타임아웃이 나면 브로커는 동일 메시지를 다시 전달한다.
   - Producer 재전송이나 잘못된 리플레이에서도 같은 `eventId`가 중복 도착할 수 있다.
3. **Consumer Idempotency (`processed_events` 선점 패턴)**
   - 이벤트 고유 ID(`eventId`)를 PK로 갖는 `payment_svc.processed_events` 테이블에 `INSERT ... ON CONFLICT DO NOTHING`을 실행해 반환 영향 행 수(`0` vs `1`)로 최초 처리 여부를 원자적으로 판별한다.
   - 이미 처리된 `eventId`(`claim == 0`)라면 결제 레코드를 생성하지 않고 `PAYMENT_DUPLICATE_SKIPPED` 이벤트만 발행한 뒤 정상 ACK 처리한다.

---

## 2. 동작 흐름 다이어그램 (Mermaid)

```mermaid
sequenceDiagram
    participant K as Kafka (order.events)
    participant L as OrderEventsPaymentListener
    participant DB as PostgreSQL (payment_svc)
    participant P as Kafka (payment.events)

    K->>L: Deliver ORDER_CREATED (eventId=E1)
    alt idempotencyEnabled = true (Production Guard)
        L->>DB: BEGIN TX -> INSERT processed_events(E1) ON CONFLICT DO NOTHING
        alt 최초 수신 (affected rows = 1)
            L->>DB: INSERT payments(APPROVED)
            L->>P: Publish PAYMENT_APPROVED (sync .get())
            L->>DB: COMMIT TX
            L->>K: ack.acknowledge() (MANUAL_IMMEDIATE)
        else 중복 수신 (affected rows = 0)
            Note over L,DB: 결제 테이블 INSERT 생략 (이중 결제 방어)
            L->>P: Publish PAYMENT_DUPLICATE_SKIPPED
            L->>DB: COMMIT TX
            L->>K: ack.acknowledge()
        end
    else idempotencyEnabled = false (Chaos Mode)
        L->>DB: processed_events 검사 생략 -> INSERT payments 중복 행 생성!
        L->>P: Publish PAYMENT_APPROVED (2nd charge)
        L->>K: ack.acknowledge()
    end
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 트랜잭션 커밋 후 수동 ACK (`OrderEventsPaymentListener`)

- **파일 위치**: [OrderEventsPaymentListener.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/OrderEventsPaymentListener.java#L56-L84)
- **핵심 포인트**:
  - `TransactionTemplate.execute(...)`가 성공적으로 커밋된 다음 76번 줄에서 `ack.acknowledge()`를 호출한다.
  - 반대로 내부 DB 저장이나 Kafka 발행 중 예외가 발생하면 트랜잭션이 롤백되고 `ack.acknowledge()`가 호출되지 않아 오프셋이 전진하지 않는다.

```java
    @KafkaListener(id = LISTENER_ID, topics = TopicNames.ORDER_EVENTS, groupId = GROUP)
    public void onOrderEvent(JsonNode message, Acknowledgment ack) {
        try {
            EventType type = EventType.valueOf(message.required("eventType").asText());
            if (type == EventType.ORDER_CREATED) {
                UUID eventId = UUID.fromString(message.required("eventId").asText());
                String traceId = message.required("traceId").textValue();
                OrderCreatedPayload order = mapper.treeToValue(message.required("payload"), OrderCreatedPayload.class);
                PaymentChaosConfig config = chaos.get();
                // NOTE (실무 권장): 학습 단순화를 위해 process() 트랜잭션 안에서 Kafka 발행을 함께 수행하지만,
                // 실제 운영 환경에서는 주문 생성(order-service)과 마찬가지로 결제 이벤트 발행에도
                // Transactional Outbox 패턴을 적용해 DB 트랜잭션 내 외부 네트워크 I/O를 분리하는 것이 올바른 방향이다. (3.4 참조)
                EventType outcome = transactions.execute(status -> process(eventId, traceId, order, config));
                if (outcome == EventType.PAYMENT_DUPLICATE_SKIPPED) {
                    metrics.recordDuplicateSkipped();
                } else {
                    metrics.recordProcessed();
                }
            }
            ack.acknowledge();
        } catch (RuntimeException ex) {
            metrics.recordError();
            throw ex;
        }
    }
```

### 3.2 원자적 멱등성 선점 (`claim == 0`) 및 결제 처리

- **파일 위치**:
  - [ProcessedEventRepository.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/ProcessedEventRepository.java#L11-L18)
  - [OrderEventsPaymentListener.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/OrderEventsPaymentListener.java#L86-L108)
- **핵심 포인트**:
  - 단순 `existsById()` 후 `save()`는 동시 소비 시 Race Condition이 생길 수 있다. PostgreSQL의 `ON CONFLICT DO NOTHING` 단일 쿼리(`claim`)를 사용하면 동시성 경합 없이 정확히 1건만 `1`을 반환한다.
  - `payments` 테이블에는 의도적으로 `order_id` 유니크 제약을 두지 않아, Chaos 모드(`idempotencyEnabled=false`)에서 중복 결제가 실제로 DB에 쌓이는 현상을 눈으로 대조할 수 있게 했다.

```java
    @Modifying
    @Query(value = """
            INSERT INTO payment_svc.processed_events (event_id, consumer_group, processed_at)
            VALUES (:eventId, :consumerGroup, :processedAt)
            ON CONFLICT DO NOTHING
            """, nativeQuery = true)
    int claim(UUID eventId, String consumerGroup, Instant processedAt);
```

```java
    private EventType process(UUID eventId, String traceId, OrderCreatedPayload order, PaymentChaosConfig config) {
        UUID orderId = order.orderId();
        if (config.idempotencyEnabled() && processedEvents.claim(eventId, GROUP, Instant.now()) == 0) {
            return publish(orderId, EventEnvelope.of(traceId, EventType.PAYMENT_DUPLICATE_SKIPPED, SERVICE,
                    new PaymentDuplicateSkippedPayload(orderId, eventId, GROUP)));
        }
        ...
        PaymentEntity payment = payments.saveAndFlush(new PaymentEntity(orderId, eventId, order.amount(), reason));
        ...
    }
```

### 3.3 동시 롤백 보장: 결제 + 멱등성 선점 + 결과 발행

- **파일 위치**: [OrderEventsPaymentListener.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/OrderEventsPaymentListener.java#L110-L128)
- **핵심 포인트**: `kafka.send(record).get()`이 트랜잭션 경계 안에서 실행되므로, 결과 이벤트 발행이 실패하면 `payments` 저장과 `processed_events` 선점이 함께 롤백되어 다음 재시도 시 정상 재처리될 수 있다.

```java
    private EventType publish(UUID orderId, EventEnvelope<?> envelope) {
        var record = new ProducerRecord<>(TopicNames.PAYMENT_EVENTS, orderId.toString(),
                mapper.writeValueAsString(envelope));
        ...
        // 학습 단순화를 위해 트랜잭션 안에서 동기 발행(발행 실패 시 결제/멱등성 선점 동시 롤백)하지만,
        // 실무에서는 주문 생성 때와 동일하게 결제 서비스에도 Outbox 패턴(또는 CDC)을 적용해
        // 역방향 Dual-Write 및 DB 커넥션 풀 점유 문제를 방지하는 것이 올바른 방향이다.
        kafka.send(record).get();
        return envelope.eventType();
    }
```

### 3.4 실무 심화 주의점: 왜 현업에서는 `payment-service`에도 Outbox를 써야 하는가?

이 학습 프로젝트에서는 서비스별 학습 주제를 명확히 나누기 위해 `order-service`에만 Outbox를 두고 `payment-service`는 DB 트랜잭션 안에서 `kafka.send(record).get()`을 직접 호출하도록 단순화했다. 하지만 **실제 운영 환경에서는 DB 트랜잭션 내부에서 외부 네트워크 I/O(`kafka.send().get()`)를 호출하면 아래 2가지 장애가 발생**하므로 `payment-service`와 `inventory-service`에도 동일하게 Transactional Outbox(또는 Debezium CDC)를 적용하는 것이 정석이다.

1. **역방향 Dual-Write (Zombie Event)**: `kafka.send().get()`은 이미 브로커 발행에 성공했는데, 바로 직후 PostgreSQL `COMMIT`이 실패(DB 장애·락 타임아웃·직렬화 충돌)하면 DB는 롤백되고 Kafka에만 `PAYMENT_APPROVED`가 남는 정합성 붕괴가 발생한다.
2. **DB 커넥션 풀(HikariCP) 고갈**: Kafka 브로커 지연·리더 선출 동안 `kafka.send().get()`이 대기하면 PostgreSQL 커넥션을 트랜잭션째로 계속 점유하여 서비스 전체가 장애로 이어질 수 있다.

```mermaid
sequenceDiagram
    participant L as OrderEventsPaymentListener
    participant DB as PostgreSQL (payment_svc)
    participant K as Kafka (payment.events)

    rect rgba(244, 63, 94, 0.14)
        Note over L,K: 실무 안티패턴: DB 트랜잭션 내부에서 kafka.send().get() 호출 시 위험
        L->>DB: BEGIN TX -> INSERT processed_events + INSERT payments
        L->>K: kafka.send(PAYMENT_APPROVED).get() (커넥션 점유 중 대기)
        K-->>L: Broker ACK (이미 외부 발행 완료!)
        L--xDB: COMMIT 실패 (DB 타임아웃 / 장애) -> ROLLBACK
        Note right of K: DB에는 결제 없음, Kafka에는 결제 승인 이벤트 발행됨 (Zombie Event)
    end
```

---

## 4. 직접 따라하기 (Hands-on Check)

1. **중복 결제 방어 확인 (Idempotency ON)**:
   - `PUT /api/chaos/order`에서 `duplicatePublishCount: 2`로 설정(동일 `eventId` 2회 발행)하고 주문을 생성한다.
   - `payment-service`는 1건만 `PAYMENT_APPROVED`로 저장하고 두 번째 메시지는 `PAYMENT_DUPLICATE_SKIPPED`를 발행하며 `duplicateSkippedCount`가 1 증가한다.
2. **이중 결제 재현 (Idempotency OFF)**:
   - `PUT /api/chaos/payment`에서 `idempotencyEnabled: false`로 전환한 뒤 주문을 생성한다.
   - `GET /api/state/snapshot`의 `payments` 목록에 동일 `orderId`로 결제 레코드가 2건 적재되는 것을 확인한다.
3. **자동화 테스트 확인**: `.\backend\gradlew.bat -p backend :payment-service:test --no-daemon`.

---

## 5. 핵심 설정값 치트시트

| 설정 키 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| `enable-auto-commit` | `false` | 처리 전 자동 커밋으로 인한 메시지 유실 차단 |
| `spring.kafka.listener.ack-mode` | `MANUAL_IMMEDIATE` | DB 커밋·발행 완료 직후 명시적 오프셋 커밋 |
| `spring.json.use.type.headers` | `false` | Producer 클래스 헤더(`__TypeId__`) 결합 제거 |
| `spring.json.value.default.type` | `JsonNode` | `ErrorHandlingDeserializer`로 깨진 JSON(Poison Pill)을 감지하면서도 유연한 스키마 파싱 |
| `ON CONFLICT DO NOTHING` | `processed_events.claim` | Race Condition 없는 원자적 멱등성 키 선점 |
