# Ch 05. Poison Pill 격리 · Blocking vs Non-blocking Retry · DLT Replay 콘솔

> **대상 Phase**: Phase 3 (`payment-service` + `inventory-service` + `observatory-service` + `frontend` DLT 콘솔 완료)  
> **학습 목표**: 현업 Kafka 컨슈머를 멈추게 만드는 3대 장애 — **Poison Pill(역직렬화 오류 무한 루프)**, **Blocking Retry로 인한 Head-of-Line Blocking**, **DLT 적재 메시지의 수동 복구·재처리** — 를 `ErrorHandlingDeserializer`, Non-blocking Retry 토픽 체인(`retry-1` → `retry-2` → `dlt`), 그리고 `DltReplayService` + `DltConsolePage` 코드로 따라가며 완전히 이해한다.

---

## 1. 실무 배경: 왜 단순 재시도와 기본 역직렬화는 파티션을 마비시키는가?

1. **Poison Pill (독약 메시지) 무한 크래시 루프**
   - 컨슈머가 기본 `JsonDeserializer`로 깨진 JSON(`{"고객": `)이나 지원하지 않는 스키마를 만나면, 리스너 메서드에 도달하기도 전에 역직렬화 예외가 터지고 오프셋이 커밋되지 않아 **같은 오프셋을 초당 수백 번 무한 재시도하며 해당 파티션 전체가 정지**한다.
   - **해결**: `ErrorHandlingDeserializer`로 감싸 역직렬화 실패를 헤더(`DeserializationException`)에 담아 `DefaultErrorHandler`로 넘기고, `DeserializationException` / `IllegalArgumentException` / `MessageConversionException`은 **Not-Retryable(`FixedBackOff(0, 0)`)**로 지정해 재시도 없이 즉시 DLT로 격리한다. 이때 `DeserializationException.getData()`에서 원본 바이트를 꺼내 DLT에 원문 그대로 보존한다.
2. **Blocking Retry vs Non-blocking Retry (Head-of-Line Blocking)**
   - **Blocking Retry**: 일시적 결제 게이트웨이 오류 시 컨슈머 스레드 안에서 `Thread.sleep(2s → 4s)`하며 재시도하면, 단 1건의 실패 주문 때문에 **같은 파티션 뒤에 줄 선 정상 주문 수백 건이 전부 멈추고 Lag가 폭증**한다(Head-of-Line Blocking).
   - **Non-blocking Retry**: 실패 메시지를 `order.events.payment-retry-1`(2초 지연) → `order.events.payment-retry-2`(5초 지연) → `order.events.payment-dlt`로 우회 발행하고 메인 파티션은 즉시 ACK한다. 정상 메시지는 전혀 지연되지 않고 계속 흐른다. *(단, Non-blocking Retry는 메인 토픽보다 늦게 재처리되므로 동일 Key의 후속 이벤트와 순서가 바뀔 수 있다는 트레이드오프가 있다.)*
3. **DLT 격리 후 운영 복구: Inspection & Replay**
   - DLT에 쌓인 메시지는 단순 쓰레기통이 아니라 **장애 원인(예외 클래스·원본 토픽/파티션/오프셋·헤더)을 분석하고 원인을 수정한 뒤 다시 처리(Replay)하기 위한 격리실**이다.
   - `observatory-service`가 DLT 토픽을 Wire-Tap해 `dlt_records`에 인덱싱하고, 운영자가 UI에서 깨진 JSON을 고쳐 `Replay`를 누르면 `X-Replayed-From-Dlt: true` 헤더와 함께 원본 토픽(`order.events`)으로 안전하게 재발행한다.

---

## 2. 동작 흐름 다이어그램 (Mermaid)

### 2.1 Poison Pill 즉시 격리 vs Non-blocking Retry 체인 vs Blocking Retry 비교

```mermaid
flowchart LR
    MAIN["order.events (Main Topic)"] --> PAY["payment-service (payment-group)"]

    PAY -->|"정상 처리"| OK["payment.events (APPROVED)"]
    PAY -->|"Poison Pill (DeserializationException)"| DLT["order.events.payment-dlt"]
    PAY -.->|"Poison Pill 경보"| ANOM["lab.anomalies (POISON_PILL_ISOLATED)"]

    PAY -->|"일시 장애 1차 (NON_BLOCKING)"| R1["payment-retry-1 (2s backoff)"]
    R1 -->|"재시도 성공"| OK
    R1 -->|"재시도 실패 2차"| R2["payment-retry-2 (5s backoff)"]
    R2 -->|"재시도 성공"| OK
    R2 -->|"최종 소진"| DLT

    DLT -->|"Wire-Tap 인덱싱"| OBS["observatory-service (dlt_records)"]
    OBS -->|"JSON 수정 후 Replay"| MAIN
```

### 2.2 DLT 적재 → UI 수정 → Replay 시퀀스

```mermaid
sequenceDiagram
    participant UI as DltConsolePage (Browser)
    participant OBS as observatory-service
    participant K as Kafka Broker
    participant PAY as payment-service

    rect rgba(244, 63, 94, 0.14)
        Note over UI,PAY: 1단계: Poison Pill 유입 및 즉시 DLT 격리
        OBS->>K: POST /api/inject/poison-pill (broken JSON -> order.events)
        K->>PAY: ErrorHandlingDeserializer -> DeserializationException
        PAY->>K: DefaultErrorHandler -> raw bytes + X-Original-* -> payment-dlt
        PAY->>K: ANOMALY_REPORTED (POISON_PILL_ISOLATED) -> lab.anomalies
        K->>OBS: WireTapListener -> INSERT dlt_records(PENDING) -> SSE DLT_RECORDED
    end

    rect rgba(16, 185, 129, 0.14)
        Note over UI,PAY: 2단계: DLT 콘솔에서 JSON 수정 후 Replay
        UI->>OBS: POST /api/dlt/records/{id}/replay (editedPayload)
        OBS->>K: order.events (X-Replayed-From-Dlt=true)
        OBS->>OBS: UPDATE dlt_records SET status=REPLAYED
        K->>PAY: 정상 역직렬화 및 결제 승인 -> payment.events (APPROVED)
    end
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 Poison Pill 즉시 DLT 격리 & 원본 바이트 추출 (`PaymentKafkaErrorConfig`)

- **파일 위치**:
  - [PaymentKafkaErrorConfig.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/PaymentKafkaErrorConfig.java#L26-L60)
  - [InventoryKafkaErrorConfig.java](../../backend/inventory-service/src/main/java/com/study/messageconnect/inventory/InventoryKafkaErrorConfig.java) (재고 서비스 동일 보호)
- **핵심 포인트**:
  - `FixedBackOff(0L, 0L)` + `addNotRetryableExceptions(DeserializationException, IllegalArgumentException, MessageConversionException)`으로 치명적 역직렬화·스키마 오류는 0회 재시도 후 즉시 DLT로 라우팅한다.
  - `ErrorHandlingDeserializer` 실패 시 `record.value()`는 `null`이므로, `deserialization.getData()`에서 원본 깨진 JSON 바이트를 복원해 DLT에 저장하고 `POISON_PILL_ISOLATED` 이상 징후를 함께 보고한다.

```java
    @Bean
    DefaultErrorHandler paymentKafkaErrorHandler(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        var publisher = new PaymentKafkaPublisher(kafka, mapper);
        var handler = new DefaultErrorHandler((record, exception) -> recover(publisher, record, exception),
                new FixedBackOff(0L, 0L));
        handler.addNotRetryableExceptions(DeserializationException.class, IllegalArgumentException.class,
                MessageConversionException.class);
        handler.setCommitRecovered(true);
        return handler;
    }
```

```java
        if (payload == null && deserialization != null && deserialization.getData() != null) {
            payload = new String(deserialization.getData(), StandardCharsets.UTF_8);
        }
        publisher.forward(record, TopicNames.ORDER_EVENTS_PAYMENT_DLT, payload, failure, 0, 0);
        if (deserialization != null) {
            publishPoisonPillAnomaly(publisher, record);
        }
```

### 3.2 Blocking vs Non-blocking Retry 분기 (`OrderEventsPaymentListener`)

- **파일 위치**: [OrderEventsPaymentListener.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/OrderEventsPaymentListener.java#L90-L185)
- **핵심 포인트**:
  - `RetryMode.BLOCKING`: 메인 리스너 스레드 안에서 `sleep(2s)` → `sleep(4s)` 동기 재시도를 수행해 Head-of-Line Blocking을 직접 재현한다.
  - `RetryMode.NON_BLOCKING`: 실패 즉시 `payment-retry-1`(2초 지연) → `payment-retry-2`(5초 지연) 토픽으로 넘기고 메인 오프셋을 ACK하여 정상 주문 흐름을 막지 않는다.
  - `properties = "max.poll.records=1"`로 배치 내 백오프 누적이 `max.poll.interval.ms` 초과 리밸런싱을 의도치 않게 유발하지 않도록 제어한다.

```java
    private void routeFailure(ConsumerRecord<String, OrderMessage> record, int retryStage, JsonNode message,
                              RetryMode mode, TransientPaymentException failure) {
        metrics.recordError();
        if (retryStage == 0 && mode == RetryMode.BLOCKING) {
            for (long delay : new long[]{blockingRetry1DelayMs, blockingRetry2DelayMs}) {
                sleep(delay);
                try {
                    processMessage(message, chaos.get());
                    return;
                } catch (TransientPaymentException nextFailure) {
                    metrics.recordError();
                    failure = nextFailure;
                }
            }
        } else if (retryStage < 2) {
            String topic = retryStage == 0 ? TopicNames.ORDER_EVENTS_PAYMENT_RETRY_1
                    : TopicNames.ORDER_EVENTS_PAYMENT_RETRY_2;
            long delay = retryStage == 0 ? retry1DelayMs : retry2DelayMs;
            publisher.forward(record, topic, record.value().raw(), failure, retryStage + 1, ...);
            return;
        }
        publisher.forward(record, TopicNames.ORDER_EVENTS_PAYMENT_DLT, record.value().raw(), failure, retryStage, 0);
    }
```

### 3.3 DLT 수정·재발행 엔진 (`DltReplayService`) & 자동 이상 탐지기 (`AnomalyDetector`)

- **파일 위치**:
  - [DltReplayService.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/DltReplayService.java#L52-L74)
  - [AnomalyDetector.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/AnomalyDetector.java#L41-L104)
- **핵심 포인트**:
  - `DltReplayService.replay()`는 사용자가 수정한 `editedPayload`에서 `eventId`, `traceId`, `eventType`, `schemaVersion` 헤더를 자동 갱신하고 `X-Replayed-From-Dlt: true`와 `X-Replay-Record-Id`를 붙여 원본 토픽으로 재발행한 뒤 `REPLAYED`로 전이한다.
  - `AnomalyDetector`는 2초 주기로 **이중 결제(`DUPLICATE_PAYMENT`)**, **Outbox 미경유 고아 주문(`DUAL_WRITE_ORPHAN`)**, **Lag 급증(`CONSUMER_LAG_SPIKE`, `>= 15`, `< 5` 시 재무장)**을 자동 탐지해 SSE `ANOMALY_DETECTED`로 푸시한다.

```java
            var outgoing = new ProducerRecord<>(original.originalTopic(), key, payload);
            var json = readPayload(payload);
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.EVENT_ID, "eventId");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.TRACE_ID, "traceId");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.EVENT_TYPE, "eventType");
            copyEnvelopeHeader(outgoing, original, json, KafkaHeaderNames.SCHEMA_VERSION, "schemaVersion");
            addHeader(outgoing, KafkaHeaderNames.REPLAYED_FROM_DLT, "true");
            addHeader(outgoing, KafkaHeaderNames.REPLAY_RECORD_ID, Long.toString(id));
            KafkaPublish.confirm(() -> kafka.send(outgoing));
            entity.markReplayed(Instant.now());
```

### 3.4 프론트엔드 DLT 검사 & JSON 수정 Replay 콘솔 (`DltConsolePage.tsx`)

- **파일 위치**: [DltConsolePage.tsx](../../frontend/src/pages/DltConsolePage.tsx#L32-L100)
- **핵심 포인트**: 깨진 JSON을 열면 상단에 적색 `JSON 문법 오류` 배지가 표시되며, 직접 고치거나 `정상 ORDER_CREATED 샘플 채우기` 버튼으로 유효한 `EventEnvelope` JSON으로 복구한 뒤 단건/일괄 `Replay`를 실행할 수 있다.

---

## 4. 직접 따라하기 (Hands-on Check)

1. **Poison Pill 격리 → 수정 → Replay E2E 실습**:
   - `Topology` 화면 상단의 **Poison Pill 발사** 버튼을 누른다.
   - `payment-group`과 `inventory-group`이 멈추지 않고 즉시 `order.events.payment-dlt` / `order.events.inventory-dlt`로 격리하며, 정상 주문을 바로 발행해도 지연 없이 승인되는지 확인한다.
   - `DLT Console` 탭에서 `PENDING` 레코드를 선택 → `정상 ORDER_CREATED 샘플 채우기` 클릭 → `Replay` 실행 → 상태가 `REPLAYED`로 바뀌고 `Topology`에서 정상 결제가 완료되는지 확인한다.
2. **Blocking vs Non-blocking Retry 비교 실습**:
   - `PUT /api/chaos/payment`에 `failureRatePercent: 100`, `retryMode: "BLOCKING"`을 설정하고 Burst 10건을 발행 → 메인 파티션이 6초씩 막히며 Lag가 급증하는 것을 확인한다.
   - `retryMode: "NON_BLOCKING"`으로 전환하고 동일하게 발행 → `order.events` Lag는 즉시 0을 유지하면서 `payment-retry-1` → `payment-retry-2` → `payment-dlt`로 우회 이동하는 애니메이션을 확인한다.

---

## 5. 핵심 설정값 치트시트

| 설정 / 패턴 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| `ErrorHandlingDeserializer` | Key/Value 래퍼 | 역직렬화 예외를 컨슈머 무한 루프 대신 `DefaultErrorHandler`로 안전 전달 |
| `FixedBackOff(0L, 0L)` | Not-Retryable 예외 | Poison Pill / 스키마 오류는 재시도해도 성공 불가능하므로 즉시 DLT 격리 |
| `DeserializationException.getData()` | DLT Recoverer | `record.value()`가 `null`일 때 원본 깨진 바이트를 복원해 DLT에 보존 |
| `retry-1 (2s)` → `retry-2 (5s)` → `dlt` | Non-blocking Retry | 정상 메시지 Head-of-Line Blocking 제거 (단, 동일 Key 순서 역전 트레이드오프 인지 필요) |
| `X-Replayed-From-Dlt: true` | Replay 헤더 | 재발행된 메시지의 감사 추적 및 관측 구분용 메타데이터 |
