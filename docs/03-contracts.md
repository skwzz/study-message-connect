# 03. 토픽 · 이벤트 · API · SSE 명세서 (Contracts)

모든 백엔드 서비스(`common-events`, `order-service`, `payment-service`, `inventory-service`, `observatory-service`)와 `frontend`는 이 문서의 계약을 단일 진실 공급원(Single Source of Truth)으로 따른다.

---

## 1. Kafka 토픽 명세

| 토픽명 | 파티션 | 기본 Key | Producer | Consumer Group(s) | 용도 |
|---|---:|---|---|---|---|
| `order.events` | 3 | `orderId` | `order-service` (및 DLT Replay/Poison Pill 시 `observatory-service`) | `payment-group`, `inventory-group`, `observatory-tap-group` | 주문 생성/확정/취소 도메인 이벤트 |
| `payment.events` | 3 | `orderId` | `payment-service` | `order-saga-group`, `observatory-tap-group` | 결제 승인/실패/중복스킵 이벤트 |
| `inventory.events` | 3 | `orderId` | `inventory-service` | `order-saga-group`, `observatory-tap-group` | 재고 예약/품절/보상해제 이벤트 |
| `order.events.payment-retry-1` | 3 | `orderId` | `payment-service` | `payment-retry-1-group`, `observatory-tap-group` | 1차 Non-blocking Retry (2초 지연) |
| `order.events.payment-retry-2` | 3 | `orderId` | `payment-service` | `payment-retry-2-group`, `observatory-tap-group` | 2차 Non-blocking Retry (5초 지연) |
| `order.events.payment-dlt` | 3 | `orderId` (또는 `null`) | `payment-service` | `observatory-tap-group` | 결제 최종 실패 / Poison Pill 격리 |
| `order.events.inventory-dlt` | 3 | `orderId` (또는 `null`) | `inventory-service` | `observatory-tap-group` | 재고 최종 실패 / Poison Pill 격리 |
| `lab.anomalies` | 1 | `orderId` | 모든 서비스 | `observatory-tap-group` | 순서 역전, 이중 결제, Outbox 고아 등 실무 이상 징후 보고 |

> **환경별 복제 설정**:
> - 기본 프로필(`default`): `replication.factor=1`, `min.insync.replicas=1`
> - HA 프로필(`ha`): `replication.factor=3`, `min.insync.replicas=2`

---

## 2. 표준 Kafka 헤더 (Headers)

모든 이벤트는 분산 추적과 장애 분석을 위해 아래 Kafka Record Header(UTF-8 문자열)를 전파한다.

| 헤더 키 | 필수 여부 | 설명 |
|---|---|---|
| `X-Event-Id` | 필수 | 이벤트 고유 UUID (Idempotency Key) |
| `X-Trace-Id` | 필수 | 주문 요청 시작 시 발급된 End-to-End 추적 ID (`trc-...`) |
| `X-Event-Type` | 필수 | 예: `ORDER_CREATED`, `PAYMENT_APPROVED`, `STOCK_RESERVED` |
| `X-Schema-Version` | 필수 | 기본 `"1"` (스키마 버전 실험용) |
| `X-Producer-Service` | 필수 | `order-service`, `payment-service`, `inventory-service`, `observatory-service` |
| `X-Retry-Attempt` | 선택 | Non-blocking Retry 횟수 (`"0"`, `"1"`, `"2"`) |
| `X-Retry-After-Epoch-Ms` | 선택 | Non-blocking Retry 지연 실행 시각 (Epoch ms) |
| `X-Replayed-From-Dlt` | 선택 | `"true"` (DLT에서 재발행된 메시지 표시) |
| `X-Replay-Record-Id` | 선택 | 재발행된 `dlt_records.id` |
| `X-Original-Topic` / `X-Original-Partition` / `X-Original-Offset` | DLT 필수 | DLT 이동 시 원본 위치 메타데이터 |
| `X-Exception-Class` / `X-Exception-Message` | DLT 필수 | 실패 예외 클래스 및 사유 요약 |

---

## 3. 공통 Event Envelope & 도메인 Payload 계약

공통 패키지: `com.study.messageconnect.common.event`

### 3.1 `EventEnvelope<T>`

```json
{
  "eventId": "9f2c8b2e-7b6a-4c3f-8b3d-1234567890ab",
  "traceId": "trc-20261207-a1b2c3",
  "eventType": "ORDER_CREATED",
  "schemaVersion": 1,
  "occurredAt": "2026-12-07T10:15:30.123Z",
  "producer": "order-service",
  "payload": {}
}
```

### 3.2 도메인별 Payload 정의

1. **`order.events`**
   - `ORDER_CREATED`:
     ```json
     {
       "orderId": "uuid",
       "customerId": "cust-001",
       "productCode": "SKU-KEYBOARD",
       "quantity": 1,
       "amount": 150000,
       "keyStrategy": "ORDER_ID"
     }
     ```
   - `ORDER_CONFIRMED`:
     ```json
     { "orderId": "uuid", "confirmedAt": "2026-12-07T10:15:31.000Z" }
     ```
   - `ORDER_CANCELLED`:
     ```json
     { "orderId": "uuid", "reason": "PAYMENT_FAILED | OUT_OF_STOCK | USER_REQUESTED" }
     ```

2. **`payment.events`**
   - `PAYMENT_APPROVED`:
     ```json
     { "orderId": "uuid", "paymentId": 101, "amount": 150000, "attempt": 1 }
     ```
   - `PAYMENT_FAILED`:
     ```json
     { "orderId": "uuid", "amount": 150000, "reason": "CARD_DECLINED | GATEWAY_TIMEOUT", "retryable": false }
     ```
   - `PAYMENT_DUPLICATE_SKIPPED`:
     ```json
     { "orderId": "uuid", "skippedEventId": "uuid", "consumerGroup": "payment-group" }
     ```

3. **`inventory.events`**
   - `STOCK_RESERVED`:
     ```json
     { "orderId": "uuid", "productCode": "SKU-KEYBOARD", "quantity": 1, "remainingQty": 99 }
     ```
   - `STOCK_REJECTED`:
     ```json
     { "orderId": "uuid", "productCode": "SKU-LIMITED", "requestedQty": 5, "availableQty": 2, "reason": "OUT_OF_STOCK" }
     ```
   - `STOCK_RELEASED`:
     ```json
     { "orderId": "uuid", "productCode": "SKU-KEYBOARD", "quantity": 1, "remainingQty": 100 }
     ```

4. **`lab.anomalies`**
   - `ANOMALY_REPORTED`:
     ```json
     {
       "anomalyType": "ORDERING_VIOLATION | DUPLICATE_PAYMENT | DUAL_WRITE_ORPHAN | POISON_PILL_ISOLATED | CONSUMER_LAG_SPIKE",
       "severity": "HIGH | MEDIUM | INFO",
       "orderId": "uuid-or-null",
       "serviceName": "inventory-service",
       "summary": "ORDER_CANCELLED arrived before ORDER_CREATED for orderId=...",
       "details": { "expectedState": "RESERVED", "actualState": "NOT_FOUND" }
     }
     ```

### 3.3 주문 Saga 상태 전이 및 이벤트 시퀀스 (Mermaid)

```mermaid
stateDiagram-v2
    [*] --> CREATED : POST /api/orders
    CREATED --> PAYMENT_PENDING : ORDER_CREATED 발행
    PAYMENT_PENDING --> CONFIRMED : PAYMENT_APPROVED + STOCK_RESERVED
    PAYMENT_PENDING --> CANCELLED : PAYMENT_FAILED 또는 STOCK_REJECTED
    CREATED --> CANCELLED : 사용자 취소 요청
    CONFIRMED --> [*]
    CANCELLED --> [*] : ORDER_CANCELLED 보상 이벤트 전파
```

```mermaid
sequenceDiagram
    participant O as order-service
    participant K as Kafka Broker
    participant P as payment-service
    participant I as inventory-service
    participant OBS as observatory-service
    participant UI as Frontend (SSE)

    O->>K: order.events [ORDER_CREATED, key=orderId]
    par Fan-out (Independent Consumer Groups)
        K->>P: payment-group consumes ORDER_CREATED
        K->>I: inventory-group consumes ORDER_CREATED
        K->>OBS: observatory-tap-group wire-tap
        OBS-->>UI: SSE MESSAGE_OBSERVED
    end

    alt 정상 승인 + 재고 충분
        P->>K: payment.events [PAYMENT_APPROVED]
        I->>K: inventory.events [STOCK_RESERVED]
        K->>O: order-saga-group consumes both
        O->>K: order.events [ORDER_CONFIRMED]
    else 결제 거절 또는 품절 (Saga 보상)
        P->>K: payment.events [PAYMENT_FAILED]
        I->>K: inventory.events [STOCK_RESERVED]
        K->>O: order-saga-group detects failure
        O->>K: order.events [ORDER_CANCELLED]
        K->>I: inventory-group consumes ORDER_CANCELLED
        I->>K: inventory.events [STOCK_RELEASED]
    end
```

---

## 4. REST API 명세 (`observatory-service` BFF `:8080`)

프론트엔드는 모든 API 호출을 `/api/...`로 보내며 Vite 개발 서버가 `http://localhost:8080`으로 프록시한다.

### 4.1 명령 / 메시지 발행 API
- `POST /api/orders` — 단건 주문 생성 (`order-service` 프록시)
  - Req: `{ customerId, productCode, quantity, amount, keyStrategy: "ORDER_ID" | "CUSTOMER_ID" | "FIXED_KEY" | "NULL" }`
  - Res: `{ orderId, traceId, status, outboxUsed, published }`
- `POST /api/orders/{orderId}/cancel` — 주문 취소 (`ORDER_CANCELLED` 발행)
- `POST /api/orders/create-and-cancel` — 순서 깨짐 실험용: 주문 생성 직후 즉시 취소 이벤트 연속 발행 (`{ productCode, quantity, keyStrategy }`)
- `POST /api/orders/burst` — 대량 주문 발행 (`{ count: 1..200, productCode, keyStrategy, intervalMs: 0..500 }`)
- `POST /api/inject/poison-pill` — `order.events`에 깨진 JSON 또는 미지원 스키마 Raw 메시지 직접 발행 (`{ targetTopic, key, rawPayload }`)
- `POST /api/inject/duplicate` — 기존 `observed_events` 중 특정 이벤트를 동일 `eventId`로 중복 재발행 (`{ eventId }`)

### 4.2 Chaos & 컨슈머 제어 API
- `GET /api/chaos/state` — 전체 서비스(`order`, `payment`, `inventory`) 현재 Chaos 및 컨슈머 상태 조회
- `PUT /api/chaos/order` — `{ outboxEnabled, simulateDualWriteFailure, duplicatePublishCount }`
- `PUT /api/chaos/payment` — `{ idempotencyEnabled, failureRatePercent, forceDecline, artificialDelayMs, retryMode: "NON_BLOCKING" | "BLOCKING" }`
- `PUT /api/chaos/inventory` — `{ idempotencyEnabled, artificialDelayMs, forceOutOfStock }`
- `POST /api/consumers/{service}/{action}` — `service` ∈ `{payment, inventory, order}`, `action` ∈ `{pause, resume}`
- `POST /api/scenarios/{scenarioId}/apply` — 원클릭 실무 시나리오 프리셋 적용 (`problem` 또는 `solution` 단계)
  - Body: `{ phase: "PROBLEM" | "SOLUTION", autoTrigger: true | false }`
  - `scenarioId`: `dual-write-outbox`, `duplicate-idempotency`, `ordering-key`, `hot-partition`, `poison-pill`, `blocking-vs-nonblocking`, `slow-consumer-lag`, `fanout-pause-resume`, `saga-compensation`
- `POST /api/lab/reset` — 전체 DB 도메인 데이터·DLT·Anomalies·Chaos 설정 초기화 및 시드 재고 복구

### 4.3 관측 / 추적 / DB 상태 조회 API
- `GET /api/topology/snapshot` — 노드/엣지 초기 상태, 서비스 헬스, 현재 카운터 및 Chaos 요약
- `GET /api/kafka/lag` — 토픽별 파티션 LEO, Consumer Group별 Committed Offset, Lag, Group State, 멤버-파티션 할당 현황
- `GET /api/events/recent?limit=100` — 최근 관측 이벤트 목록
- `GET /api/traces/{traceIdOrOrderId}` — 해당 `traceId` 또는 `orderId`의 End-to-End 이벤트 워터폴 + 연관 Anomaly
- `GET /api/state/snapshot` — 최근 주문(`orders`), Outbox(`outbox_events`), 결제(`payments` + `processed_events`), 재고(`inventory_items` + `inventory_reservations`) 통합 스냅샷
- `GET /api/anomalies?limit=50` — 탐지된 실무 이상 징후 목록

### 4.4 DLT 검사 및 Replay API
- `GET /api/dlt/records?status=PENDING|REPLAYED|ALL` — DLT 적재 목록 조회
- `GET /api/dlt/records/{id}` — 단건 상세(헤더, 예외, Raw Payload)
- `POST /api/dlt/records/{id}/replay` — 단건 Replay (`{ editedPayload?: string, overrideKey?: string }`)
- `POST /api/dlt/records/replay-batch` — 선택 일괄 Replay (`{ ids: number[] }`)

---

## 5. 내부 서비스 간 API 규약 (`8081`, `8082`, `8083`)

각 도메인 서비스는 아래 공통 관리 엔드포인트를 노출해 `observatory-service`가 통합 제어한다.

- `GET /internal/state` — 서비스 DB 스냅샷(최근 레코드 50건 + 집계 카운트) 및 현재 Chaos/Consumer 상태 반환
- `GET /internal/chaos` / `PUT /internal/chaos` — 서비스별 Chaos 설정 조회·변경
- `POST /internal/consumers/{pause|resume}` — `KafkaListenerEndpointRegistry`를 통한 리스너 일시중지·재개
- `POST /internal/reset` — 해당 서비스 스키마 테이블 초기화 및 Chaos 기본값 복구
- (`order-service` 전용) `POST /internal/outbox/relay-now` — Outbox 수동 즉시 릴레이 트리거

---

## 6. 실시간 SSE 스트림 규약 (`GET /api/stream/events`)

`observatory-service`는 `text/event-stream`으로 아래 5종 이벤트를 푸시한다.

| SSE `event:` 이름 | 주기 / 트리거 | Payload 핵심 필드 |
|---|---|---|
| `MESSAGE_OBSERVED` | 토픽 메시지 관측 즉시 | `{ id, eventId, traceId, orderId, topic, partition, offset, key, eventType, producer, retryAttempt, replayedFromDlt, observedAt }` |
| `LAG_SNAPSHOT` | 1초 주기 | `{ timestamp, topics: [{ topic, partitions: [{ partition, endOffset }] }], groups: [{ groupId, state, totalLag, members: [{ memberId, host, assignedPartitions }], partitionLags: [{ topic, partition, committedOffset, endOffset, lag }] }] }` |
| `SERVICE_STATUS` | 상태/Chaos 변경 시 및 3초 주기 | `{ service, up, consumerState: "RUNNING"|"PAUSED", chaosConfig, metrics: { processedCount, duplicateSkippedCount, errorCount } }` |
| `DLT_RECORDED` | DLT 메시지 적재 즉시 | `{ id, dltTopic, originalTopic, originalPartition, originalOffset, traceId, exceptionClass, exceptionMessage, createdAt }` |
| `ANOMALY_DETECTED` | 이상 징후 탐지 즉시 | `{ id, anomalyType, severity, traceId, orderId, serviceName, summary, detectedAt }` |
