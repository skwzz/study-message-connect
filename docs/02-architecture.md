# 02. 시스템 아키텍처 및 실무 Kafka 설계서

## 1. 전체 아키텍처 개요

```mermaid
flowchart LR
    UI["Frontend Studio (React + Vite :5173)"]

    subgraph BFF["Control Plane & Telemetry"]
        OBS["observatory-service (:8080) - BFF / SSE / AdminClient / DLT Replay"]
    end

    subgraph SERVICES["Domain Microservices (Spring Boot 3.4 / Java 21)"]
        ORD["order-service (:8081) - Outbox Relay + Saga"]
        PAY["payment-service (:8082) - Idempotency + Retry/DLT"]
        INV["inventory-service (:8083) - Fan-out + Ordering Guard"]
    end

    subgraph KAFKA["Apache Kafka Cluster (KRaft Mode)"]
        T1["order.events (3P)"]
        T2["payment.events (3P)"]
        T3["inventory.events (3P)"]
        TR["order.events.payment-retry-1 / 2 (3P)"]
        TD["payment-dlt / inventory-dlt (3P)"]
        TA["lab.anomalies (1P)"]
    end

    subgraph DB["PostgreSQL 16 (Logical Schema Isolation)"]
        DB1[("order_svc: orders, outbox_events")]
        DB2[("payment_svc: payments, processed_events")]
        DB3[("inventory_svc: items, reservations, processed_events")]
        DB4[("observatory_svc: observed_events, dlt_records, anomalies")]
    end

    UI <-->|"REST API + SSE (/api/stream/events)"| OBS
    OBS -->|"Proxy Commands & Chaos API"| ORD
    OBS -->|"Chaos & Pause/Resume API"| PAY
    OBS -->|"Chaos & Pause/Resume API"| INV

    ORD <--> DB1
    PAY <--> DB2
    INV <--> DB3
    OBS <--> DB4

    ORD -->|"Produce (acks=all, idempotent)"| T1
    T1 -->|"payment-group"| PAY
    T1 -->|"inventory-group"| INV
    PAY -->|"Produce"| T2
    INV -->|"Produce"| T3
    T2 -->|"order-saga-group"| ORD
    T3 -->|"order-saga-group"| ORD

    PAY -.->|"Transient Error"| TR
    TR -.->|"Backoff Retry"| PAY
    PAY -.->|"Poison Pill / Exhausted"| TD
    INV -.->|"Exhausted / Poison Pill"| TD
    INV -.->|"Ordering Violation"| TA

    T1 & T2 & T3 & TR & TD & TA -.->|"observatory-tap-group (Wire-Tap)"| OBS
    OBS -.->|"AdminClient Poll (1s)"| KAFKA
    OBS -.->|"DLT Replay / Poison Pill Inject"| T1
```

---

## 2. 디렉토리 및 모듈 구조 (Monorepo)

Gradle 멀티 모듈 모노레포 + 독립 `frontend` 디렉토리 구조를 사용한다.

```text
study-message-connect/
├── AGENTS.md                        # 에이전트/Codex 협업 규칙 및 검증 기준
├── docs/                            # 설계 및 요구사항 문서
│   ├── 01-requirements.md
│   ├── 02-architecture.md
│   ├── 03-contracts.md
│   └── 04-roadmap.md
├── infra/
│   ├── docker-compose.yml           # 기본(1-Broker KRaft) + HA 프로필(3-Broker KRaft) + Postgres + Kafka UI
│   └── postgres/
│       └── init-schemas.sql         # order_svc, payment_svc, inventory_svc, observatory_svc 스키마 생성
├── backend/
│   ├── settings.gradle.kts
│   ├── build.gradle.kts
│   ├── gradlew / gradlew.bat
│   ├── common-events/               # 공통 EventEnvelope, Topic/Header 상수, DTO, ChaosConfig DTO
│   ├── order-service/               # :8081 주문 API, Outbox Relay, Saga Listener
│   ├── payment-service/             # :8082 결제 컨슈머, Idempotency, Retry/DLT, Chaos
│   ├── inventory-service/           # :8083 재고 컨슈머(Fan-out), 순서 검증, 보상 처리
│   └── observatory-service/         # :8080 BFF, Wire-Tap, AdminClient, SSE, DLT Replay, Guided Scenarios
└── frontend/                        # :5173 React 19 + TypeScript + Vite + Tailwind + React Flow + Recharts
    ├── package.json
    ├── vite.config.ts               # /api -> http://localhost:8080 프록시
    └── src/
        ├── api/                     # REST Client & SSE Hook
        ├── store/                   # Zustand 실시간 상태 스토어
        ├── components/              # 공통 배지, 토글, JSON 뷰어 등
        └── pages/
            ├── TopologyPage.tsx     # 실시간 토폴로지 & 애니메이션 캔버스
            ├── ChaosLabPage.tsx     # 메시지 발행기, Chaos 제어, 실무 시나리오 가이드
            ├── LagMonitorPage.tsx   # 파티션/오프셋/Lag 시각화 & Rebalance 모니터
            ├── TracePage.tsx        # traceId 워터폴 & DB 정합성 비교 뷰
            └── DltConsolePage.tsx   # DLT 검사기 & 수정/Replay 콘솔
```

---

## 3. 기술 스택 및 버전 명세

| 영역 | 기술 | 선정 이유 |
|---|---|---|
| Backend Runtime | Java 21 LTS, Spring Boot `3.4.x`, Gradle `8.x` (Kotlin DSL) | 로컬 JDK 21 호환, Virtual Threads / 최신 `spring-kafka` 3.3.x 지원 |
| Kafka Client | `spring-kafka` (Apache Kafka Client `3.8.x` / `3.9.x`) | `@RetryableTopic`, `ErrorHandlingDeserializer`, `KafkaListenerEndpointRegistry`, `AdminClient` 표준 활용 |
| Database & Migration | PostgreSQL 16, Spring Data JPA, Flyway | Outbox(`FOR UPDATE SKIP LOCKED`), 멱등성 유니크 제약, 스키마 버전 관리 |
| Realtime Push | Spring MVC `SseEmitter` (SSE) | 단방향 실시간 텔레메트리에 최적, 자동 재연결, 별도 브로커 불필요, 구현 단순·안정적 |
| Frontend | React 19, TypeScript 5, Vite 6, Tailwind CSS 4 | 빠른 개발 서버, 엄격한 계약 타입 공유 |
| Visualization | `@xyflow/react` (React Flow), `recharts`, `lucide-react` | 인터랙티브 노드-엣지 토폴로지 애니메이션 및 실시간 Lag/TPS 시계열 차트 |
| State Management | `zustand`, `@tanstack/react-query` | SSE 고빈도 업데이트(Zustand)와 REST 스냅샷 조회(React Query) 역할 분리 |
| Container Infra | Apache Kafka `apache/kafka:3.9.0` (KRaft), `postgres:16-alpine`, `kafbat/kafka-ui` | Zookeeper 없는 최신 KRaft 아키텍처, 가벼운 로컬 실행 + Reference UI 교차 검증 |

---

## 4. Kafka 인프라 설계 (Docker Compose)

### 4.1 실행 모드 (Profiles)

1. **기본 모드 (`docker compose up -d`) — 빠른 로컬 개발 & 기능 실험**
   - `kafka-1`: 단일 브로커 KRaft (Controller + Broker 겸용), 외부 접속 `localhost:9092`, 내부 `kafka-1:29092`
   - `postgres`: `localhost:5432` (DB: `kafkalab`, User/PW: `lab`/`lab`)
   - `kafka-ui`: `http://localhost:8989` (Kafka 내부 상태 교차 검증용)
   - 기본 토픽 설정: `partitions=3`, `replication.factor=1`, `min.insync.replicas=1`

2. **HA 클러스터 모드 (`docker compose --profile ha up -d`) — 실무 브로커 장애·복제 실험**
   - `kafka-1` (`localhost:19092`), `kafka-2` (`localhost:29092`), `kafka-3` (`localhost:39092`) — 3-Node KRaft Quorum
   - 토픽 설정: `partitions=3`, `replication.factor=3`, `min.insync.replicas=2`
   - 스프링 부트 프로필 `spring.profiles.active=ha`로 부트스트랩 서버(`localhost:19092,localhost:29092,localhost:39092`) 전환.
   - 실험: `docker compose --profile ha stop kafka-2` 실행 시 무중단 처리 확인 → `kafka-3`까지 추가 중지 시 `min.insync.replicas=2` 미달로 Producer `NotEnoughReplicasException` 발생 및 데이터 유실 방어 확인.

---

## 5. 실무 Kafka 설정 및 핵심 패턴 설계

### 5.1 Producer 실무 설정 (`order-service`, `payment-service`, `inventory-service`)

```yaml
spring.kafka.producer:
  acks: all                                  # 모든 ISR 복제 완료 보장 (데이터 유실 방지)
  enable-idempotence: true                   # 네트워크 재전송 시 브로커 레벨 중복/순서 역전 방지
  retries: 2147483647                        # delivery.timeout.ms 내에서 안전 재시도
  properties:
    max.in.flight.requests.per.connection: 5 # idempotence=true 시 5까지 순서 보장
    delivery.timeout.ms: 30000
    request.timeout.ms: 10000
    linger.ms: 10                            # 마이크로 배칭으로 처리량 개선
    batch.size: 32768                        # 32KB 배치
    compression.type: lz4                    # 네트워크 대역폭 절감 및 낮은 CPU 오버헤드
```

### 5.2 Consumer 실무 설정 (`payment-service`, `inventory-service`, `order-service`)

```yaml
spring.kafka.consumer:
  enable-auto-commit: false                  # 자동 커밋 금지 (처리 전 커밋으로 인한 메시지 유실 방지)
  auto-offset-reset: earliest
  max-poll-records: 20                       # 한 번에 너무 많이 가져와 poll timeout 유발하는 문제 방지
  key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
  value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
  properties:
    spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
    spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
    spring.json.trusted.packages: "com.study.messageconnect.*"
    max.poll.interval.ms: 15000              # 실험 시 Rebalance Storm을 빠르게 관측할 수 있도록 15초로 설정 (실무 기본 5분)
    session.timeout.ms: 10000
    heartbeat.interval.ms: 3000
    partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
spring.kafka.listener:
  ack-mode: MANUAL_IMMEDIATE                 # 비즈니스 로직 + DB 커밋 완료 후 명시적 오프셋 커밋
  concurrency: 3                             # 파티션 3개와 1:1 매칭
```

> **왜 `CooperativeStickyAssignor`인가?**  
> 기존 `RangeAssignor` / `RoundRobinAssignor`는 리밸런싱 시 **Stop-the-World**로 모든 컨슈머의 파티션 할당을 회수한다. `CooperativeStickyAssignor`는 이동이 필요한 파티션만 점진적으로 재할당하여 리밸런싱 중 Lag 스파이크를 최소화한다.

### 5.3 Transactional Outbox Pattern (`order-service`)

1. **Outbox Mode ON (Production Default)**:
   - 주문 생성 요청 시 단일 `@Transactional` 안에서 `orders` INSERT + `outbox_events` INSERT(`status = PENDING`) 수행.
   - 별도 `OutboxRelayScheduler` (`@Scheduled(fixedDelay = 200)`)가 PostgreSQL에서 `SELECT * FROM order_svc.outbox_events WHERE status = 'PENDING' ORDER BY id ASC LIMIT 50 FOR UPDATE SKIP LOCKED`로 레코드를 가져와 Kafka 발행.
   - 브로커 ack 성공 시 `status = PUBLISHED`, `published_at = now()` 업데이트. 실패 시 `retry_count++` 후 다음 주기에 재시도(최대 재시도 초과 시 `FAILED`).
2. **Outbox Mode OFF (Chaos: Dual-Write Failure)**:
   - `orders` INSERT 후 트랜잭션 커밋 → 직후 `KafkaTemplate.send()` 직접 호출.
   - `simulateDualWriteFailure=true`이면 DB 커밋 직후 Kafka 발행을 의도적으로 스킵/예외 발생시켜 **DB에는 주문이 있지만 Kafka에는 이벤트가 없는 데이터 불일치(Orphan Order)** 상태를 재현한다.

```mermaid
sequenceDiagram
    participant C as Client / Observatory
    participant O as order-service
    participant DB as PostgreSQL (order_svc)
    participant R as OutboxRelayScheduler
    participant K as Kafka (order.events)

    rect rgba(16, 185, 129, 0.14)
        Note over C,K: Production Mode (Transactional Outbox ON)
        C->>O: POST /orders
        O->>DB: BEGIN TX -> INSERT orders + INSERT outbox_events(PENDING) -> COMMIT
        O-->>C: 201 Created (outboxUsed=true)
        loop Every 200ms (FOR UPDATE SKIP LOCKED)
            R->>DB: SELECT PENDING outbox_events LIMIT 50
            R->>K: Publish ORDER_CREATED (acks=all)
            K-->>R: Broker ACK
            R->>DB: UPDATE outbox_events SET status=PUBLISHED
        end
    end

    rect rgba(244, 63, 94, 0.14)
        Note over C,K: Chaos Mode (Outbox OFF + Dual-Write Failure)
        C->>O: POST /orders
        O->>DB: INSERT orders -> COMMIT
        O--xK: Publish Failed (Injected Fault)
        Note right of DB: Orphan Order 발생 (DB 커밋 O, Kafka 발행 X)
    end
```

### 5.4 Consumer Idempotency (`payment-service`, `inventory-service`)

- 모든 이벤트는 UUID `eventId`를 가진다.
- `Idempotency ON (Production Default)`:
  - 컨슈머 트랜잭션 시작 시 `processed_events(event_id PRIMARY KEY, consumer_group, processed_at)`에 `INSERT ... ON CONFLICT DO NOTHING` (또는 유니크 제약 체크).
  - 이미 처리된 `event_id`면 비즈니스 로직을 실행하지 않고 즉시 `ack.acknowledge()` 후 중복 스킵 메트릭/로그를 기록한다.
- `Idempotency OFF (Chaos: Duplicate Processing)`:
  - `processed_events` 검사를 우회하여 동일 `eventId`가 2회 들어올 경우 `payments` 테이블에 중복 결제 레코드가 생성되도록 한다. `observatory-service`는 동일 `orderId`에 `APPROVED` 결제가 2건 이상 생길 때 `DUPLICATE_PAYMENT` Anomaly를 탐지해 UI에 적색 경고를 띄운다.

### 5.5 Poison Pill, Non-blocking Retry & DLT 설계 (`payment-service`)

1. **Poison Pill (`DeserializationException`)**:
   - `ErrorHandlingDeserializer`가 역직렬화 실패를 포착하면 `DefaultErrorHandler`에서 `DeserializationException`을 **Not-Retryable 예외**로 지정하여 재시도 없이 즉시 `order.events.payment-dlt`로 전송하고 오프셋을 커밋한다.
2. **Non-blocking Retry Mode (Default)**:
   - 일시적 비즈니스/외부 연동 오류(`TransientPaymentException`) 발생 시 메인 파티션을 막지 않고 별도 토픽으로 라우팅:
     - 1차 실패 → `order.events.payment-retry-1` (지연 2초)
     - 2차 실패 → `order.events.payment-retry-2` (지연 5초)
     - 최종 실패 → `order.events.payment-dlt` (원본 토픽, 파티션, 오프셋, 예외 클래스/메시지, 스택 요약 헤더 포함)
3. **Blocking Retry Mode (Chaos Comparison)**:
   - `retryMode = BLOCKING` 설정 시 컨슈머 스레드에서 `Thread.sleep` 기반 동기 백오프 재시도(2초 → 4초 → 6초)를 수행하여 **단일 실패 메시지가 같은 파티션의 모든 정상 후속 메시지를 블로킹(Head-of-Line Blocking)**하는 현상을 눈으로 확인하게 한다.
4. **DLT Replay (`observatory-service`)**:
   - DLT에 적재된 메시지는 `observatory_svc.dlt_records`에 인덱싱된다.
   - 사용자가 UI에서 Payload를 수정하거나 장애 원인을 해소한 뒤 `Replay`를 누르면 `observatory-service`가 원본 토픽(`order.events`)으로 `X-Replayed-From-Dlt: true`, `X-Replay-Record-Id` 헤더와 함께 재발행하고 상태를 `REPLAYED`로 갱신한다.

```mermaid
flowchart LR
    MAIN["order.events (Main Topic)"] --> PAY["payment-service Consumer"]
    PAY -->|"정상 처리"| OK["payment.events (APPROVED)"]
    PAY -->|"Deserialization Error (Poison Pill)"| DLT["order.events.payment-dlt"]
    PAY -->|"일시 장애 1차 (Non-blocking)"| R1["payment-retry-1 (2s backoff)"]
    R1 -->|"재시도 실패 2차"| R2["payment-retry-2 (5s backoff)"]
    R2 -->|"최종 실패 (Exhausted)"| DLT
    DLT -->|"Wire-Tap 인덱싱"| OBS["observatory-service (DLT Console)"]
    OBS -->|"Payload 수정 후 Replay"| MAIN
```

### 5.6 순서 보장 검증 (`inventory-service`)

- `order.events`의 `ORDER_CREATED`와 `ORDER_CANCELLED`는 정상 모드에서 `key = orderId`로 발행되어 항상 같은 파티션에 순차 저장된다.
- Chaos Lab에서 Key 전략을 `NULL`로 변경하고 `Create + Immediate Cancel`을 실행하면 두 이벤트가 서로 다른 파티션(`P0`, `P2` 등)에 떨어져 `ORDER_CANCELLED`가 `ORDER_CREATED`보다 먼저 소비될 수 있다.
- `inventory-service`가 `ORDER_CANCELLED` 수신 시 해당 `orderId`의 예약 레코드(`inventory_reservations`)가 아직 없으면 이를 **Ordering Violation**으로 판정하고 `lab.anomalies` 토픽에 `ORDERING_VIOLATION` 이벤트를 발행한다.

---

## 6. 데이터베이스 스키마 설계 (PostgreSQL 16)

단일 PostgreSQL 인스턴스(`kafkalab`) 내에 서비스별 스키마를 완전히 분리한다.

```mermaid
erDiagram
    ORDER_SVC_ORDERS {
        uuid id PK
        varchar customer_id
        varchar product_code
        int quantity
        numeric amount
        varchar status
        varchar trace_id
    }
    ORDER_SVC_OUTBOX_EVENTS {
        bigserial id PK
        uuid event_id UK
        varchar aggregate_id
        varchar topic
        varchar partition_key
        varchar event_type
        varchar status
        int retry_count
    }
    PAYMENT_SVC_PAYMENTS {
        bigserial id PK
        uuid order_id
        uuid event_id
        numeric amount
        varchar status
    }
    PAYMENT_SVC_PROCESSED_EVENTS {
        uuid event_id PK
        varchar consumer_group
    }
    INVENTORY_SVC_ITEMS {
        varchar product_code PK
        int available_qty
        int reserved_qty
    }
    INVENTORY_SVC_RESERVATIONS {
        uuid order_id PK
        varchar product_code
        int quantity
        varchar status
    }
    OBSERVATORY_OBSERVED_EVENTS {
        bigserial id PK
        varchar event_id
        varchar trace_id
        varchar topic
        int partition_num
        bigint offset_num
    }
    OBSERVATORY_DLT_RECORDS {
        bigserial id PK
        varchar dlt_topic
        varchar original_topic
        varchar exception_class
        varchar status
    }
    OBSERVATORY_ANOMALIES {
        bigserial id PK
        varchar anomaly_type
        varchar severity
        varchar trace_id
    }

    ORDER_SVC_ORDERS ||--o{ ORDER_SVC_OUTBOX_EVENTS : "emits via outbox"
    INVENTORY_SVC_ITEMS ||--o{ INVENTORY_SVC_RESERVATIONS : "reserves"
```

### 6.1 `order_svc` 스키마
- `orders (id UUID PK, customer_id VARCHAR, product_code VARCHAR, quantity INT, amount NUMERIC, status VARCHAR, trace_id VARCHAR, key_strategy VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)`
- `outbox_events (id BIGSERIAL PK, event_id UUID UNIQUE, aggregate_id VARCHAR, topic VARCHAR, partition_key VARCHAR, event_type VARCHAR, payload JSONB, headers JSONB, status VARCHAR, retry_count INT, last_error TEXT, created_at TIMESTAMPTZ, published_at TIMESTAMPTZ)`

### 6.2 `payment_svc` 스키마
- `payments (id BIGSERIAL PK, order_id UUID, event_id UUID, amount NUMERIC, status VARCHAR, failure_reason TEXT, created_at TIMESTAMPTZ)` *(의도적으로 `order_id`에 UNIQUE 제약을 걸지 않아 Idempotency OFF 실험 시 중복 결제 레코드 생성이 DB에서도 관측되도록 설계)*
- `processed_events (event_id UUID PK, consumer_group VARCHAR, processed_at TIMESTAMPTZ)`

### 6.3 `inventory_svc` 스키마
- `inventory_items (product_code VARCHAR PK, product_name VARCHAR, available_qty INT, reserved_qty INT, updated_at TIMESTAMPTZ)` *(초기 시드 데이터: `SKU-KEYBOARD` 100개, `SKU-MONITOR` 50개, `SKU-LIMITED` 2개 — 품절/보상 시나리오용)*
- `inventory_reservations (order_id UUID PK, product_code VARCHAR, quantity INT, status VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ)`
- `processed_events (event_id UUID PK, consumer_group VARCHAR, processed_at TIMESTAMPTZ)`

### 6.4 `observatory_svc` 스키마
- `observed_events (id BIGSERIAL PK, event_id VARCHAR, trace_id VARCHAR, order_id VARCHAR, topic VARCHAR, partition_num INT, offset_num BIGINT, message_key VARCHAR, event_type VARCHAR, producer_service VARCHAR, payload_raw TEXT, headers_json JSONB, observed_at TIMESTAMPTZ)`
- `dlt_records (id BIGSERIAL PK, dlt_topic VARCHAR, dlt_partition INT, dlt_offset BIGINT, original_topic VARCHAR, original_partition INT, original_offset BIGINT, message_key VARCHAR, trace_id VARCHAR, exception_class VARCHAR, exception_message TEXT, payload_raw TEXT, headers_json JSONB, status VARCHAR, replayed_at TIMESTAMPTZ, created_at TIMESTAMPTZ)`
- `anomalies (id BIGSERIAL PK, anomaly_type VARCHAR, severity VARCHAR, trace_id VARCHAR, order_id VARCHAR, service_name VARCHAR, summary TEXT, details_json JSONB, detected_at TIMESTAMPTZ)`
