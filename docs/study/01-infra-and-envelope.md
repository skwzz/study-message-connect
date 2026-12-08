# Ch 01. KRaft 인프라 · DB 스키마 격리 · 공통 EventEnvelope 계약

> **대상 Phase**: Phase 0 (인프라 & 모노레포 부트스트랩)  
> **학습 목표**: 현업 Kafka 환경에서 왜 Zookeeper 없는 KRaft 모드, `auto.create.topics.enable=false`, 3-Broker 복제(`RF=3, min.insync.replicas=2`), 서비스별 DB 스키마 격리, 그리고 공통 `EventEnvelope`·헤더 규약이 필수인지 실제 구현 코드를 따라가며 이해한다.

---

## 1. 실무 배경: 왜 이 기반 구조가 필요한가?

1. **토픽 자동 생성 금지 (`KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`)**
   - 현업에서 토픽 자동 생성이 켜져 있으면 오타가 난 토픽명(예: `order.event` vs `order.events`)이 파티션 1개·복제 1개로 조용히 생성되어 장애 원인을 찾기 어렵다.
   - 따라서 브로커에서 자동 생성을 차단하고, 전용 초기화 단계(`kafka-init-topics`)에서 파티션 수·복제 계수·`min.insync.replicas`를 명시적으로 선언한다.
2. **Single-Broker 개발 모드 + 3-Broker KRaft HA 모드 분리**
   - 평상시 기능 개발·UI 실험은 가벼운 단일 브로커(`localhost:9092`)로 빠르게 수행하고, 고가용성(HA)·ISR 장애 실험 시에는 `--profile ha`로 3노드 KRaft Quorum(`localhost:19092,29092,39092`)을 띄워 `replication.factor=3`, `min.insync.replicas=2` 동작을 직접 검증할 수 있게 분리했다.
3. **마이크로서비스 DB 논리 격리**
   - 하나의 PostgreSQL 컨테이너를 쓰더라도 서비스마다 스키마(`order_svc`, `payment_svc`, `inventory_svc`, `observatory_svc`)를 완전히 분리해, 서비스 간 DB 직접 JOIN 대신 **오직 Kafka 이벤트와 내부 API로만 통신**하는 실무 원칙을 강제한다.
4. **공통 이벤트 계약 (`common-events` & `frontend/src/types/contracts.ts`)**
   - 토픽명, Kafka 헤더, `EventEnvelope<T>`, 도메인 Payload, Chaos DTO를 중앙 모듈로 통일하면 문자열 하드코딩으로 인한 런타임 오류를 원천 차단하고, `eventId`(멱등성)·`traceId`(분산 추적)·`schemaVersion`(스키마 진화)을 전 구간 일관되게 전파할 수 있다.

---

## 2. 인프라 및 계약 구조 다이어그램 (Mermaid)

### 2.1 Docker Compose 기본 모드 vs 3-Broker HA 모드

```mermaid
flowchart TB
    subgraph DEFAULT["기본 모드: docker compose up -d"]
        K1["kafka (Node 1, KRaft Combined, :9092)"]
        KI1["kafka-init-topics (8 Topics, RF=1, ISR=1)"]
        UI1["kafka-ui (:8989)"]
        PG[("postgres:16-alpine (:5432) - 4 Schemas")]
        KI1 -->|"Init Once"| K1
        UI1 -->|"Inspect"| K1
    end

    subgraph HA["HA 모드: docker compose --profile ha up -d"]
        H1["kafka-ha-1 (Node 1, :19092)"]
        H2["kafka-ha-2 (Node 2, :29092)"]
        H3["kafka-ha-3 (Node 3, :39092)"]
        KI2["kafka-ha-init-topics (8 Topics, RF=3, min.ISR=2)"]
        UI2["kafka-ui-ha (:8990)"]
        H1 <-->|"KRaft Quorum :9093"| H2
        H2 <-->|"KRaft Quorum :9093"| H3
        H3 <-->|"KRaft Quorum :9093"| H1
        KI2 -->|"Init Once"| H1
        UI2 -->|"Inspect"| H1
    end
```

### 2.2 공통 계약 계층 (`common-events` ↔ 각 서비스 ↔ Frontend)

```mermaid
flowchart LR
    CE["common-events (Java Library)"]
    CE --> ORD["order-service (:8081)"]
    CE --> PAY["payment-service (:8082)"]
    CE --> INV["inventory-service (:8083)"]
    CE --> OBS["observatory-service (:8080)"]
    OBS <-->|"REST + SSE JSON Contract"| TS["frontend/src/types/contracts.ts"]
    TS --> STORE["useObservatoryStore (Zustand Buffer 500)"]
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 KRaft 브로커 공통 설정 및 토픽 자동 생성 금지

- **파일 위치**: [docker-compose.yml](../../infra/docker-compose.yml#L1-L32)
- **핵심 포인트**:
  - `PLAINTEXT://:29092`(컨테이너 내부 통신), `PLAINTEXT_HOST://:9092`(호스트 Spring Boot 앱 접속), `CONTROLLER://:9093`(KRaft 컨트롤러 쿼럼) 3개 리스너를 명확히 분리한다.
  - `KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"`로 미등록 토픽 자동 생성을 차단한다.
  - HA 환경에서는 `KAFKA_MIN_INSYNC_REPLICAS: 2`, `KAFKA_DEFAULT_REPLICATION_FACTOR: 3`을 적용해 브로커 1대 다운은 견디고 2대 다운 시 쓰기를 차단해 유실을 방지한다.

```yaml
x-kafka-environment: &kafka-environment
  KAFKA_PROCESS_ROLES: broker,controller
  KAFKA_LISTENERS: PLAINTEXT://:29092,PLAINTEXT_HOST://:9092,CONTROLLER://:9093
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
  KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
  KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
  KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
  KAFKA_LOG_DIRS: /var/lib/kafka/data

x-kafka-ha-environment: &kafka-ha-environment
  <<: *kafka-environment
  CLUSTER_ID: 5L6g3nShT-eMCtK--X86sw
  KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-ha-1:9093,2@kafka-ha-2:9093,3@kafka-ha-3:9093
  KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
  KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
  KAFKA_MIN_INSYNC_REPLICAS: 2
  KAFKA_DEFAULT_REPLICATION_FACTOR: 3
```

### 3.2 8개 실무 토픽 선언적 초기화 (`kafka-init-topics`)

- **파일 위치**: [docker-compose.yml](../../infra/docker-compose.yml#L49-L75)
- **핵심 포인트**: 도메인 토픽(3 파티션), Non-blocking Retry 토픽(3 파티션), DLT 토픽(3 파티션), 이상 징후 토픽(1 파티션)을 `--if-not-exists`로 멱등하게 생성한다.

```yaml
      create_topic() {
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server "$$BOOTSTRAP_SERVERS" \
          --create --if-not-exists --topic "$$1" --partitions "$$2" \
          --replication-factor "$$REPLICATION_FACTOR" --config "min.insync.replicas=$$MIN_INSYNC_REPLICAS"
      }

      create_topic order.events 3
      create_topic payment.events 3
      create_topic inventory.events 3
      create_topic order.events.payment-retry-1 3
      create_topic order.events.payment-retry-2 3
      create_topic order.events.payment-dlt 3
      create_topic order.events.inventory-dlt 3
      create_topic lab.anomalies 1
```

### 3.3 서비스별 PostgreSQL 스키마 격리

- **파일 위치**: [init-schemas.sql](../../infra/postgres/init-schemas.sql#L1-L4)
- **핵심 포인트**: PostgreSQL 컨테이너 최초 기동 시 `/docker-entrypoint-initdb.d/01-init-schemas.sql`로 마운트되어 4개 서비스 전용 스키마를 자동 생성한다.

```sql
CREATE SCHEMA IF NOT EXISTS order_svc AUTHORIZATION lab;
CREATE SCHEMA IF NOT EXISTS payment_svc AUTHORIZATION lab;
CREATE SCHEMA IF NOT EXISTS inventory_svc AUTHORIZATION lab;
CREATE SCHEMA IF NOT EXISTS observatory_svc AUTHORIZATION lab;
```

### 3.4 토픽명·표준 헤더·`EventEnvelope<T>` 계약 (`common-events`)

- **파일 위치**:
  - [TopicNames.java](../../backend/common-events/src/main/java/com/study/messageconnect/common/topic/TopicNames.java#L5-L28)
  - [KafkaHeaderNames.java](../../backend/common-events/src/main/java/com/study/messageconnect/common/header/KafkaHeaderNames.java#L3-L21)
  - [EventEnvelope.java](../../backend/common-events/src/main/java/com/study/messageconnect/common/event/EventEnvelope.java#L6-L32)
  - [OrderCreatedPayload.java](../../backend/common-events/src/main/java/com/study/messageconnect/common/event/payload/OrderCreatedPayload.java#L8-L16)
  - [PaymentChaosConfig.java](../../backend/common-events/src/main/java/com/study/messageconnect/common/chaos/PaymentChaosConfig.java#L5-L15)
- **핵심 포인트**:
  - `EventEnvelope<T>`는 `eventId`(컨슈머 멱등성 키), `traceId`(분산 추적 ID), `schemaVersion`(스키마 진화 대비), `occurredAt`(이벤트 발생 시각), `producer`(발행 서비스명)를 메타데이터로 강제한다.
  - `TopicNames.ALL_OBSERVED_TOPICS`를 `observatory-service`의 Wire-Tap 컨슈머가 그대로 구독하여 누락을 방지한다.

```java
public record EventEnvelope<T>(
        UUID eventId,
        String traceId,
        EventType eventType,
        int schemaVersion,
        Instant occurredAt,
        String producer,
        T payload
) {
    public static final int DEFAULT_SCHEMA_VERSION = 1;

    public static <T> EventEnvelope<T> of(String traceId, EventType eventType, String producer, T payload) {
        return of(UUID.randomUUID(), traceId, eventType, DEFAULT_SCHEMA_VERSION, Instant.now(), producer, payload);
    }
}
```

### 3.5 실무 Spring Kafka 기본 설정 (`application.yml` 예시)

- **파일 위치**: [payment-service/application.yml](../../backend/payment-service/src/main/resources/application.yml#L6-L36)
- **핵심 포인트**:
  - Producer: `acks: all`, `enable.idempotence: true`, `max.in.flight.requests.per.connection: 5`, `compression.type: lz4`로 무유실·무중복·배칭 압축을 기본 적용한다.
  - Consumer: `enable-auto-commit: false`, `ack-mode: MANUAL_IMMEDIATE`, `ErrorHandlingDeserializer`, `CooperativeStickyAssignor`, `concurrency: 3`(3개 파티션 1:1 매칭)을 기본 적용한다.
  - Spring YAML에서 점(`.`)이 포함된 Kafka 속성 키는 `"[enable.idempotence]"`처럼 대괄호로 감싸야 바인딩 시 키가 분해되지 않는다.

```yaml
    consumer:
      group-id: payment-group
      enable-auto-commit: false
      auto-offset-reset: earliest
      max-poll-records: 20
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        "[spring.deserializer.key.delegate.class]": org.apache.kafka.common.serialization.StringDeserializer
        "[spring.deserializer.value.delegate.class]": org.apache.kafka.common.serialization.JsonDeserializer
        "[spring.json.trusted.packages]": "com.study.messageconnect.*"
        "[max.poll.interval.ms]": 15000
        "[partition.assignment.strategy]": org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    listener:
      ack-mode: MANUAL_IMMEDIATE
      concurrency: 3
```

### 3.6 프론트엔드 계약 타입 및 고빈도 SSE 버퍼 스토어

- **파일 위치**:
  - [contracts.ts](../../frontend/src/types/contracts.ts#L1-L160)
  - [useObservatoryStore.ts](../../frontend/src/store/useObservatoryStore.ts#L1-L58)
- **핵심 포인트**: `any` 없이 백엔드 계약과 1:1 대응되는 타입을 정의하고, Burst 발행 시 브라우저 메모리 폭증을 막기 위해 Zustand 스토어에서 관측 이벤트를 최대 500건(`eventLimit = 500`), Anomaly를 최대 200건으로 슬라이딩 버퍼링한다.

```ts
const eventLimit = 500
const anomalyLimit = 200

export const useObservatoryStore = create<ObservatoryState & ObservatoryActions>()((set) => ({
  ...initialState,
  pushEvent: (event) => set(({ events }) => ({ events: [event, ...events].slice(0, eventLimit) })),
  setLagSnapshot: (lagSnapshot) => set({ lagSnapshot }),
  pushAnomaly: (anomaly) => set(({ anomalies }) => ({
    anomalies: [anomaly, ...anomalies].slice(0, anomalyLimit),
  })),
  ...
}))
```

---

## 4. 직접 따라하기 (Hands-on Check)

Phase 0 완료 시점에서 아래 명령으로 인프라·백엔드 계약·프론트엔드 쉘을 직접 검증할 수 있다.

1. **Docker Compose 설정 및 기본 인프라 기동 확인**:
   ```powershell
   docker compose -f infra/docker-compose.yml config --quiet
   docker compose -f infra/docker-compose.yml --profile ha config --quiet
   docker compose -f infra/docker-compose.yml up -d
   ```
   - 브라우저에서 `http://localhost:8989` (Kafka UI)에 접속해 8개 토픽이 파티션 수(3 / 1)대로 생성되었는지 확인한다.
2. **백엔드 멀티 모듈 빌드 및 계약 단위 테스트 실행**:
   ```powershell
   .\backend\gradlew.bat -p backend :common-events:test :common-events:build compileJava test --no-daemon
   ```
   - `ContractsConstantsTest`와 `EventEnvelopeSerializationTest`를 포함한 19개 단위 테스트가 모두 통과하는지 확인한다.
3. **프론트엔드 스튜디오 쉘 빌드 및 실행**:
   ```powershell
   Set-Location frontend
   npm run build
   npm run dev
   ```
   - 브라우저에서 `http://localhost:5173` 접속 후 5개 관제 탭(`Topology`, `Chaos Lab`, `Lag Monitor`, `Trace & State`, `DLT Console`) 레이아웃을 확인한다.

---

## 5. 핵심 설정값 치트시트

| 설정 키 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `"false"` | 오타로 인한 의도치 않은 1-파티션 토픽 자동 생성 방지 |
| `KAFKA_MIN_INSYNC_REPLICAS` (HA) | `2` (RF=3 기준) | `acks=all`과 조합해 브로커 1대 장애 허용, 2대 장애 시 데이터 유실 대신 쓰기 거부 |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `0` | 로컬 학습 환경에서 초기 컨슈머 그룹 조인 지연(기본 3초) 제거 |
| `enable.idempotence` | `true` | Producer 재시도 시 브로커 레벨 중복 저장 및 파티션 내 순서 역전 방지 |
| `enable-auto-commit` | `false` | 처리 완료 전 자동 커밋으로 인한 메시지 유실(At-Most-Once) 원천 차단 |
| `partition.assignment.strategy` | `CooperativeStickyAssignor` | 리밸런싱 시 전체 파티션 회수(Stop-the-World) 없이 변경분만 점진 재할당 |
