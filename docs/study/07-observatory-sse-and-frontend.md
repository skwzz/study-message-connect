# Ch 07. Observatory Wire-Tap · AdminClient Lag · SSE & Frontend Live Topology

> **대상 Phase**: Phase 1~4 전체 완료 (Topology, Lag Monitor, Trace/DB Inspector, DLT Console, AnomalyDetector, 9대 Guided Scenarios & Chaos Lab UI)  
> **학습 목표**: 여러 마이크로서비스와 Kafka 토픽 사이를 오가는 비동기 메시지를 **비침투적 Wire-Tap 컨슈머 + `AdminClient` Lag 폴러 + SSE 단일 스트림 + React Flow 파티클 애니메이션**으로 실시간 시각화하는 구조를 코드로 따라간다.

---

## 1. 실무 배경: 비동기 Kafka 파이프라인은 왜 관제 레이어가 필수인가?

1. **요청-응답과 다른 비동기 가시성 부족**
   - REST 호출과 달리 Kafka 기반 MSA는 메시지가 토픽·파티션에 쌓이고 여러 Consumer Group이 각자 속도로 소비하므로, "지금 메시지가 어디에 있고 어디서 밀리는지(Lag)"가 한눈에 보이지 않는다.
2. **비침투적 Wire-Tap 패턴 (`observatory-tap-group`)**
   - `observatory-service`가 전용 Consumer Group(`observatory-tap-group`)으로 모든 토픽(`TopicNames.ALL_OBSERVED_TOPICS`)을 `StringDeserializer`로 독립 소비한다.
   - 도메인 서비스 로직을 건드리지 않으며, 깨진 JSON(Poison Pill)이 들어와도 역직렬화 오류로 관제 서버가 죽지 않는다.
3. **단방향 실시간 텔레메트리: SSE (`SseEmitter`) + Zustand 슬라이딩 버퍼**
   - 대시보드 업데이트는 서버 → 브라우저 단방향 푸시가 대부분이므로 WebSocket보다 단순하고 자동 재연결을 지원하는 SSE(`/api/stream/events`)가 적합하다.
   - 브라우저에서는 Burst 트래픽 시 메모리 누수를 막기 위해 Zustand 스토어에서 이벤트를 최대 500건으로 슬라이딩 버퍼링하고, 엣지 애니메이션 펄스는 짧은 TTL 뒤 자동 정리한다.

---

## 2. 실시간 관제 파이프라인 다이어그램 (Mermaid)

```mermaid
flowchart LR
    K["Kafka 8 Topics (order/payment/inventory/retry/dlt/anomalies)"]
    K -->|"observatory-tap-group (StringDeserializer)"| WT["WireTapListener"]
    K -->|"AdminClient Poll (1s)"| LP["KafkaLagPoller"]
    SVC["order / payment / inventory (/internal/state)"] -->|"RestClient Poll (3s)"| HP["ServiceHealthPoller"]

    WT -->|"DB Save + MESSAGE_OBSERVED"| SSE["SseBroadcaster (/api/stream/events)"]
    LP -->|"LAG_SNAPSHOT"| SSE
    HP -->|"SERVICE_STATUS"| SSE

    SSE -->|"Single EventSource"| HOOK["useObservatoryStream.ts"]
    HOOK -->|"Buffer <= 500 + Edge Pulse"| STORE["useObservatoryStore (Zustand)"]
    STORE --> CANVAS["TopologyCanvas.tsx (@xyflow/react)"]
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 Poison Pill에도 죽지 않는 Wire-Tap 컨슈머 (`WireTapListener`)

- **파일 위치**: [WireTapListener.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/WireTapListener.java#L28-L61)
- **핵심 포인트**:
  - `TopicNames.ALL_OBSERVED_TOPICS` 전체를 SpEL로 구독한다.
  - `(topic, partition, offset)` 중복 저장을 방지하고, `orderId()` 추출 시 `JsonProcessingException`을 삼켜 깨진 JSON도 원문 그대로 저장·브로드캐스트한다.

```java
    @KafkaListener(topics = "#{T(com.study.messageconnect.common.topic.TopicNames).ALL_OBSERVED_TOPICS}")
    public void observe(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        if (!repository.existsByTopicAndPartitionNumAndOffsetNum(record.topic(), record.partition(), record.offset())) {
            Map<String, String> headers = new LinkedHashMap<>();
            for (Header header : record.headers()) {
                if (header.value() != null) {
                    headers.put(header.key(), new String(header.value(), StandardCharsets.UTF_8));
                }
            }
            var event = new ObservedEventEntity(record.topic(), record.partition(), record.offset(),
                    record.key(), record.value(), headers, orderId(record.value()), Instant.now());
            var saved = repository.save(event);
            broadcaster.broadcast(SseBroadcaster.Event.MESSAGE_OBSERVED, saved.message());
        }
        acknowledgment.acknowledge();
    }
```

### 3.2 Kafka `AdminClient` 기반 1초 주기 LEO / Consumer Lag 계산

- **파일 위치**: [KafkaLagPoller.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/KafkaLagPoller.java#L59-L90)
- **핵심 포인트**: `AdminClient.listOffsets(OffsetSpec.latest())`로 파티션별 Log End Offset(LEO)을, `listConsumerGroupOffsets`로 그룹별 Committed Offset을 조회해 실시간 `Lag = max(0, endOffset - committedOffset)`을 산출하고 SSE로 브로드캐스트한다.

```java
    @Scheduled(fixedDelay = 1000)
    public void poll() {
        try {
            LagSnapshot snapshot = fetch();
            latest = snapshot;
            broadcaster.broadcast(SseBroadcaster.Event.LAG_SNAPSHOT, snapshot);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException failure) {
            log.debug("Could not refresh Kafka lag snapshot", failure.getCause());
        }
    }
```

### 3.3 스레드 안전한 SSE 브로드캐스터 (`SseBroadcaster`)

- **파일 위치**: [SseBroadcaster.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/SseBroadcaster.java#L16-L43)
- **핵심 포인트**: `CopyOnWriteArrayList<SseEmitter>`를 사용해 다수 브라우저 연결을 안전하게 관리하고, 끊긴 클라이언트(`IOException`)는 즉시 제거해 다른 클라이언트 전송을 막지 않는다.

```java
    public void broadcast(Event event, Object payload) {
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name(event.name()).data(payload, MediaType.APPLICATION_JSON));
            } catch (IOException | IllegalStateException error) {
                emitters.remove(emitter);
                emitter.completeWithError(error);
            }
        }
    }
```

### 3.4 프론트엔드 단일 `EventSource` 훅과 엣지 펄스 트리거

- **파일 위치**: [useObservatoryStream.ts](../../frontend/src/api/useObservatoryStream.ts#L31-L70)
- **핵심 포인트**: 앱 루트에서 단 하나의 `EventSource('/api/stream/events')`만 유지한다. `MESSAGE_OBSERVED` 수신 시 `getMessageFlow(event)`로 해당 메시지가 지나간 토폴로지 엣지와 색상 톤(정상/재시도/DLT/보상)을 계산해 `recordEdgePulse()`를 호출하고, 150ms 타이머로 만료된 펄스를 자동 정리한다.

```ts
    subscribe('MESSAGE_OBSERVED', (event) => {
      if (!store.pushEvent(event)) return
      const { edges, tone } = getMessageFlow(event)
      store.recordEdgePulse(edges, { eventId: event.id, timestamp: Date.now(), tone })
    })
    subscribe('LAG_SNAPSHOT', store.setLagSnapshot)
    subscribe('SERVICE_STATUS', store.upsertServiceStatus)
    subscribe('DLT_RECORDED', store.recordDlt)
    subscribe('ANOMALY_DETECTED', store.pushAnomaly)

    const timer = window.setInterval(() => store.pruneEdgePulses(Date.now()), 150)
```

### 3.5 React Flow Live Topology 캔버스 (`TopologyCanvas.tsx`)

- **파일 위치**: [TopologyCanvas.tsx](../../frontend/src/components/TopologyCanvas.tsx#L20-L90)
- **핵심 포인트**: 8개 노드(`Order Service`, `order.events`, `Payment Service`, `Inventory Service`, `payment.events`, `inventory.events`, `Retry & DLT Topics`, `Observatory`)에 Zustand 셀렉터를 노드 단위로 구독시켜 불필요한 전체 리렌더링을 최소화하면서 실시간 `UP/DOWN`, `RUNNING/PAUSED`, `Lag`, 메시지 카운터를 표시한다.

### 3.6 Phase 2 확장: Trace API, Lag Monitor(Hot Partition 감지), 4-Schema DB Inspector

- **파일 위치**:
  - [ObservatoryQueryController.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/ObservatoryQueryController.java#L60-L88) (`GET /api/traces/{traceIdOrOrderId}`, `GET /api/anomalies`)
  - [LagMonitorPage.tsx](../../frontend/src/pages/LagMonitorPage.tsx#L65-L90) (파티션별 LEO/Committed Offset 게이지, 단일 파티션 LEO 비중 70% 이상 시 **Hot Partition 경고**, Recharts 60-sample Lag/TPS 차트, Pause/Resume 버튼)
  - [TracePage.tsx](../../frontend/src/pages/TracePage.tsx#L24-L82) (`+ms` 경과 시간 워터폴, 4개 스키마 DB 상태 테이블, 중복 결제 강조, 재고 가용량 바, Anomaly 클릭 점프)
- **핵심 포인트**:
  - `GET /api/traces/{traceIdOrOrderId}`는 `traceId`나 `orderId` 어느 쪽으로 검색해도 `observed_events`와 `anomalies`를 시간순(`ASC`)으로 묶어 반환한다.
  - `LagMonitorPage`는 `endOffset / total >= 0.7` 조건으로 Hot Partition 편중을 자동 감지해 황색 경고 배지를 띄운다.

```ts
// LagMonitorPage.tsx — 단일 파티션에 LEO 70% 이상 집중 시 Hot Partition 경고
const hot = sorted.length > 1 && total > 0 && endOffset / total >= 0.7
```

### 3.7 Phase 4 확장: 9대 원클릭 시나리오 오케스트레이터 & Chaos Lab Studio

- **파일 위치**:
  - [ScenarioOrchestrator.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/ScenarioOrchestrator.java#L39-L124) (`POST /api/scenarios/{scenarioId}/apply` — 9개 시나리오 `PROBLEM` / `SOLUTION` 원클릭 오케스트레이션)
  - [ScenarioController.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/ScenarioController.java#L11-L31) (`GET /api/scenarios`, `POST /api/scenarios/{scenarioId}/apply`)
  - [ChaosLabPage.tsx](../../frontend/src/pages/ChaosLabPage.tsx#L11-L90), [LabPublisher.tsx](../../frontend/src/components/LabPublisher.tsx), [LabServiceControls.tsx](../../frontend/src/components/LabServiceControls.tsx), [LabScenarios.tsx](../../frontend/src/components/LabScenarios.tsx)
- **핵심 포인트**:
  - `ScenarioOrchestrator.apply()`는 매 시나리오 실행 전 3개 서비스의 Chaos 설정을 기본값으로 초기화하고 일시중지된 컨슈머를 자동 재개한 뒤, 해당 시나리오의 `PROBLEM` 또는 `SOLUTION` 설정과 Auto-Trigger 트래픽(단건·Burst·Create+Cancel·Poison Pill)을 일괄 적용한다.
  - `ChaosLabPage.tsx`는 REST 스냅샷(`/api/chaos/state`)과 SSE `SERVICE_STATUS` 업데이트를 타입 가드로 안전하게 병합(`mergeServiceStatuses`)해 여러 탭에서 바꾼 설정이 실시간으로 동기화된다.

---

## 4. 직접 따라하기 (Hands-on Check)

1. 인프라(`docker compose -f infra/docker-compose.yml up -d`) 기동 후 3개 서비스(`order-service`, `payment-service`, `observatory-service`)와 `frontend`(`npm run dev`)를 실행한다.
2. `http://localhost:5173` 접속 시 상단 바의 SSE 상태가 `Live`로 전환되고, `Order Service`, `Payment Service`, `Observatory` 노드가 `UP`으로 표시되는지 확인한다.
3. 상단 Quick Action Bar에서 **단건 주문 발행** 또는 **20건 Burst 발행**을 클릭하면 `Order Service → order.events → Payment Service → payment.events → Observatory` 엣지를 따라 에메랄드 파티클이 이동하고 하단 이벤트 피드에 실시간 적재된다.
4. 이벤트 피드의 행을 클릭해 우측 드로어에서 Kafka `Headers`(`X-Event-Id`, `X-Trace-Id`, `X-Producer-Service`)와 원문 JSON Payload를 확인한다.

---

## 5. 핵심 설정값 치트시트

| 항목 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| Wire-Tap Deserializer | `StringDeserializer` | Poison Pill(깨진 JSON) 수신 시에도 관제 서버가 멈추지 않도록 보호 |
| `AdminClient` 타임아웃 | `DEFAULT_API_TIMEOUT_MS = 3000` | 브로커 일시 장애 시 폴링 스레드가 장시간 블로킹되지 않도록 제한 |
| SSE 타임아웃 | `new SseEmitter(0L)` | 서버 측 강제 타임아웃 없이 장시간 스트리밍 유지 + 끊김 시 브라우저 자동 재연결 |
| Zustand 이벤트 버퍼 | `500건` 상한 | 대량 Burst 발행 시 브라우저 DOM/메모리 폭증 방지 |
