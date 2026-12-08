# Ch 06. Consumer Lag · Rebalance Storm · Pause/Resume 백프레셔 & 3-Broker HA

> **대상 Phase**: Phase 4~5 전체 완료 (Lag/Rebalance/Pause/Resume + 3-Broker KRaft HA & ISR 검증)  
> **학습 목표**: 현업 Kafka 운영에서 가장 빈번한 장애 신호인 **Consumer Lag 급증**, 느린 처리로 인한 **`max.poll.interval.ms` 초과 Rebalance Storm**, 이를 완화하는 **`CooperativeStickyAssignor`와 동적 `Pause`/`Resume` 백프레셔 제어**를 실제 코드와 Chaos Lab 시나리오로 이해한다.

---

## 1. 실무 배경: 왜 Consumer Lag와 Rebalance Storm이 위험한가?

1. **Consumer Lag의 정확한 의미**
   - `Lag = Log End Offset (LEO) - Group Committed Offset`
   - Producer가 적재한 최신 오프셋(LEO)을 Consumer Group이 얼마나 따라가지 못하고 있는지 나타내는 지표다.
   - Lag가 일시적으로 생겼다가 빠르게 0으로 회복되면 정상이지만, 지속적으로 우상향하면 컨슈머 처리 속도 부족·DB 병목·파티션 편중(Hot Partition)·컨슈머 정지 중 하나가 원인이다.
2. **느린 컨슈머 → `max.poll.interval.ms` 초과 → Rebalance Storm**
   - Kafka 컨슈머는 `poll()`로 가져온 배치(`max.poll.records`)를 모두 처리하고 다음 `poll()`을 호출할 때까지 걸리는 시간이 `max.poll.interval.ms`를 넘기면, 브로커의 Group Coordinator가 해당 컨슈머를 **죽은 멤버로 간주해 강제 퇴출(Leave Group)하고 리밸런싱**을 일으킨다.
   - 방금 처리 중이던 메시지는 커밋에 실패(`CommitFailedException`)하고 다른 멤버에게 재할당되어 **중복 소비**가 연쇄 발생한다.
   - **해결**: `max.poll.records`를 보수적으로 줄이고(`20` 또는 재시도 리스너는 `1`), 파티션 할당 전략을 **`CooperativeStickyAssignor`**로 설정해 리밸런싱 시 전체 파티션을 멈추는 Stop-the-World를 제거한다.
3. **운영 백프레셔: `KafkaListenerEndpointRegistry` 기반 동적 Pause / Resume**
   - 다운스트림 결제사/DB 장애 시 컨슈머 앱을 아예 죽이면 불필요한 리밸런싱이 발생한다.
   - 대신 Spring Kafka의 `MessageListenerContainer.pause()`를 호출하면 **브로커와의 하트비트와 파티션 소유권은 그대로 유지한 채 메시지 `poll()` 소비만 안전하게 일시중지**하고, 복구 시 `resume()`으로 리밸런싱 없이 즉시 재개할 수 있다.

---

## 2. 동작 흐름 다이어그램 (Mermaid)

### 2.1 Slow Consumer → Rebalance Storm vs Pause/Resume 백프레셔

```mermaid
sequenceDiagram
    participant K as Kafka Broker (Group Coordinator)
    participant P as payment-service (payment-group)
    participant OBS as observatory-service (LagPoller & AnomalyDetector)

    rect rgba(244, 63, 94, 0.14)
        Note over K,OBS: 장애 상황: Slow Consumer (artificialDelayMs 급증 + Burst)
        K->>P: poll() 배치 전달
        Note over P: 처리 지연 > max.poll.interval.ms (15s)
        K->>K: 멤버 무응답 판정 -> 강제 Rebalance (PREPARING_REBALANCE)
        P--xK: CommitFailedException (오프셋 커밋 실패 -> 중복 재소비)
        OBS->>K: AdminClient Lag 조회 (totalLag >= 15)
        OBS-->>OBS: CONSUMER_LAG_SPIKE Anomaly 발령
    end

    rect rgba(16, 185, 129, 0.14)
        Note over K,OBS: 실무 제어: Pause / Resume (리밸런싱 없는 안전한 백프레셔)
        OBS->>P: POST /internal/consumers/pause
        P->>K: Heartbeat 유지 + 파티션 pause() (소유권 유지, 소비만 중지)
        Note over OBS: payment-group Lag만 증가, inventory-group은 정상 전진
        OBS->>P: POST /internal/consumers/resume
        P->>K: 파티션 resume() -> 리밸런싱 없이 밀린 오프셋 즉시 소화
    end
```

### 2.2 RangeAssignor(Eager) vs CooperativeStickyAssignor(Incremental)

```mermaid
flowchart LR
    subgraph EAGER["기존 Eager Rebalance (RangeAssignor)"]
        E1["모든 컨슈머 파티션 전부 회수 (Stop-the-World)"] --> E2["전체 소비 일시 정지 및 Lag 급증"] --> E3["전체 파티션 재할당"]
    end

    subgraph COOP["실무 Incremental Rebalance (CooperativeStickyAssignor)"]
        C1["이동이 필요한 파티션만 선별 회수"] --> C2["나머지 파티션은 무중단 소비 유지"] --> C3["해당 파티션만 점진 재할당"]
    end
```

---

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)

### 3.1 `KafkaListenerEndpointRegistry` 기반 동적 Pause / Resume (`PaymentInternalController`)

- **파일 위치**:
  - [PaymentInternalController.java](../../backend/payment-service/src/main/java/com/study/messageconnect/payment/PaymentInternalController.java#L23-L76)
  - [OrderInternalController.java](../../backend/order-service/src/main/java/com/study/messageconnect/order/OrderInternalController.java#L52-L70)
  - [InventoryInternalController.java](../../backend/inventory-service/src/main/java/com/study/messageconnect/inventory/InventoryInternalController.java)
- **핵심 포인트**: `payment-service`는 메인 리스너뿐 아니라 `retry-1`, `retry-2` 리스너까지 3개 컨테이너를 한 번에 `pause()`/`resume()` 하여 일시중지 중 재시도 토픽에서 결제가 튀어나오는 누수를 막는다.

```java
    private static final List<String> LISTENER_IDS = List.of(OrderEventsPaymentListener.LISTENER_ID,
            OrderEventsPaymentListener.RETRY_1_LISTENER_ID, OrderEventsPaymentListener.RETRY_2_LISTENER_ID);

    @PostMapping("/consumers/pause")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void pause() {
        listeners().forEach(MessageListenerContainer::pause);
    }

    @PostMapping("/consumers/resume")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void resume() {
        listeners().forEach(MessageListenerContainer::resume);
    }
```

### 3.2 `AdminClient` 기반 1초 주기 Lag 및 리밸런싱 상태 수집 (`KafkaLagPoller`)

- **파일 위치**: [KafkaLagPoller.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/KafkaLagPoller.java#L59-L90)
- **핵심 포인트**: 토픽별 파티션 `OffsetSpec.latest()`(LEO)와 컨슈머 그룹별 `Committed Offset`, `ConsumerGroupState`(`STABLE`, `PREPARING_REBALANCE`, `COMPLETING_REBALANCE`), 멤버별 할당 파티션 목록을 1초마다 집계해 SSE `LAG_SNAPSHOT`으로 푸시한다.

### 3.3 `CONSUMER_LAG_SPIKE` 자동 탐지 및 히스테리시스 재무장 (`AnomalyDetector`)

- **파일 위치**: [AnomalyDetector.java](../../backend/observatory-service/src/main/java/com/study/messageconnect/observatory/AnomalyDetector.java#L46-L58)
- **핵심 포인트**: `totalLag >= 15`일 때 `CONSUMER_LAG_SPIKE` 경보를 1회 발령하고, Lag가 `5` 미만으로 충분히 해소되었을 때만 재무장(`reported.remove(detection)`)해 경보 폭탄(Alert Flapping)을 방지한다.

```java
            var detection = new Detection(AnomalyType.CONSUMER_LAG_SPIKE, group.groupId());
            if (group.totalLag() < 5) {
                reported.remove(detection);
            } else if (group.totalLag() >= 15) {
                report(detection, AnomalySeverity.MEDIUM, null, null, service, "Consumer lag spike",
                        Map.of("groupId", group.groupId(), "totalLag", group.totalLag()), now);
            }
```

---

## 4. 문제 모드 vs 해결 모드 비교 (Chaos Lab 실습)

1. **Slow Consumer & Lag 급증 (`slow-consumer-lag` 시나리오)**
   - **문제 재현**: `Chaos Lab` → `지연된 컨슈머` 카드의 **`1단계: 문제 재현 (PROBLEM)`** 클릭 (`artificialDelayMs=4000` + 25건 Burst 발행) → `Lag Monitor`에서 `payment-group` Lag 급증 곡선과 `CONSUMER_LAG_SPIKE` 경보 확인.
   - **해결 전환**: **`2단계: 해결 적용 (SOLUTION)`** 클릭 (`artificialDelayMs=0` 복구) → Lag가 0으로 빠르게 수렴하는 그래프 확인.
2. **Fan-out 독립 오프셋 & Pause/Resume (`fanout-pause-resume` 시나리오)**
   - **문제 재현**: **`1단계: 문제 재현 (PROBLEM)`** 클릭 (`payment-group` Pause + 10건 Burst) → `Lag Monitor`에서 `payment-group`은 Lag 10, `inventory-group`은 Lag 0인 독립 오프셋 확인.
   - **해결 전환**: **`2단계: 해결 적용 (SOLUTION)`** 클릭 (`payment-group` Resume) → 리밸런싱 없이 밀린 10건이 즉시 처리되며 주문이 `CONFIRMED`로 전이됨을 확인.
3. **3-Broker KRaft HA 클러스터 & ISR 장애 실험 (`replication.factor=3`, `min.insync.replicas=2`)**
   - **실무 원리**:
     - `replication.factor=3`, `min.insync.replicas=2`, Producer `acks=all` 조합은 현업 Kafka 무유실 운영의 골든 스탠다드다.
     - 브로커 1대가 다운되면 남은 ISR 2대로 리더를 자동 선출해 **무중단 쓰기·읽기**가 이어진다.
     - 브로커 2대가 동시에 다운되어 ISR이 `1`로 떨어지면 `min.insync.replicas=2` 미달로 브로커가 쓰기를 거부(`NotEnoughReplicasException`)하여 **단독 복제본에 쓰였다가 유실되는 사고를 원천 차단**한다.
   - **코드 위치**:
     - [docker-compose.yml](../../infra/docker-compose.yml#L22-L32) (`x-kafka-ha-environment`: 3-node KRaft Quorum, `RF=3`, `min.insync.replicas=2`)
     - [order-service/application-ha.yml](../../backend/order-service/src/main/resources/application-ha.yml#L1-L8) (4개 서비스 공통 HA 프로필)
     - [start-ha.ps1](../../scripts/start-ha.ps1#L1-L26) & [run-all.ps1](../../scripts/run-all.ps1#L1-L110)
     - 통합 검증 테스트: [PaymentHaProfileTest.java](../../backend/payment-service/src/test/java/com/study/messageconnect/payment/PaymentHaProfileTest.java), [OrderHaProfileTest.java](../../backend/order-service/src/test/java/com/study/messageconnect/order/OrderHaProfileTest.java), [InventoryHaProfileTest.java](../../backend/inventory-service/src/test/java/com/study/messageconnect/inventory/InventoryHaProfileTest.java)

```mermaid
flowchart LR
    P["Producer (acks=all, idempotence=true)"]

    subgraph OK["브로커 1대 다운 (ISR = 2 >= min.insync.replicas 2)"]
        B1["kafka-ha-1 (Leader)"]
        B2["kafka-ha-2 (DOWN)"]
        B3["kafka-ha-3 (ISR Follower)"]
        B1 <-->|"복제 유지 -> 무중단 ACK"| B3
    end

    subgraph FAIL["브로커 2대 다운 (ISR = 1 < min.insync.replicas 2)"]
        C1["kafka-ha-1 (Solo)"]
        C2["kafka-ha-2 (DOWN)"]
        C3["kafka-ha-3 (DOWN)"]
        C1 -.->|"NotEnoughReplicasException (유실 방어)"| P
    end

    P --> OK
```

   - **실습 순서**:
     ```powershell
     # 1. 3-Broker HA 클러스터 기동
     .\scripts\start-ha.ps1 -Clean
     # 2. HA 프로필로 4개 백엔드 + 프론트엔드 기동
     .\scripts\run-all.ps1 -Profile ha
     # 3. 브로커 1대 중지 -> Frontend에서 주문 발행 시 무중단 처리 확인 (ISR=2)
     docker compose -f infra/docker-compose.yml --profile ha stop kafka-ha-2
     # 4. 브로커 2대 중지 -> Outbox 발행 실패(PENDING 유지)로 데이터 유실 방어 확인 (ISR=1 < 2)
     docker compose -f infra/docker-compose.yml --profile ha stop kafka-ha-3
     # 5. 브로커 복구 -> Outbox 릴레이가 밀린 주문을 자동 재발행해 완전 복구 확인
     docker compose -f infra/docker-compose.yml --profile ha start kafka-ha-2 kafka-ha-3
     ```

---

## 5. 핵심 설정값 치트시트

| 설정 키 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
| `max.poll.records` | `20` (재시도 리스너는 `1`) | 1회 `poll()` 처리 시간이 `max.poll.interval.ms`를 넘지 않도록 배치 크기 제한 |
| `max.poll.interval.ms` | `15000` (실무 기본 300000) | 실험 환경에서 느린 컨슈머 리밸런싱을 빠르게 관측하기 위해 15초로 단축 |
| `partition.assignment.strategy` | `CooperativeStickyAssignor` | 점진적 리밸런싱으로 Stop-the-World 소비 중단 최소화 |
| `MessageListenerContainer.pause()` | 동적 백프레셔 | 하트비트·파티션 소유권 유지한 채 소비만 안전하게 일시중지 |
