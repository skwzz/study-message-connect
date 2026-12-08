# 01. 요구사항 및 실무 학습 시나리오 정의서 (PRD)

## 1. 프로젝트 개요

- **프로젝트명**: `study-message-connect` (Order-to-Fulfillment Kafka Lab & Live Observatory)
- **목표**: 단순한 Kafka 입문 튜토리얼이 아니라, **실무(Field) 마이크로서비스 환경에서 Kafka를 안정적으로 운영하는 수준**의 아키텍처를 직접 구축하고, **현업에서 자주 발생하는 장애·정합성 문제를 의도적으로 재현(Chaos Mode)하고 해결 패턴(Production Guard)으로 전환하며 프론트엔드에서 실시간으로 비교·관측**할 수 있는 학습 플랫폼을 만든다.
- **도메인 시나리오**: **실시간 주문–결제–재고–관제(Order-to-Fulfillment) MSA 파이프라인**
  - 주문 생성(`order-service`) → 결제 처리(`payment-service`) & 재고 예약(`inventory-service`) 병렬 Fan-out → 주문 확정/보상 취소(Saga Choreography) → 전 구간 실시간 수집·관제(`observatory-service`) → 인터랙티브 시각화 대시보드(`frontend`).

```mermaid
flowchart LR
    USER["학습자 / 브라우저"] -->|"1. 주문 발행 또는 Chaos 토글"| UI["Frontend Studio"]
    UI -->|"2. REST 제어"| OBS["observatory-service (BFF)"]
    OBS -->|"3. 주문 명령 / Chaos 적용"| ORD["order-service (Outbox)"]
    ORD -->|"4. order.events 발행"| K["Kafka Broker (Partitions P0-P2)"]
    K -->|"5a. payment-group"| PAY["payment-service (Idempotency / Retry / DLT)"]
    K -->|"5b. inventory-group"| INV["inventory-service (Fan-out / Ordering)"]
    PAY -->|"6a. payment.events"| K
    INV -->|"6b. inventory.events"| K
    K -->|"7. Wire-Tap & AdminClient Lag"| OBS
    OBS -->|"8. SSE 실시간 스트림"| UI
    UI -->|"9. 문제 관측 -> 해결 모드 전환 비교"| USER
```

---

## 2. 로컬 개발 환경 기준

사전 점검을 통해 확인된 로컬 개발 환경을 기준으로 모든 모듈을 구성한다.

| 항목 | 확인된 환경 | 프로젝트 적용 기준 |
|---|---|---|
| OS / Shell | Windows (PowerShell 5.1) | Gradle Wrapper(`gradlew.bat`), Docker Desktop 기준 스크립트 제공 |
| Java | JDK 21 (`21.0.12` LTS) | Java 21 + Spring Boot 3.4.x + Gradle (Kotlin DSL) |
| Node.js | Node `v24.21.0` + `npm` (`pnpm` 미설치) | `npm` 표준 사용 (React + TypeScript + Vite) |
| Container | Docker Desktop `29.8.0` | Docker Compose v2 (`docker compose`) |
| Coding Agent | `codex-cli 0.173.0` | 자식 에이전트가 `codex`를 호출하여 구현 수행 (`AGENTS.md` 참조) |

---

## 3. 실무 Kafka 학습 범위 및 현업 장애–해결 매트릭스

이 프로젝트는 아래 **10가지 실무 핵심 주제와 현업 문제 상황**을 모두 코드와 UI에서 직접 실험·검증할 수 있어야 한다.

| # | 실무 주제 | 현업에서 자주 유발되는 문제 | 문제 재현 방법 (Chaos Mode) | 실무 해결 패턴 (Production Mode) | 프론트엔드 관측 포인트 |
|---|---|---|---|---|---|
| 1 | **Dual-Write 정합성** | DB 저장은 커밋됐는데 Kafka 발행이 실패(또는 반대)해 서비스 간 데이터 불일치 발생 | `Outbox OFF` + `Publish Fail Inject ON`으로 주문 생성 | **Transactional Outbox Pattern** (`outbox_events` 동일 트랜잭션 저장 + Relay 발행 + `FOR UPDATE SKIP LOCKED`) | DB에는 주문이 존재하나 Kafka/결제/재고로 전파되지 않은 **Orphan Anomaly** 경보 vs Outbox 복구 후 정상 전파 |
| 2 | **중복 전달 & 멱등성** | 네트워크 타임아웃, 리밸런싱, 재시도로 동일 메시지가 2회 이상 소비되어 **이중 결제** 발생 | `Idempotency OFF` + `Duplicate Inject ON` | **Consumer Idempotency** (`processed_events` 테이블 `event_id` 유니크 제약 + 멱등 처리) | Payment Ledger에 동일 주문 중복 결제 행(적색 경고) vs Idempotency ON 시 중복 스킵 카운트 증가 |
| 3 | **메시지 순서 보장 & 깨짐** | 키 미지정(`null`), 파티션 수 변경, 또는 Non-blocking Retry로 인해 `CANCELLED`가 `CREATED`보다 먼저 처리됨 | Key 전략을 `NULL`(Round-Robin)로 설정 후 `생성→취소` 연속 발행 | `orderId`를 Partition Key로 고정하여 단일 파티션 내 순서 보장 + 상태 버전/순서 검증 | Trace Waterfall 및 Inventory 상태에 **Ordering Violation Anomaly** 표시 vs Key 고정 시 동일 파티션 순차 처리 |
| 4 | **Hot Partition (파티션 편중)** | 특정 Key로 트래픽이 몰려 단일 파티션만 Lag가 폭증하고 나머지 컨슈머는 유휴 상태 | 대량 발행 시 Key 전략을 `FIXED_KEY`로 설정하여 100건 Burst 발행 | 분산 가능한 Key 설계(`orderId` 또는 Composite Key) 및 파티션 분배 확인 | 토픽 파티션 바에서 `P0`만 급증하고 `P1/P2`는 0인 편중 그래프 시각화 |
| 5 | **Poison Pill (역직렬화/치명적 오류)** | 잘못된 JSON/스키마 메시지가 들어오면 컨슈머가 무한 재시도하며 파티션 전체가 멈춤 | `Inject Poison Pill` 버튼으로 깨진 JSON / 미지원 스키마 발행 | **`ErrorHandlingDeserializer`** + 즉시 DLT 격리 (Deserialization 에러는 재시도 금지) | 파티션 블로킹 없이 즉시 DLT로 라우팅되며 정상 후속 메시지가 계속 처리됨을 확인 |
| 6 | **Blocking vs Non-blocking Retry & DLT** | 일시적 장애 시 동기 재시도(Blocking)를 길게 잡으면 정상 메시지까지 지연(Head-of-Line Blocking) | `Payment Failure Rate` 설정 + `Blocking Retry` vs `Non-blocking Retry` 전환 | **Non-blocking Retry Topics** (`retry-1` → `retry-2` 지수 백오프) → 최종 실패 시 **DLT 격리** + **UI Replay** | Blocking 모드 시 파티션 정체 및 Lag 급증 vs Non-blocking 모드 시 메인 토픽 흐름 유지 및 DLT 콘솔에서 수정·재처리 |
| 7 | **Consumer Lag & Rebalance Storm** | 느린 컨슈머가 `max.poll.interval.ms`를 초과하면 브로커가 장애로 판단해 무한 리밸런싱·중복 소비 유발 | `Consumer Delay (ms)`를 `max.poll.interval.ms` 초과 값으로 설정 + Burst 발행 | `max.poll.records` 축소, `max.poll.interval.ms` 튜닝, **CooperativeStickyAssignor**, 백프레셔용 Pause/Resume | Lag 차트 급증, Consumer Group 상태 `REBALANCING` 전환, 파티션 재할당 이력 실시간 확인 |
| 8 | **Fan-out & 독립 오프셋 관리** | 하나의 이벤트를 여러 도메인 서비스가 각자 속도로 소비해야 하며, 한 서비스 장애가 다른 서비스에 영향 주면 안 됨 | `payment-group`만 일시중지(Pause) 상태에서 주문 발행 | 독립 Consumer Group(`payment-group`, `inventory-group`, `observatory-tap-group`) 및 **Manual Ack (`MANUAL_IMMEDIATE`)** | Payment만 Lag가 쌓이는 동안 Inventory는 정상 오프셋 전진, Resume 시 미처리분만 정확히 따라잡음 |
| 9 | **Saga 보상 트랜잭션** | 결제 실패 또는 재고 부족 시 이미 진행된 타 서비스 상태를 되돌려야 함 | `Force Payment Fail` 또는 `Out-of-Stock` 상품으로 주문 발행 | Event Choreography 기반 보상 이벤트(`ORDER_CANCELLED` → 재고 예약 해제) | Trace Timeline에서 `CREATED → STOCK_RESERVED → PAYMENT_FAILED → ORDER_CANCELLED → STOCK_RELEASED` 전 구간 추적 |
| 10 | **고가용성 (HA) & 브로커 장애** | 단일 브로커 또는 `acks=1` 환경에서 브로커 장애 시 메시지 유실 발생 | 3-Broker KRaft 클러스터 프로필에서 브로커 1대 중지(`docker compose stop kafka-2`) | `replication.factor=3`, `min.insync.replicas=2`, Producer `acks=all`, `enable.idempotence=true` | 브로커 1대 다운 시에도 리더 선출 후 무중단 처리 확인; 2대 다운 시 `NotEnoughReplicas` 방어 동작 확인 |

---

## 4. 기능 요구사항 (Functional Requirements)

### 4.1 백엔드 기능 요구사항

1. **주문 발행 및 Outbox (`order-service`)**
   - 단건 주문 생성, 주문 취소, 대량(Burst) 주문 발행 API 제공.
   - 발행 시 파티션 Key 전략 선택 가능: `ORDER_ID`(기본), `CUSTOMER_ID`, `FIXED_KEY`(편중 실험), `NULL`(순서 깨짐 실험).
   - `Outbox Mode` (기본 ON)와 `Direct Dual-Write Mode` (실험용 OFF) 실시간 토글 지원.
   - Outbox 테이블 상태(`PENDING`, `PUBLISHED`, `FAILED`) 조회 및 수동 릴레이 트리거 지원.
   - 결제/재고 결과 이벤트를 구독해 주문 상태를 최종 확정(`CONFIRMED`)하거나 보상 취소(`CANCELLED`)로 전이.

2. **결제 처리 및 장애 복원력 (`payment-service`)**
   - `order.events`를 `payment-group`으로 소비, 결제 승인/거절 처리 후 `payment.events` 발행.
   - `processed_events` 기반 멱등성 검사 (ON/OFF 토글 가능).
   - `ErrorHandlingDeserializer` 적용 및 Blocking / Non-blocking Retry 전략 선택 가능.
   - 실패율(0~100%), 인위적 처리 지연(0~15,000ms), 강제 결제 거절 등 Chaos 설정 API 제공.
   - `KafkaListenerEndpointRegistry` 기반 컨슈머 동적 `Pause` / `Resume` 지원.

3. **재고 처리 및 순서 검증 (`inventory-service`)**
   - `order.events`를 `inventory-group`으로 독립 소비 (Fan-out).
   - `ORDER_CREATED` 시 재고 예약, `ORDER_CANCELLED` 시 재고 복구(보상).
   - 존재하지 않거나 생성 전 취소 이벤트가 먼저 도착할 경우 **Ordering Violation** 기록 및 경고 이벤트 발행.
   - 멀티 스레드 컨슈머(`concurrency=3`) 및 추가 인스턴스 기동 시 파티션 리밸런싱 지원.
   - 컨슈머 동적 `Pause` / `Resume` 및 지연 주입 지원.

4. **실시간 관제·BFF·DLQ 콘솔 (`observatory-service`)**
   - 모든 도메인/Retry/DLT 토픽을 Wire-Tap(`observatory-tap-group`)하여 실시간 이벤트 스트림 수집 및 영속화.
   - Kafka `AdminClient`를 주기적(1초)으로 폴링해 토픽별 파티션 LEO, 컨슈머 그룹별 Committed Offset, Lag, 컨슈머 멤버 및 할당 파티션 스냅샷 생성.
   - SSE(`/api/stream/events`)를 통해 프론트엔드에 메시지 흐름, Lag 스냅샷, 컨슈머 상태, DLT 알림, 이상 징후(Anomaly)를 실시간 푸시.
   - `traceId` / `orderId` 기준 End-to-End 이벤트 타임라인 조회 API.
   - 각 서비스 DB 상태(주문, Outbox, 결제 원장, 멱등성 키, 재고) 통합 조회 API.
   - DLT 메시지 목록 조회, 상세 원인(스택/헤더/원본 오프셋) 조회, JSON 수정 후 단건/일괄 **Replay(재발행)** API.
   - Poison Pill 직접 발행(Raw byte/잘못된 JSON) 및 중복 메시지 강제 주입 API.
   - 원클릭 **실무 시나리오 프리셋(Guided Scenarios)** 적용 및 실험 환경 초기화(Reset) API.

### 4.2 프론트엔드 시각화 및 조작 요구사항 (`frontend`)

프론트엔드는 **단순 로그 뷰어가 아니라, Kafka 내부 흐름을 직관적으로 보고 직접 만져볼 수 있는 관제 스튜디오**로 구성한다.

1. **화면 1: Live Topology & Message Flow Canvas (메인 관제)**
   - `Order Service (Outbox)` → `Kafka Broker & Partitions (P0/P1/P2)` → `Payment Group / Inventory Group` → `Retry Topics / DLT` 노드를 인터랙티브 그래프로 표시.
   - 메시지가 발행·소비될 때마다 엣지를 따라 **실시간 애니메이션 파티클(색상: 정상/재시도/DLT/보상/이상)** 이동.
   - 각 노드에 실시간 처리량(msg/s), 현재 Lag, 컨슈머 상태 배지(`ACTIVE` / `PAUSED` / `LAGGING` / `ERROR`), 활성 Chaos 표시.
   - 상단 Quick Action Bar: 단건 주문 발행, 20건 Burst 발행, Poison Pill 발사, 전체 리셋 버튼.

2. **화면 2: Publisher & Chaos Lab (메시지 발행 & 장애 실험실)**
   - **커스텀 발행 폼**: 상품/수량/고객/키 전략(`ORDER_ID`, `FIXED_KEY`, `NULL`), 단건/Burst 건수, `생성→취소` 연속 발사 버튼, Raw JSON / Poison Pill 발사기.
   - **서비스별 Chaos Control Panel**:
     - `order-service`: Outbox ON/OFF, Dual-Write 발행 실패 주입, 중복 발행(2x) 주입.
     - `payment-service`: 멱등성 ON/OFF, 실패율 슬라이더(%), 처리 지연 슬라이더(ms), Retry 모드(`NON_BLOCKING` / `BLOCKING`), 컨슈머 `Pause` / `Resume`.
     - `inventory-service`: 재고 부족 시뮬레이션, 처리 지연(ms), 컨슈머 `Pause` / `Resume`.
   - **원클릭 실무 시나리오 가이드 카드 (Guided Field Labs)**:
     - 위 섹션 3의 10가지 실무 시나리오 중 주요 7개를 카드 형태로 제공.
     - 각 카드에는 `[1단계: 문제 환경 세팅 & 발사]` → `[관측 체크리스트]` → `[2단계: 실무 해결 패턴 적용 & 재검증]` 버튼과 원리 설명 제공.

3. **화면 3: Partition, Offset & Lag Monitor (파티션·오프셋·Lag 모니터)**
   - 토픽별 파티션(`P0`, `P1`, `P2`)의 **Log End Offset(LEO)**과 각 Consumer Group의 **Committed Offset / Lag**를 가로 게이지 바로 실시간 시각화 (Hot Partition 편중 및 Pause 시 Lag 증가 즉시 인지).
   - Recharts 기반 실시간 시계열 차트: 초당 처리량(TPS) & Consumer Group별 총 Lag 추이.
   - **Consumer Group & Rebalance Inspector**: 그룹별 멤버 ID, 호스트, 소유 파티션 목록, 그룹 상태(`STABLE` / `PREPARING_REBALANCE` / `COMPLETING_REBALANCE`), 최근 리밸런싱 이벤트 타임라인.

4. **화면 4: Trace Waterfall & DB State Inspector (추적 및 정합성 검증)**
   - `orderId` 또는 `traceId` 클릭 시 해당 주문이 거친 **Outbox → Producer → Broker(Topic/Partition/Offset) → Consumer → Retry/DLT → Saga Compensation** 전 과정을 시간순 워터폴로 표시.
   - 하단/우측 탭에서 각 서비스의 실제 DB 상태(Orders, Outbox Events, Payments + Processed Events, Inventory)를 동시에 비교.
   - **Anomaly Detector 배너**: 이중 결제, 순서 역전, Outbox 미발행(Orphan), Lag 임계치 초과 발생 시 원인과 해당 `traceId`로 바로 이동.

5. **화면 5: DLT Inspector & Replay Console (장애 메시지 격리 및 재처리)**
   - DLT에 적재된 메시지 목록(원본 토픽, 파티션, 오프셋, 예외 클래스, 오류 사유, 재시도 횟수, 발생 시각, Replay 여부).
   - 메시지 클릭 시 원본 헤더·페이로드 JSON 뷰어/에디터 표시.
   - **단건 수정 후 Replay** 및 **선택 일괄 Replay** 실행 기능과 Replay 이력 추적.

---

## 5. 비기능 요구사항 (Non-Functional Requirements)

1. **로컬 원커맨드 인프라 기동**: `docker compose up -d`만으로 Kafka(KRaft) + PostgreSQL + Kafka UI가 즉시 기동되어야 하며, `docker compose --profile ha up -d`로 3-Broker HA 클러스터 전환이 가능해야 한다.
2. **서비스 간 독립성**: 각 백엔드 서비스는 독립 실행 가능한 Spring Boot 앱이며, PostgreSQL 내 별도 스키마(`order_svc`, `payment_svc`, `inventory_svc`, `observatory_svc`)를 사용해 논리적 DB 격리를 유지한다.
3. **실시간성**: 이벤트 발행 후 프론트엔드 토폴로지/피드 반영까지 500ms 이내(SSE 스트리밍), Lag 스냅샷 갱신 주기 1초.
4. **재현 가능성 및 초기화**: 언제든 `Reset Lab` 버튼으로 DB 데이터·Chaos 설정·메모리 지표를 깨끗이 초기화하고 다른 시나리오를 반복 학습할 수 있어야 한다.
5. **테스트 가능성**: 핵심 Kafka 패턴(Outbox, 멱등성, Poison Pill DLT, Non-blocking Retry, 순서 검증)은 자동화된 단위/통합 테스트로 검증 가능해야 한다.
