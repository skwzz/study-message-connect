# 04. 단계별 구현 로드맵 및 Codex 작업 분할서

모든 코드 구현은 **자식 에이전트가 `codex` CLI를 호출하여 수행**한다. 각 Phase는 독립적으로 빌드·실행·검증 가능한 수직 슬라이스(Vertical Slice)로 설계되었으며, 각 Task는 단일 Codex 세션이 명확한 입력과 완료 조건(Definition of Done)을 가지고 완수할 수 있는 크기로 분할한다. 또한 각 Phase 종료 시 메인 에이전트는 구현된 코드 위치·핵심 코드 조각·Mermaid 다이어그램을 포함한 학습 정리 문서(`docs/study/*.md`)를 갱신한다.

```mermaid
flowchart LR
    P0["Phase 0: Infra & Monorepo"] --> P1["Phase 1: MVP Vertical Slice"]
    P1 --> P2["Phase 2: Fan-out, Saga & Lag/Trace UI"]
    P1 --> P3["Phase 3: Retry, Poison Pill & DLT Replay"]
    P2 --> P4["Phase 4: Chaos Lab & Guided Scenarios"]
    P3 --> P4
    P4 --> P5["Phase 5: 3-Broker HA & E2E Verification"]
```

---

## Phase 0: 인프라 & 모노레포 부트스트랩

**목표**: Docker 기반 Kafka(KRaft) + PostgreSQL + Kafka UI 기동 및 Gradle 멀티 모듈 / React+Vite 스캐폴딩 완료.

- **Task 0.1 — Docker Compose 인프라 구성 (`infra/`)**
  - `infra/docker-compose.yml` 작성: 기본 1-Broker KRaft(`kafka-1`), `--profile ha` 3-Broker KRaft(`kafka-1`, `kafka-2`, `kafka-3`), `postgres:16-alpine`, `kafbat/kafka-ui`.
  - `infra/postgres/init-schemas.sql` 작성: `order_svc`, `payment_svc`, `inventory_svc`, `observatory_svc` 4개 스키마 생성.
  - **검증**: `docker compose -f infra/docker-compose.yml config` 통과 및 기동 후 브로커/DB 헬스 체크.

- **Task 0.2 — Gradle 멀티 모듈 & `common-events` 구축 (`backend/`)**
  - Gradle Kotlin DSL 루트 설정(`settings.gradle.kts`, `build.gradle.kts`, Gradle Wrapper) 및 5개 서브모듈 스켈레톤 생성.
  - `common-events` 구현: `TopicNames`, `KafkaHeaderNames`, `EventEnvelope<T>`, 모든 도메인 Payload Record, `KeyStrategy`, `RetryMode`, 각 서비스 `ChaosConfig` DTO.
  - **검증**: `backend/gradlew.bat :common-events:test :common-events:build` 성공.

- **Task 0.3 — Frontend 스캐폴딩 (`frontend/`)**
  - React 19 + TypeScript + Vite + Tailwind CSS 4 + `@xyflow/react` + `recharts` + `zustand` + `@tanstack/react-query` + `lucide-react` 설치 및 기본 앱 쉘(사이드바 내비게이션 5개 탭, `/api` 프록시 설정) 구축.
  - **검증**: `npm run build` 성공.
- **Phase 0 학습 정리 산출물**: `docs/study/01-infra-and-envelope.md` 작성 (KRaft 구성, 스키마 격리, `EventEnvelope`/토픽/헤더 코드 위치 및 코드 조각).

---

## Phase 1: MVP 수직 슬라이스 (End-to-End 실시간 흐름 확인)

**목표**: 프론트엔드에서 주문 1건을 발행하면 `order-service (Outbox)` → `Kafka (order.events)` → `payment-service` → `observatory-service (SSE)` → **프론트엔드 Live Topology 애니메이션**까지 한 번에 흐르는 MVP 완성.

- **Task 1.1 — `order-service` 기본 구현 (Outbox + Producer)**
  - Flyway 마이그레이션(`orders`, `outbox_events`), 주문 생성/취소/Burst API, Transactional Outbox 저장 및 `OutboxRelayScheduler`(`FOR UPDATE SKIP LOCKED`), 실무 Producer 설정(`acks=all`, `enable-idempotence=true`, `lz4`), Key 전략(`ORDER_ID`, `CUSTOMER_ID`, `FIXED_KEY`, `NULL`).
  - **검증**: `:order-service:test` 통과 및 주문 생성 시 `outbox_events` → `order.events` 발행 확인.

- **Task 1.2 — `payment-service` 기본 구현 (Manual Ack + Idempotency 기초)**
  - Flyway 마이그레이션(`payments`, `processed_events`), `order.events` 컨슈머(`payment-group`, `MANUAL_IMMEDIATE`, `ErrorHandlingDeserializer`), 결제 처리 및 `payment.events` 발행.
  - **검증**: `:payment-service:test` 통과.

- **Task 1.3 — `observatory-service` 기본 구현 (Wire-Tap + AdminClient Lag + SSE + BFF)**
  - Flyway 마이그레이션(`observed_events`, `dlt_records`, `anomalies`).
  - `observatory-tap-group` Wire-Tap 컨슈머, 1초 주기 Kafka `AdminClient` 파티션 LEO / Consumer Group Lag / 멤버-파티션 할당 폴러, `SseEmitter` 브로드캐스터(`/api/stream/events`), 주문/상태/Lag REST BFF 엔드포인트.
  - **검증**: `:observatory-service:test` 통과 및 SSE 스트림 이벤트 수신 확인.

- **Task 1.4 — Frontend MVP (Live Topology Canvas & Quick Publish)**
  - SSE 훅 + Zustand 실시간 스토어.
  - `TopologyPage`: React Flow 노드-엣지 그래프, 메시지 관측 시 엣지 파티클 애니메이션, 실시간 이벤트 피드, 상단 Quick Action Bar(단건/Burst 발행).
  - **검증**: `npm run build` 및 로컬 풀스택 기동 후 브라우저에서 주문 발행 → 실시간 애니메이션 확인.
- **Phase 1 학습 정리 산출물**: `docs/study/02-outbox-and-producer.md`, `docs/study/03-consumer-ack-and-idempotency.md`(기초), `docs/study/07-observatory-sse-and-frontend.md`(MVP) 작성.

---

## Phase 2: Multi-Consumer Fan-out, Saga 보상 & 관측 대시보드

**목표**: 동일 토픽 다중 컨슈머 그룹 Fan-out, Saga 확정/보상 흐름, 파티션/오프셋/Lag 시각화, Trace Waterfall & DB 상태 비교 구현.

- **Task 2.1 — `inventory-service` 구현 & `order-service` Saga 리스너 완성**
  - `inventory-service`: Flyway(`inventory_items` 시드 포함, `inventory_reservations`, `processed_events`), `inventory-group` 독립 소비, 재고 예약/품절 거절/보상 해제(`ORDER_CANCELLED`), 순서 역전 감지 시 `lab.anomalies` 발행.
  - `order-service`: `order-saga-group`으로 `payment.events` & `inventory.events` 소비 → 양측 성공 시 `ORDER_CONFIRMED`, 한쪽 실패 시 `ORDER_CANCELLED` 보상 이벤트 발행.
  - **검증**: 정상 주문 확정 및 품절/결제 실패 시 Saga 보상 통합 테스트 통과.

- **Task 2.2 — Frontend Lag Monitor & Trace/DB State Inspector**
  - `LagMonitorPage`: 토픽별 파티션(`P0/P1/P2`) LEO vs Group Offset 가로 게이지 바, Recharts TPS/Lag 시계열 차트, Consumer Group 멤버·파티션 소유 현황 테이블.
  - `TracePage`: `traceId`/`orderId` 검색 및 시간순 워터폴 타임라인 + 4개 서비스 DB 상태 실시간 비교 패널 + Anomaly 배너.
  - **검증**: `npm run build` 및 Fan-out / Saga 보상 흐름 UI 검증.
- **Phase 2 학습 정리 산출물**: `docs/study/04-fanout-ordering-and-saga.md` 작성 및 `docs/study/07-observatory-sse-and-frontend.md` 갱신.

---

## Phase 3: 장애 복원력 (Poison Pill, Non-blocking Retry, Idempotency & DLT Replay)

**목표**: 실무에서 가장 중요한 오류 격리, 멱등성, 재시도 전략 비교, DLT 검사 및 재처리 완성.

- **Task 3.1 — `payment-service` Retry/DLT/Poison Pill/Idempotency 고도화**
  - `ErrorHandlingDeserializer` + `DeserializationException` 즉시 DLT 라우팅.
  - `NON_BLOCKING` Retry 토픽 체인(`retry-1` 2s → `retry-2` 5s → `payment-dlt`) vs `BLOCKING` 동기 백오프 모드 런타임 전환.
  - Idempotency ON/OFF 토글 및 중복 스킵 이벤트(`PAYMENT_DUPLICATE_SKIPPED`) 발행.
  - **검증**: Poison Pill, Non-blocking Retry → DLT, 중복 멱등성 자동화 테스트 통과.

- **Task 3.2 — `observatory-service` DLT 인덱서, Anomaly 탐지기 & Replay 엔진**
  - `*.dlt` 토픽 수신 시 원본 위치/예외/헤더 파싱해 `dlt_records` 저장 및 `DLT_RECORDED` SSE 푸시.
  - 단건 수정 Replay & 일괄 Replay API, Poison Pill / Duplicate 주입 API 구현.
  - 자동 Anomaly 탐지(이중 결제, Outbox 고아 주문, Lag 임계치 초과, 순서 역전).
  - **검증**: DLT 적재 → JSON 수정 → Replay → 정상 결제 완료 E2E 테스트 통과.

- **Task 3.3 — Frontend DLT Console UI**
  - `DltConsolePage`: DLT 레코드 테이블, 원본 헤더/예외 스택/Payload JSON 에디터, 단건 수정 Replay 및 체크박스 일괄 Replay, Replay 이력 상태 표시.
  - **검증**: `npm run build` 및 Poison Pill 발사 → DLT 수정 Replay UI 검증.
- **Phase 3 학습 정리 산출물**: `docs/study/05-retry-poison-pill-and-dlt.md` 작성 및 `docs/study/03-consumer-ack-and-idempotency.md`(멱등성 고도화) 갱신.

---

## Phase 4: 실무 Chaos Lab & 원클릭 가이드 시나리오

**목표**: 현업 10대 장애를 프론트엔드에서 원클릭으로 재현하고 해결 패턴으로 전환하며 비교 학습.

- **Task 4.1 — 전 서비스 Chaos Control, Pause/Resume & Reset API 완성**
  - `order-service`: Outbox ON/OFF, Dual-Write 실패 주입, 중복 발행(2x), Create-and-Cancel 연속 발사, Reset.
  - `payment-service` / `inventory-service`: 지연(ms), 실패율(%), 품절 강제, `KafkaListenerEndpointRegistry` 기반 Pause/Resume, Reset.
  - `observatory-service`: 9개 Guided Scenario 프리셋(`PROBLEM` / `SOLUTION` 페이즈 전환 + 자동 트리거) 및 통합 Reset 오케스트레이션.
  - **검증**: 각 Chaos API 및 시나리오 적용 통합 테스트 통과.

- **Task 4.2 — Frontend Publisher & Chaos Lab UI**
  - `ChaosLabPage`: 커스텀 주문/Burst/Create+Cancel/Poison Pill 발행 패널, 서비스별 Chaos 슬라이더·토글·Pause/Resume 스위치, 9개 Guided Field Scenario 카드(문제 재현 → 관측 포인트 → 해결 적용).
  - **검증**: `npm run build` 및 전 시나리오 UI 인터랙션 확인.
- **Phase 4 학습 정리 산출물**: `docs/study/02-outbox-and-producer.md`(Dual-Write Chaos), `docs/study/06-lag-rebalance-and-ha.md`(Lag/Rebalance/Pause), `docs/study/07-observatory-sse-and-frontend.md` 갱신.

---

## Phase 5: 3-Broker HA 튜닝, 자동화 검증 & 실행 가이드

**목표**: 3-Broker KRaft HA 클러스터 검증, 통합 테스트 보강, 원클릭 실행 스크립트 및 학습 가이드(`README.md`) 완성.

- **Task 5.1 — 3-Broker HA 프로필 검증 및 Spring `ha` 프로필 설정**
  - 모든 서비스 `application-ha.yml` 작성 (`replication.factor=3`, `min.insync.replicas=2`, 3-broker bootstrap).
  - 브로커 1대 중지 시 무중단 처리 및 2대 중지 시 `NotEnoughReplicas` 방어 검증.

- **Task 5.2 — 통합 테스트 & 실행 편의 스크립트 (`README.md`, `scripts/`)**
  - 핵심 실무 패턴(Outbox, Idempotency, Poison Pill DLT, Ordering Violation, Saga) EmbeddedKafka/Testcontainers 통합 테스트 보강.
  - PowerShell 실행 도우미 스크립트(`scripts/start-infra.ps1`, `scripts/start-ha.ps1`, `scripts/run-all.ps1`) 및 `README.md` 실무 실습 가이드 작성.
  - **검증**: 전체 `./gradlew.bat test` 및 `frontend` `npm run build` 통과.
- **Phase 5 학습 정리 산출물**: `docs/study/06-lag-rebalance-and-ha.md`(3-Broker HA/ISR 실습) 완성 및 `docs/05-study-guide.md` 전체 챕터 상태 완료 반영.
