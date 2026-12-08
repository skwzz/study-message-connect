# study-message-connect — Order-to-Fulfillment Kafka Field Lab & Live Observatory

실무(Field) 마이크로서비스 수준의 **Spring Boot 3.4 + Apache Kafka (KRaft) + PostgreSQL 16 + React 19 실시간 관제 스튜디오** 학습 프로젝트입니다.  
현업에서 자주 발생하는 **10대 Kafka 장애·정합성 문제(Dual-Write, 이중 결제, 순서 역전, Hot Partition, Poison Pill, Blocking Retry 정체, Lag/Rebalance Storm, Fan-out, Saga 보상, 3-Broker HA/ISR 장애)**를 프론트엔드 UI에서 원클릭으로 **문제 재현(Chaos Mode) → 실무 해결(Production Guard) 전환**하며 실시간으로 비교·관측할 수 있습니다.

---

## 1. 시스템 아키텍처 (Mermaid)

```mermaid
flowchart LR
    UI["Frontend Studio (React 19 + Vite :5173)"]
    OBS["observatory-service (:8080) - BFF / Wire-Tap / AdminClient / SSE / DLT Replay"]
    ORD["order-service (:8081) - Outbox Relay + Saga"]
    PAY["payment-service (:8082) - Idempotency + Retry/DLT"]
    INV["inventory-service (:8083) - Fan-out + Ordering Guard"]
    K["Apache Kafka KRaft (1-Broker :9092 / 3-Broker HA :19092-39092)"]
    PG[("PostgreSQL 16 (:5432) - 4 Isolated Schemas")]

    UI <-->|"REST API + SSE (/api/stream/events)"| OBS
    OBS -->|"Commands / Chaos / Scenarios"| ORD & PAY & INV
    ORD -->|"order.events"| K
    K -->|"payment-group"| PAY
    K -->|"inventory-group"| INV
    PAY -->|"payment.events / retry / dlt"| K
    INV -->|"inventory.events / dlt / anomalies"| K
    K -->|"order-saga-group"| ORD
    K -.->|"observatory-tap-group + AdminClient"| OBS
    ORD & PAY & INV & OBS <--> PG
```

---

## 2. 사전 요구사항 (Windows PowerShell 5.1 기준)

- **JDK 21** (`JAVA_HOME` 설정 권장)
- **Node.js 20+** 및 `npm`
- **Docker Desktop** (Docker Compose v2)

---

## 3. 빠른 시작 (Quick Start)

### 3.1 기본 모드 (1-Broker KRaft — 기능 학습 및 9대 시나리오 실습)

```powershell
# 1. Kafka(1-Broker KRaft) + 8개 토픽 초기화 + PostgreSQL 16 + Kafka UI 기동
.\scripts\start-infra.ps1

# 2. 4개 Spring Boot 서비스 + React 프론트엔드 일괄 빌드 및 기동
.\scripts\run-all.ps1
```

기동 후 아래 URL로 접속합니다:

| 서비스 | URL | 역할 |
|---|---|---|
| **Frontend Studio** | http://localhost:5173 | Live Topology, Chaos Lab(9대 시나리오), Lag Monitor, Trace/DB State, DLT Console |
| **Observatory API (BFF)** | http://localhost:8080 | 통합 REST API, SSE 스트림(`/api/stream/events`), DLT Replay |
| **Order Service** | http://localhost:8081 | 주문 생성/취소, Transactional Outbox Relay, Order Saga |
| **Payment Service** | http://localhost:8082 | 결제 처리, Consumer Idempotency, Blocking/Non-blocking Retry & DLT |
| **Inventory Service** | http://localhost:8083 | Fan-out 재고 예약/보상 해제, 순서 역전(`ORDERING_VIOLATION`) 감지 |
| **Kafka UI (Reference)** | http://localhost:8989 | 브로커·토픽·오프셋 교차 검증용 UI |

### 3.2 종료 방법

```powershell
# 실행 중인 4개 Spring Boot + Frontend 프로세스 일괄 종료
.\scripts\stop-all.ps1

# Docker 인프라 종료 (볼륨 초기화 시 -Volumes 추가)
.\scripts\stop-infra.ps1
```

---

## 4. 3-Broker HA 클러스터 & 브로커 장애 실습 (`RF=3, min.insync.replicas=2`)

```powershell
# 1. 3-Broker KRaft HA 클러스터 기동 (Kafka UI HA: http://localhost:8990)
.\scripts\start-ha.ps1 -Clean

# 2. Spring 'ha' 프로필로 전체 서비스 기동
.\scripts\run-all.ps1 -Profile ha

# 3. 브로커 1대 중지 -> ISR=2 유지로 무중단 처리 확인
docker compose -f infra/docker-compose.yml --profile ha stop kafka-ha-2

# 4. 브로커 2대 중지 -> ISR=1 < min.insync.replicas(2)로 쓰기 거부 & Outbox 유실 방어 확인
docker compose -f infra/docker-compose.yml --profile ha stop kafka-ha-3

# 5. 브로커 복구 -> Outbox 릴레이가 밀린 주문을 자동 재발행해 복구 확인
docker compose -f infra/docker-compose.yml --profile ha start kafka-ha-2 kafka-ha-3
```

---

## 5. 빌드 및 자동화 테스트 검증

```powershell
# 백엔드 5개 모듈 전체 단위 + @EmbeddedKafka 통합 테스트 및 빌드
.\backend\gradlew.bat -p backend test build --no-daemon

# 프론트엔드 TypeScript 엄격 타입 체크 + Vite 프로덕션 빌드
Set-Location frontend; npm run build

# Docker Compose 설정 검증 (기본 / HA)
docker compose -f infra/docker-compose.yml config --quiet
docker compose -f infra/docker-compose.yml --profile ha config --quiet
```

---

## 6. 설계 문서 & 코드 따라가기 학습 가이드

### 설계 문서 (`docs/`)
- [01-requirements.md](docs/01-requirements.md) — 실무 Kafka 10대 장애-해결 매트릭스 및 화면 요구사항
- [02-architecture.md](docs/02-architecture.md) — 전체 아키텍처, 실무 Kafka 설정, PostgreSQL 논리 스키마 ERD
- [03-contracts.md](docs/03-contracts.md) — 8개 토픽, 14개 헤더, `EventEnvelope`/Payload JSON, REST API, SSE 규약
- [04-roadmap.md](docs/04-roadmap.md) — Phase 0~5 구현 로드맵 및 작업 분할
- [AGENTS.md](AGENTS.md) — 에이전트 협업 규칙 및 Herdr(`hc`) 기반 Codex 위임 워크플로우

### 코드 앵커 학습 정리 가이드 (`docs/study/`)
전체 목차: **[05-study-guide.md](docs/05-study-guide.md)**

1. **[Ch 01. KRaft 인프라 · DB 스키마 격리 · 공통 EventEnvelope](docs/study/01-infra-and-envelope.md)**
2. **[Ch 02. 실무 Producer 설정 · Key 전략 · Transactional Outbox Pattern](docs/study/02-outbox-and-producer.md)**
3. **[Ch 03. Manual ACK & Consumer Idempotency (중복 결제 방어)](docs/study/03-consumer-ack-and-idempotency.md)**
4. **[Ch 04. Fan-out · Key 기반 순서 보장 · Saga Choreography & 보상 트랜잭션](docs/study/04-fanout-ordering-and-saga.md)**
5. **[Ch 05. Poison Pill 격리 · Blocking vs Non-blocking Retry · DLT Replay 콘솔](docs/study/05-retry-poison-pill-and-dlt.md)**
6. **[Ch 06. Consumer Lag · Rebalance Storm · Pause/Resume 백프레셔 & 3-Broker HA](docs/study/06-lag-rebalance-and-ha.md)**
7. **[Ch 07. Observatory Wire-Tap · AdminClient Lag · SSE & Frontend 시각화](docs/study/07-observatory-sse-and-frontend.md)**
