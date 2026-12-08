# 05. 실무 Kafka 코드 따라가기 학습 정리 가이드 (Master Index)

이 문서는 `study-message-connect`의 각 Phase 구현이 완료될 때마다, **실무 Kafka 핵심 개념과 실제 구현 코드(파일 경로·라인 번호·핵심 코드 조각)를 1:1로 매핑해 정리하는 학습 가이드의 마스터 목차**다.

---

## 1. 학습 로드맵 맵 (Mermaid)

```mermaid
flowchart TD
    C1["Ch 01. KRaft 인프라 & 공통 EventEnvelope"]
    C2["Ch 02. 실무 Producer 설정 & Transactional Outbox"]
    C3["Ch 03. Manual ACK & Consumer Idempotency"]
    C4["Ch 04. Fan-out, Key 순서 보장 & Saga 보상"]
    C5["Ch 05. Poison Pill, Non-blocking Retry & DLT Replay"]
    C6["Ch 06. Consumer Lag, Rebalance Storm & 3-Broker HA"]
    C7["Ch 07. Observatory Wire-Tap, SSE & Frontend 시각화"]

    C1 --> C2
    C2 --> C3
    C3 --> C4
    C3 --> C5
    C4 --> C6
    C5 --> C6
    C2 --> C7
    C6 --> C7
```

---

## 2. 챕터별 학습 정리 문서 목차

각 Phase가 완료되면 해당 챕터 파일이 `docs/study/` 아래에 생성·갱신되며, 상태가 `작성 대기` → `작성 완료`로 변경된다.

| 챕터 | 문서 경로 | 연결 Phase | 다루는 실무 주제 및 핵심 코드 포인트 | 상태 |
|---|---|---|---|---|
| Ch 01 | [01-infra-and-envelope.md](study/01-infra-and-envelope.md) | Phase 0 | Docker KRaft 구성, Postgres 스키마 격리, `EventEnvelope`·토픽/헤더 상수 | 작성 완료 |
| Ch 02 | [02-outbox-and-producer.md](study/02-outbox-and-producer.md) | Phase 1, 4 | `acks=all`·`enable.idempotence`, Dual-Write 문제 vs Transactional Outbox(`FOR UPDATE SKIP LOCKED`), Key 전략 | 작성 완료 |
| Ch 03 | [03-consumer-ack-and-idempotency.md](study/03-consumer-ack-and-idempotency.md) | Phase 1, 3 | `enable-auto-commit=false`, `MANUAL_IMMEDIATE`, `processed_events` 기반 중복 결제 방어 | 작성 완료 |
| Ch 04 | [04-fanout-ordering-and-saga.md](study/04-fanout-ordering-and-saga.md) | Phase 2 | 독립 Consumer Group Fan-out, `orderId` Key 순서 보장 vs 순서 역전 탐지, Saga 확정/보상 흐름 | 작성 완료 |
| Ch 05 | [05-retry-poison-pill-and-dlt.md](study/05-retry-poison-pill-and-dlt.md) | Phase 3 | `ErrorHandlingDeserializer` Poison Pill 격리, Blocking vs Non-blocking Retry 토픽 체인, DLT 수정·Replay | 작성 완료 |
| Ch 06 | [06-lag-rebalance-and-ha.md](study/06-lag-rebalance-and-ha.md) | Phase 4, 5 | `AdminClient` Lag 계산, `max.poll.interval.ms`와 Rebalance Storm, `CooperativeStickyAssignor`, Pause/Resume, 3-Broker HA & ISR | 작성 완료 |
| Ch 07 | [07-observatory-sse-and-frontend.md](study/07-observatory-sse-and-frontend.md) | Phase 1~4 | Wire-Tap 컨슈머, `SseEmitter` 실시간 푸시, Zustand 스트림 버퍼링, React Flow 토폴로지 파티클 애니메이션 | 작성 완료 |

---

## 3. 챕터 문서 표준 작성 템플릿

구현 완료 후 모든 `docs/study/*.md` 문서는 아래 구조를 그대로 따라 작성한다.

```markdown
# Ch XX. <주제 제목>

## 1. 실무 배경: 왜 이 패턴이 필요한가?
- 현업에서 발생하는 장애/정합성 문제와 핵심 해결 원리 요약

## 2. 동작 흐름 다이어그램 (Mermaid)
```mermaid
sequenceDiagram
    ...
```

## 3. 코드로 따라가기 (파일 위치 & 핵심 코드 조각)
### 3.1 <기능/클래스 역할>
- **파일 위치**: `[ExampleService.java](../../backend/.../ExampleService.java#L10-L45)`
- **핵심 포인트**: 이 코드가 실무 문제를 어떻게 방어하는지 2~3줄 설명
```java
// 실제 구현 파일에서 발췌한 핵심 코드 조각
```

## 4. 문제 모드 vs 해결 모드 비교 (Chaos Lab 실습)
1. **문제 재현**: UI 클릭 경로 또는 API 호출 방법 → 기대되는 이상 징후(Anomaly/Lag/중복 등)
2. **해결 전환**: Production Guard 활성화 → 정상 동작 검증 포인트

## 5. 핵심 설정값 치트시트
| 설정 키 | 적용 값 | 실무 의미 및 주의사항 |
|---|---|---|
```
