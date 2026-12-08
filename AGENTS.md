# AGENTS.md — 프로젝트 작업 규칙 및 Codex 위임 워크플로우

이 파일은 메인 오케스트레이터 에이전트, 자식 에이전트(Subagent), 그리고 `codex` CLI가 `study-message-connect` 저장소에서 일관되고 안전하게 협업하기 위한 규칙을 정의한다.

---

## 1. 단일 진실 공급원 (Source of Truth)

모든 구현은 아래 설계 문서를 반드시 준수한다. 스펙 변경이 필요하면 코드보다 문서를 먼저 갱신한다.

1. `docs/01-requirements.md` — 실무 Kafka 학습 목표, 10대 현업 장애-해결 매트릭스, 기능/화면 요구사항
2. `docs/02-architecture.md` — 전체 아키텍처, 디렉토리 구조, Kafka 실무 설정, DB 스키마
3. `docs/03-contracts.md` — 토픽명, 헤더, EventEnvelope/Payload JSON, REST API, SSE 이벤트 계약
4. `docs/04-roadmap.md` — Phase 0~5 작업 분할 및 완료 조건(DoD)
5. `docs/05-study-guide.md` 및 `docs/study/*.md` — 구현 완료 기능별 실무 원리·코드 위치·코드 조각·실습 정리 문서

---

## 2. 역할 분리 및 Codex 위임 원칙 (필수)

1. **메인 에이전트 (Orchestrator)**
   - 요구사항 정리, 설계 문서 작성·갱신, 작업 분할, 자식 에이전트 호출, 결과 리뷰 및 통합 검증을 담당한다.
   - **애플리케이션/인프라 소스 코드의 직접 작성·수정은 수행하지 않는다.** (문서 파일 `docs/*`, `AGENTS.md`, `README.md` 편집만 직접 수행)
2. **자식 에이전트 (Herdr `hc` 기반 인터랙티브 Codex)**
   - 실제 코드 작성·수정·리팩터링 작업은 반드시 메인 에이전트가 **Herdr CLI(`hc run --bg`)**로 인터랙티브 `codex` 자식 터미널을 띄워 위임한다.
   - **중요 (Codex 워커 본인 판별 규칙)**: 만약 당신이 `hc run --bg`로 실행된 Codex 세션(예: `order-codex`, `payment-codex`, `observatory-codex`, `frontend-codex`)이라면 **당신이 바로 코드를 직접 작성·수정하는 자식 워커**다. 절대로 `hc`를 다시 호출하거나 손자 에이전트를 띄우지 말고, 할당된 디렉토리 범위의 소스 코드를 직접 작성·수정하라.
   - 이렇게 실행한 자식 에이전트는 Herdr 왼쪽 `Agents` 사이드바에 실시간으로 표시되어 사용자가 진행 상황을 직접 모니터링하거나 개입할 수 있다.
   - 서로 다른 모듈(예: `backend/order-service`, `backend/payment-service`, `backend/observatory-service`, `frontend`)처럼 파일 충돌이 없는 Task는 여러 `hc` 자식 터미널을 병렬로 실행한다. 동일 파일을 수정할 수 있는 Task는 순차 실행한다.

### 2.1 Herdr (`hc`) + Codex 실행 가이드 (Windows PowerShell 기준)

- 로컬 확인된 버전: `codex-cli 0.173.0`, `herdr-core` (`hc.exe`)
- 실행 방식 (`--no-daemon` 필수: `hc` 규칙상 데몬 모드를 끄고 실행해야 명령이 Herdr 터미널 내부에서 추적됨):
  ```powershell
  hc run --bg --name <worker-name> --cwd <repo-root> codex --no-daemon -a never -s workspace-write "<Task 목표 + 참조 docs 경로 + 수정 허용 디렉토리 + 완료 기준>"
  ```
- 완료 대기 및 결과 확인 (절대 sleep/폴링 루프 금지):
  ```powershell
  hc wait --children all
  hc read --lines 100 <worker-name>
  ```
- 작업 검수 및 빌드/테스트 검증 완료 후 자식 터미널 정리:
  ```powershell
  hc kill <worker-name>; hc rm <worker-name>
  ```
- **프롬프트 작성 필수 포함 항목**:
  1. 대상 Task ID 및 목표 (`docs/04-roadmap.md` 기준)
  2. 반드시 준수할 계약 문서 경로 (`AGENTS.md`, `docs/02-architecture.md`, `docs/03-contracts.md`)
  3. 수정 허용 디렉토리 범위 (다른 모듈 임의 수정 금지)
  4. 작업 완료 후 출력할 요약 항목 (생성/수정 파일 목록, 핵심 구현 포인트)
- **주의**: Windows 샌드박스에서는 `herdr-core` 파이프 및 네트워크 접근이 차단되므로, `hc` 명령 호출은 단일 명령으로 `BypassSandbox: true`에서 실행한다. 빌드/테스트(`gradlew.bat`, `npm run build`)는 메인 에이전트가 통합 검증 시 실행한다.

---

## 3. 환경 및 기술 제약 사항

- **OS / Shell**: Windows + PowerShell 5.1 (`&&` 대신 `;` 사용, Unix 전용 명령어 대신 PowerShell cmdlet 또는 크로스플랫폼 도구 사용)
- **Java**: JDK 21 (`JAVA_HOME`), Gradle Kotlin DSL + Gradle Wrapper (`backend/gradlew.bat`)
- **Node.js**: Node 24 + **`npm` 사용** (`pnpm` 미설치)
- **Docker**: Docker Compose v2 (`docker compose -f infra/docker-compose.yml ...`)

---

## 4. 코딩 및 아키텍처 컨벤션

### 4.1 Backend (`backend/`)
- 루트 패키지: `com.study.messageconnect`
  - `common-events`: `com.study.messageconnect.common`
  - `order-service`: `com.study.messageconnect.order`
  - `payment-service`: `com.study.messageconnect.payment`
  - `inventory-service`: `com.study.messageconnect.inventory`
  - `observatory-service`: `com.study.messageconnect.observatory`
- 모든 Kafka 토픽명, 헤더 키, 이벤트 타입, DTO는 `common-events`에 정의하고 각 서비스에서 재사용한다 (문자열 하드코딩 금지).
- 컨슈머는 반드시 `enable-auto-commit: false` + `AckMode.MANUAL_IMMEDIATE` + `ErrorHandlingDeserializer`를 기본으로 한다.
- 서비스 간 DB 스키마 크로스 접근 금지 (`order-service`는 `order_svc`만, `payment-service`는 `payment_svc`만 접근). 타 서비스 상태 조회는 내부 REST API(`/internal/state`)를 통해 `observatory-service`가 집계한다.
- 모든 DB 스키마 변경은 Flyway 마이그레이션 파일(`src/main/resources/db/migration/V{n}__*.sql`)로 관리한다 (`ddl-auto: validate`).

### 4.2 Frontend (`frontend/`)
- TypeScript `strict: true` 준수, `any` 사용 지양.
- `docs/03-contracts.md`의 REST/SSE 응답 타입을 `src/types/contracts.ts`에 중앙 정의한다.
- SSE 연결은 단일 `EventSource('/api/stream/events')`로 관리하고, 고빈도 스트림 상태는 Zustand 스토어에 버퍼링(최대 최근 500건 유지)하여 렌더링 성능을 보장한다.
- UI 텍스트는 한국어를 기본으로 하되 Kafka 실무 용어(`Offset`, `Lag`, `Partition`, `DLT`, `Outbox`, `Idempotency`, `Rebalance`, `ACK`)는 현업 표기를 병기한다.

---

## 5. 문서화 · Mermaid 다이어그램 · 학습 정리 규칙 (필수)

1. **전 문서 Mermaid 우선 원칙**
   - `docs/**`, `README.md`, `AGENTS.md` 등 모든 문서에서 구조, 흐름, 시퀀스, 상태 전이, 데이터 모델 등 시각화가 필요한 경우 텍스트 설명이나 ASCII 그림 대신 **표준 Mermaid 코드 블록(` ```mermaid `)**을 반드시 작성한다.
   - 지원 다이어그램 타입만 사용한다: `flowchart TD/LR`, `sequenceDiagram`, `stateDiagram-v2`, `erDiagram`, `classDiagram`.
   - 문법 안전 규칙: 괄호·특수문자가 포함된 노드 라벨은 `"..."`로 감싸고, 라벨 내부에 HTML 태그(`<br/>` 등)를 사용하지 않는다.
   - 다크/라이트 테마 공용 가독성 규칙: `rect rgb(235, ...)`처럼 밝은 불투명 배경색이나 고정 흑백 폰트 색상을 지정하지 않는다. 강조 영역이 필요하면 반드시 반투명 `rgba(..., 0.14)`(예: 정상 `rgba(16, 185, 129, 0.14)`, 장애 `rgba(244, 63, 94, 0.14)`)를 사용해 다크 모드에서도 글씨 대비가 유지되도록 한다.

2. **구현 완료 시 학습 정리 문서 갱신 (`docs/study/*.md`)**
   - 각 Phase 또는 주요 기능 구현이 완료되면, 메인 에이전트는 사용자가 코드를 따라가며 학습할 수 있도록 `docs/study/` 하위 문서를 작성·갱신하고 `docs/05-study-guide.md`의 진행 상태를 업데이트한다.
   - 각 기능/실무 패턴 설명에는 반드시 아래 4요소를 포함한다:
     1. **실무 배경 & 문제/해결 원리** (왜 현업에서 이 문제가 생기고 어떻게 해결하는지)
     2. **Mermaid 다이어그램** (정상 흐름 vs 장애·해결 흐름 시각화)
     3. **실제 코드 위치(파일 경로 + 라인 번호)와 핵심 코드 조각(Code Snippet)** — 구현된 파일에서 직접 검증한 경로와 핵심 로직만 발췌
     4. **직접 따라하기(Hands-on Check)** — 프론트엔드 버튼/API 호출로 눈으로 확인하는 순서

---

## 6. 검증 기준 (Definition of Done)

각 Task 완료 시 자식 에이전트는 아래 검증을 통과해야 한다.

- **Infra 변경 시**: `docker compose -f infra/docker-compose.yml config` 오류 없음
- **Backend 변경 시**: `backend\gradlew.bat :<모듈명>:test :<모듈명>:build` 통과
- **Frontend 변경 시**: `cd frontend; npm run build` (TypeScript 타입체크 + Vite 프로덕션 빌드) 통과
- **계약 정합성**: 토픽명·헤더·API 경로·JSON 필드명이 `docs/03-contracts.md`와 100% 일치할 것
- **학습 정리 동기화 (Phase 완료 시 메인 에이전트 수행)**: 해당 Phase에서 구현된 기능의 코드 위치·핵심 코드 조각·Mermaid 다이어그램을 `docs/study/*.md` 및 `docs/05-study-guide.md`에 반영할 것
