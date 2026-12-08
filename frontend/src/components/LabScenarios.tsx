import { useState } from 'react'
import type { ScenarioApplyResponse, ScenarioId, ScenarioPhase } from '../types/contracts'
import { Panel } from './Panel'

const scenarios: {
  id: ScenarioId
  title: string
  concept: string
  problem: string
  solution: string
  observe: string[]
}[] = [
  {
    id: 'dual-write-outbox', title: '주문 저장과 이벤트 발행의 정합성', concept: 'Transactional Outbox',
    problem: '주문이 DB에 저장된 뒤 Kafka 발행이 실패해 후속 처리가 시작되지 않습니다.',
    solution: '주문과 Outbox 레코드를 같은 트랜잭션에 저장하고 Relay가 미발행 이벤트를 처리합니다.',
    observe: ['Trace에서 Orphan Anomaly 및 주문 상태 확인', 'Outbox 상태가 PENDING에서 PUBLISHED로 전이되는지 확인'],
  },
  {
    id: 'duplicate-idempotency', title: '중복 결제 방지', concept: 'Idempotency',
    problem: '동일한 이벤트가 재전달되면 같은 주문의 결제가 두 번 처리됩니다.',
    solution: '처리한 eventId를 저장하고 동일 ID의 결제를 건너뜁니다.',
    observe: ['DB State에서 동일 주문의 결제 레코드 비교', '중복 스킵 카운터와 PAYMENT_DUPLICATE_SKIPPED 확인'],
  },
  {
    id: 'ordering-key', title: '주문 생성과 취소 순서', concept: 'Partition Key',
    problem: '키 없이 발행하면 생성과 취소가 서로 다른 Partition으로 가서 취소가 먼저 처리될 수 있습니다.',
    solution: '주문 ID를 키로 사용해 생성과 취소를 같은 Partition에 기록합니다.',
    observe: ['Trace에서 생성·취소의 Partition과 Offset 비교', 'Ordering Violation이 기록되는지 확인'],
  },
  {
    id: 'hot-partition', title: '특정 파티션에 트래픽 집중', concept: 'Hot Partition',
    problem: '고정 키로 Burst 발행하면 하나의 Partition에 주문이 몰립니다.',
    solution: '주문 ID를 키로 사용해 여러 Partition에 부하를 분산합니다.',
    observe: ['Lag Monitor에서 Partition별 LEO 증가량 비교', 'Partition별 Lag가 어디에 집중되는지 확인'],
  },
  {
    id: 'poison-pill', title: '역직렬화 실패 메시지 격리', concept: 'Poison Pill · DLT',
    problem: '깨진 JSON이 소비자의 역직렬화 단계에서 실패합니다.',
    solution: 'ErrorHandlingDeserializer와 DLT로 실패 레코드를 격리해 후속 메시지 처리를 이어갑니다.',
    observe: ['DLT Console에서 역직렬화 예외와 Raw Payload 확인', '뒤이어 발행된 정상 주문의 처리 확인'],
  },
  {
    id: 'blocking-vs-nonblocking', title: '재시도 중 정상 메시지 지연', concept: 'Blocking / Non-blocking Retry',
    problem: '동기 재시도가 끝날 때까지 같은 Partition의 후속 레코드 처리가 지연됩니다.',
    solution: '실패 레코드를 Retry Topic으로 보내고 메인 토픽 소비를 이어갑니다.',
    observe: ['Lag Monitor에서 두 모드의 payment-group Lag 비교', 'Retry Topic 이동과 최종 DLT 기록 확인'],
  },
  {
    id: 'slow-consumer-lag', title: '느린 소비자와 밀린 메시지', concept: 'Consumer Lag · Rebalance',
    problem: '결제 처리 지연으로 Lag가 쌓이며, poll 간격 한도를 넘기면 리밸런싱이 발생할 수 있습니다.',
    solution: '인위적 지연을 제거해 미처리 Offset을 따라잡고 그룹 상태를 관찰합니다.',
    observe: ['결제 그룹의 Lag가 증가하고 해소되는 시점 비교', '그룹 상태와 리밸런싱 이력 확인'],
  },
  {
    id: 'fanout-pause-resume', title: '결제 중지 중에도 재고 처리', concept: 'Fan-out · Consumer Group',
    problem: '결제 그룹을 일시중지하면 결제 처리가 밀리는 동안 재고 그룹은 주문을 계속 처리합니다.',
    solution: '결제 그룹을 재개해 자신의 Committed Offset부터 미처리 주문을 따라잡습니다.',
    observe: ['결제·재고 그룹의 Committed Offset 비교', '결제 그룹 재개 후 Lag 감소 확인'],
  },
  {
    id: 'saga-compensation', title: '결제 실패 후 재고 예약 해제', concept: 'Saga · Compensation',
    problem: '결제가 거절되면 주문을 취소하고 이미 예약한 재고를 복구해야 합니다.',
    solution: '취소 이벤트로 재고 예약을 보상하고 정상 결제를 복원해 새 주문의 확정을 확인합니다.',
    observe: ['Trace에서 PAYMENT_FAILED, ORDER_CANCELLED, STOCK_RELEASED 확인', '정상 주문의 ORDER_CONFIRMED와 비교'],
  },
]

export function LabScenarios({ busy, results, apply }: {
  busy: boolean
  results: Partial<Record<ScenarioId, ScenarioApplyResponse>>
  apply: (scenarioId: ScenarioId, phase: ScenarioPhase, autoTrigger: boolean) => void
}) {
  const [autoTrigger, setAutoTrigger] = useState(true)

  return (
    <Panel title="실무 시나리오 (Guided Field Scenarios)"
      subtitle="문제를 재현하고 관측 결과를 기록한 뒤, 해결 패턴을 적용해 다시 확인하세요."
      actions={<label className="status-pill cursor-pointer">
        <input type="checkbox" role="switch" checked={autoTrigger} disabled={busy}
          className="accent-teal-400" onChange={(event) => setAutoTrigger(event.target.checked)} />
        Auto-Trigger · 실험 메시지 자동 발행
      </label>}>
      <ul className="grid gap-3 p-5 md:grid-cols-2 2xl:grid-cols-3">
        {scenarios.map(({ id, title, concept, problem, solution, observe }) => {
          const result = results[id]
          return (
            <li key={id} className="flex min-w-0 flex-col gap-3 rounded-lg border border-slate-800 bg-slate-950/60 p-4">
              <div className="space-y-2">
                <span className="inline-block rounded bg-teal-400/10 px-2 py-1 font-mono text-xs text-teal-200">{concept}</span>
                <h3 className="font-semibold text-slate-100">{title}</h3>
              </div>
              <dl className="space-y-2 text-sm text-slate-300">
                <div><dt className="font-medium text-amber-200">문제</dt><dd>{problem}</dd></div>
                <div><dt className="font-medium text-emerald-200">해결</dt><dd>{solution}</dd></div>
              </dl>
              <div className="mb-auto">
                <h4 className="text-sm font-medium text-slate-200">관측 체크리스트</h4>
                <ul className="mt-1 list-disc space-y-1 pl-4 text-sm text-slate-400">
                  {observe.map((point) => <li key={point}>{point}</li>)}
                </ul>
              </div>
              <div className="flex flex-wrap gap-2">
                <button type="button" className="action-button border-amber-400/30 text-amber-200" disabled={busy}
                  onClick={() => apply(id, 'PROBLEM', autoTrigger)}>1단계 · 문제 재현</button>
                <button type="button" className="action-button border-emerald-400/30 text-emerald-200" disabled={busy}
                  onClick={() => apply(id, 'SOLUTION', autoTrigger)}>2단계 · 해결 적용</button>
              </div>
              {result && <div role="status" className="space-y-2 rounded-md border border-teal-400/30 bg-teal-400/10 p-3 text-sm">
                <p className="font-medium text-teal-100">{result.phase === 'PROBLEM' ? '문제 재현' : '해결 적용'} · {result.summary}</p>
                {result.triggeredActions.length > 0
                  ? <ul className="list-disc pl-4 text-slate-200">
                    {result.triggeredActions.map((action, index) => <li key={index}>{action}</li>)}
                  </ul>
                  : <p className="text-slate-300">자동 실행 동작 없음</p>}
                <p className="border-t border-teal-400/20 pt-2 text-teal-200">{result.nextStep}</p>
              </div>}
            </li>
          )
        })}
      </ul>
    </Panel>
  )
}
