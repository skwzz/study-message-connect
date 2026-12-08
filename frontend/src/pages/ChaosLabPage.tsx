import { useCallback, useEffect, useRef, useState } from 'react'
import { applyScenario, fetchChaosState, resetLab, triggerOutboxRelay } from '../api/client'
import { LabPublisher } from '../components/LabPublisher'
import { LabScenarios } from '../components/LabScenarios'
import { LabServiceControls } from '../components/LabServiceControls'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { ChaosStateResponse, ScenarioApplyResponse, ScenarioId, ServiceStatusEvent } from '../types/contracts'

type ServiceStatuses = Record<string, ServiceStatusEvent>

function mergeServiceStatuses(
  state: Partial<ChaosStateResponse>, statuses: ServiceStatuses, previous: ServiceStatuses = {},
): Partial<ChaosStateResponse> {
  const next = { ...state }
  const order = statuses['order-service']
  const payment = statuses['payment-service']
  const inventory = statuses['inventory-service']
  const orderConfig: Record<string, unknown> = { ...order?.chaosConfig }
  const paymentConfig: Record<string, unknown> = { ...payment?.chaosConfig }
  const inventoryConfig: Record<string, unknown> = { ...inventory?.chaosConfig }

  if (order && order !== previous['order-service'] &&
    typeof orderConfig.outboxEnabled === 'boolean' && typeof orderConfig.simulateDualWriteFailure === 'boolean' &&
    typeof orderConfig.duplicatePublishCount === 'number') {
    const { outboxEnabled, simulateDualWriteFailure, duplicatePublishCount } = orderConfig
    next.order = { up: order.up, consumerState: order.consumerState,
      chaosConfig: { outboxEnabled, simulateDualWriteFailure, duplicatePublishCount } }
  }
  if (payment && payment !== previous['payment-service'] &&
    typeof paymentConfig.idempotencyEnabled === 'boolean' && typeof paymentConfig.forceDecline === 'boolean' &&
    typeof paymentConfig.failureRatePercent === 'number' && typeof paymentConfig.artificialDelayMs === 'number' &&
    (paymentConfig.retryMode === 'NON_BLOCKING' || paymentConfig.retryMode === 'BLOCKING')) {
    const { idempotencyEnabled, forceDecline, failureRatePercent, artificialDelayMs, retryMode } = paymentConfig
    next.payment = { up: payment.up, consumerState: payment.consumerState,
      chaosConfig: { idempotencyEnabled, forceDecline, failureRatePercent, artificialDelayMs, retryMode } }
  }
  if (inventory && inventory !== previous['inventory-service'] &&
    typeof inventoryConfig.idempotencyEnabled === 'boolean' && typeof inventoryConfig.forceOutOfStock === 'boolean' &&
    typeof inventoryConfig.artificialDelayMs === 'number') {
    const { idempotencyEnabled, forceOutOfStock, artificialDelayMs } = inventoryConfig
    next.inventory = { up: inventory.up, consumerState: inventory.consumerState,
      chaosConfig: { idempotencyEnabled, forceOutOfStock, artificialDelayMs } }
  }
  return next
}

function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : '요청에 실패했습니다.'
}

export function ChaosLabPage() {
  const [chaos, setChaos] = useState<Partial<ChaosStateResponse>>(() =>
    mergeServiceStatuses({}, useObservatoryStore.getState().serviceStatuses))
  const [stateError, setStateError] = useState<string>()
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState<{ error: boolean; text: string }>()
  const [results, setResults] = useState<Partial<Record<ScenarioId, ScenarioApplyResponse>>>({})
  const labRevision = useObservatoryStore((state) => state.labRevision)
  const inFlight = useRef(false)
  const activeRefresh = useRef<AbortController | null>(null)
  const mounted = useRef(false)

  const refreshChaos = useCallback(async () => {
    if (!mounted.current) return
    activeRefresh.current?.abort()
    const controller = new AbortController()
    activeRefresh.current = controller
    const baseline = useObservatoryStore.getState().serviceStatuses
    try {
      const snapshot = await fetchChaosState(controller.signal)
      if (controller.signal.aborted) return
      const latest = useObservatoryStore.getState().serviceStatuses
      setChaos(mergeServiceStatuses(snapshot, latest, baseline))
      setStateError(undefined)
    } catch (error) {
      if (!controller.signal.aborted) setStateError(errorMessage(error))
    }
  }, [])

  useEffect(() => {
    mounted.current = true
    const unsubscribe = useObservatoryStore.subscribe(({ serviceStatuses }, prev) => {
      if (serviceStatuses !== prev.serviceStatuses) {
        setChaos((current) => mergeServiceStatuses(current, serviceStatuses, prev.serviceStatuses))
      }
    })
    void refreshChaos()
    return () => {
      mounted.current = false
      activeRefresh.current?.abort()
      unsubscribe()
    }
  }, [refreshChaos])

  async function run(action: () => Promise<string>, refresh = false) {
    if (inFlight.current) return
    inFlight.current = true
    setBusy(true)
    setNotice(undefined)
    try {
      setNotice({ error: false, text: await action() })
    } catch (error) {
      setNotice({ error: true, text: errorMessage(error) })
    } finally {
      if (refresh) await refreshChaos()
      inFlight.current = false
      setBusy(false)
    }
  }

  return (
    <div className="space-y-5">
      <div className="grid items-start gap-5 xl:grid-cols-[1.2fr_1fr]">
        <LabPublisher key={labRevision} busy={busy} run={run} />
        <LabServiceControls state={chaos} busy={busy} error={stateError} refresh={() => void refreshChaos()}
          change={(action, message) => void run(async () => {
            await action()
            return message
          }, true)}
          reset={() => {
            if (!window.confirm('실험 데이터와 설정을 초기화할까요?')) return
            void run(async () => {
              await resetLab()
              useObservatoryStore.getState().resetStore()
              setResults({})
              return '실험 데이터와 설정을 초기화했습니다.'
            }, true)
          }}
          relay={() => void run(async () => {
            await triggerOutboxRelay()
            return 'Outbox Relay를 실행했습니다. DB State에서 발행 상태를 확인하세요.'
          }, true)} />
      </div>
      <LabScenarios busy={busy} results={results}
        apply={(scenarioId, phase, autoTrigger) => void run(async () => {
          const result = await applyScenario(scenarioId, { phase, autoTrigger })
          setResults((current) => ({ ...current, [scenarioId]: result }))
          return `${phase === 'PROBLEM' ? '문제 재현' : '해결 적용'} · ${result.summary}`
        }, true)} />

      {(notice || busy) && <div className="fixed inset-x-4 bottom-4 z-50 ml-auto max-w-md">
        <div className={`flex items-start justify-between gap-3 rounded-lg border bg-slate-950 px-4 py-3 text-sm shadow-xl ${notice?.error
          ? 'border-rose-400/50 text-rose-200' : notice ? 'border-emerald-400/50 text-emerald-200' : 'border-slate-700 text-slate-300'}`}>
          <p className="min-w-0 break-words" role={notice?.error ? 'alert' : 'status'}>{notice?.text ?? '요청 처리 중…'}</p>
          {notice && <button type="button" onClick={() => setNotice(undefined)}
            className="shrink-0 rounded px-1 text-slate-300 hover:text-white">닫기</button>}
        </div>
      </div>}
    </div>
  )
}
