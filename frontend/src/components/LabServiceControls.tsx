import { useRef, useState, type ReactNode } from 'react'
import { Radio, RotateCcw } from 'lucide-react'
import { controlConsumer, updateInventoryChaos, updateOrderChaos, updatePaymentChaos } from '../api/client'
import type { ChaosStateResponse, ConsumerService, ConsumerState, RetryMode } from '../types/contracts'
import { Panel } from './Panel'

interface ServiceControlsProps {
  state: Partial<ChaosStateResponse>
  busy: boolean
  error?: string
  refresh: () => void
  reset: () => void
  relay: () => void
  change: (action: () => Promise<void>, message: string) => void
}

const retryModes: RetryMode[] = ['NON_BLOCKING', 'BLOCKING']

export function LabServiceControls({ state, busy, error, refresh, reset, relay, change }: ServiceControlsProps) {
  const order = state.order?.chaosConfig
  const payment = state.payment?.chaosConfig
  const inventory = state.inventory?.chaosConfig

  return (
    <Panel title="서비스 장애 제어" actions={(
      <div className="flex flex-wrap gap-2">
        <button type="button" disabled={busy || !state.order?.up} onClick={relay} className="action-button">
          <Radio size={16} aria-hidden /> Outbox Relay Now
        </button>
        <button type="button" disabled={busy} onClick={reset} className="action-button text-rose-200">
          <RotateCcw size={16} aria-hidden /> Reset Lab
        </button>
      </div>
    )}>
      {error && <div className="flex flex-wrap items-center gap-3 px-5 pt-4">
        <p role="alert" className="text-sm text-rose-200">상태 조회 실패 · {error}</p>
        <button type="button" disabled={busy} onClick={refresh} className="action-button">다시 조회</button>
      </div>}
      <div className="grid gap-3 p-5 sm:grid-cols-2 xl:grid-cols-1 2xl:grid-cols-2">
        <ServiceCard service="order" group="order-saga-group" state={state.order} busy={busy} change={change}
          active={Boolean(order && (!order.outboxEnabled || order.simulateDualWriteFailure || order.duplicatePublishCount > 1))}>
          {order && <>
            <Toggle label="Outbox" checked={order.outboxEnabled} active={!order.outboxEnabled} onChange={(outboxEnabled) =>
              change(() => updateOrderChaos({ ...order, outboxEnabled }), 'Outbox 설정을 변경했습니다.')} />
            <Toggle label="Dual-Write 실패 주입" checked={order.simulateDualWriteFailure} active={order.simulateDualWriteFailure}
              onChange={(simulateDualWriteFailure) => change(() => updateOrderChaos({ ...order, simulateDualWriteFailure }),
                'Dual-Write 실패 주입 설정을 변경했습니다.')} />
            <label className={`flex items-center justify-between gap-2 text-sm ${order.duplicatePublishCount > 1 ? 'text-amber-200' : ''}`}>
              중복 발행 횟수
              <select className="action-button counter" value={order.duplicatePublishCount} onChange={(event) => {
                const duplicatePublishCount = Number(event.target.value)
                change(() => updateOrderChaos({ ...order, duplicatePublishCount }), '중복 발행 횟수를 변경했습니다.')
              }}>
                {[1, 2, 3, 4, 5].map((count) => <option key={count} value={count}>{count}회</option>)}
              </select>
            </label>
          </>}
        </ServiceCard>

        <ServiceCard service="payment" group="payment-group" state={state.payment} busy={busy} change={change}
          active={Boolean(payment && (!payment.idempotencyEnabled || payment.retryMode === 'BLOCKING' ||
            payment.failureRatePercent > 0 || payment.forceDecline || payment.artificialDelayMs > 0))}>
          {payment && <>
            <Toggle label="Idempotency" checked={payment.idempotencyEnabled} active={!payment.idempotencyEnabled}
              onChange={(idempotencyEnabled) => change(() => updatePaymentChaos({ ...payment, idempotencyEnabled }),
                '결제 Idempotency 설정을 변경했습니다.')} />
            <fieldset className="space-y-2">
              <legend className="text-sm">Retry Mode</legend>
              <div className="flex flex-wrap gap-1">
                {retryModes.map((retryMode) => (
                  <button key={retryMode} type="button" aria-pressed={payment.retryMode === retryMode}
                    className={`action-button font-mono text-xs ${payment.retryMode === retryMode
                      ? retryMode === 'BLOCKING' ? 'border-amber-400/60 text-amber-200' : 'border-teal-400/60 text-teal-200'
                      : ''}`}
                    onClick={() => {
                      if (payment.retryMode !== retryMode) {
                        change(() => updatePaymentChaos({ ...payment, retryMode }), `Retry Mode를 ${retryMode}으로 변경했습니다.`)
                      }
                    }}>{retryMode}</button>
                ))}
              </div>
            </fieldset>
            <Slider label="실패율" value={payment.failureRatePercent} max={100} unit="%"
              onCommit={(failureRatePercent) => change(() => updatePaymentChaos({ ...payment, failureRatePercent }),
                '결제 실패율을 변경했습니다.')} />
            <Toggle label="강제 결제 거절" checked={payment.forceDecline} active={payment.forceDecline}
              onChange={(forceDecline) => change(() => updatePaymentChaos({ ...payment, forceDecline }),
                '강제 결제 거절 설정을 변경했습니다.')} />
            <Slider label="결제 처리 지연" value={payment.artificialDelayMs} max={15000} unit="ms"
              onCommit={(artificialDelayMs) => change(() => updatePaymentChaos({ ...payment, artificialDelayMs }),
                '결제 처리 지연을 변경했습니다.')} />
          </>}
        </ServiceCard>

        <ServiceCard service="inventory" group="inventory-group" state={state.inventory} busy={busy} change={change}
          active={Boolean(inventory && (!inventory.idempotencyEnabled || inventory.forceOutOfStock || inventory.artificialDelayMs > 0))}>
          {inventory && <>
            <Toggle label="Idempotency" checked={inventory.idempotencyEnabled} active={!inventory.idempotencyEnabled}
              onChange={(idempotencyEnabled) => change(() => updateInventoryChaos({ ...inventory, idempotencyEnabled }),
                '재고 Idempotency 설정을 변경했습니다.')} />
            <Toggle label="강제 품절" checked={inventory.forceOutOfStock} active={inventory.forceOutOfStock}
              onChange={(forceOutOfStock) => change(() => updateInventoryChaos({ ...inventory, forceOutOfStock }),
                '강제 품절 설정을 변경했습니다.')} />
            <Slider label="재고 처리 지연" value={inventory.artificialDelayMs} max={15000} unit="ms"
              onCommit={(artificialDelayMs) => change(() => updateInventoryChaos({ ...inventory, artificialDelayMs }),
                '재고 처리 지연을 변경했습니다.')} />
          </>}
        </ServiceCard>
      </div>
    </Panel>
  )
}

function ServiceCard({ service, group, state, active, busy, change, children }: {
  service: ConsumerService
  group: string
  state?: { up: boolean; consumerState: ConsumerState }
  active: boolean
  busy: boolean
  change: ServiceControlsProps['change']
  children: ReactNode
}) {
  const paused = state?.consumerState === 'PAUSED'
  const overridden = active || paused
  const status = !state ? '상태 확인 중' : !state.up ? '연결 끊김' : overridden ? 'Chaos 활성' : 'Production Safe'
  const color = !state ? 'text-slate-400' : !state.up ? 'text-rose-200' : overridden ? 'text-amber-200' : 'text-emerald-200'

  return (
    <article className={`min-w-0 rounded-lg border bg-slate-950/60 p-4 ${state?.up && overridden
      ? 'border-amber-400/40' : 'border-slate-800'}`}>
      <header className="mb-3 flex flex-wrap items-center justify-between gap-1">
        <h3 className="font-mono text-sm text-slate-100">{service}-service</h3>
        <span className={`text-xs font-medium ${color}`}>{status}</span>
      </header>
      <fieldset className="grid gap-3 disabled:opacity-60" disabled={busy || !state?.up}>
        <legend className="sr-only">{service}-service 장애 설정</legend>
        {children}
        <div className="space-y-2 border-t border-slate-800 pt-3">
          <div className="flex flex-wrap justify-between gap-1 font-mono text-xs text-slate-400">
            <span>{group}</span>
            <span className={state?.up && paused ? 'text-amber-200' : ''}>{state?.up ? state.consumerState : '—'}</span>
          </div>
          <div className="flex flex-wrap gap-2">
            <button type="button" className="action-button" disabled={paused}
              onClick={() => change(() => controlConsumer(service, 'pause'), `${group}을 일시중지했습니다.`)}>Pause</button>
            <button type="button" className="action-button" disabled={!paused}
              onClick={() => change(() => controlConsumer(service, 'resume'), `${group}을 재개했습니다.`)}>Resume</button>
          </div>
        </div>
      </fieldset>
    </article>
  )
}

function Toggle({ label, checked, active, onChange }: {
  label: string
  checked: boolean
  active: boolean
  onChange: (checked: boolean) => void
}) {
  return (
    <label className={`flex cursor-pointer items-center justify-between gap-2 text-sm ${active ? 'text-amber-200' : ''}`}>
      {label}
      <span className="flex items-center gap-2">
        <input type="checkbox" role="switch" className="size-4 accent-teal-400" checked={checked}
          onChange={(event) => onChange(event.target.checked)} />
        <span className="w-7 font-mono text-xs" aria-hidden>{checked ? 'ON' : 'OFF'}</span>
      </span>
    </label>
  )
}

function Slider({ label, value, max, unit, onCommit }: {
  label: string
  value: number
  max: number
  unit: string
  onCommit: (value: number) => void
}) {
  const [draft, setDraft] = useState<number>()
  const pending = useRef<number | undefined>(undefined)

  function clearDraft() {
    pending.current = undefined
    setDraft(undefined)
  }

  function commit() {
    const next = pending.current
    clearDraft()
    if (next !== undefined && next !== value) onCommit(next)
  }

  return (
    <label className={`grid gap-1 text-sm ${(draft ?? value) > 0 ? 'text-amber-200' : ''}`}>
      <span className="flex justify-between gap-2">{label}<span className="counter">{draft ?? value}{unit}</span></span>
      <input type="range" min={0} max={max} step={1} value={draft ?? value} className="w-full accent-teal-400"
        aria-valuetext={`${draft ?? value}${unit}`} onChange={(event) => {
          pending.current = event.target.valueAsNumber
          setDraft(event.target.valueAsNumber)
        }} onPointerUp={commit} onPointerCancel={clearDraft} onKeyUp={commit} onBlur={commit} />
    </label>
  )
}
