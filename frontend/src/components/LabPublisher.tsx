import { useState } from 'react'
import { Package, Repeat2, TriangleAlert, Zap } from 'lucide-react'
import { burstOrders, createAndCancelOrder, createOrder, injectDuplicate, injectPoisonPill } from '../api/client'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { KeyStrategy } from '../types/contracts'
import { Panel } from './Panel'

const products = ['SKU-KEYBOARD', 'SKU-MONITOR', 'SKU-LIMITED']
const keyStrategies: { value: KeyStrategy; label: string }[] = [
  { value: 'ORDER_ID', label: '주문별 순서 보장' },
  { value: 'CUSTOMER_ID', label: '고객별 이벤트 그룹화' },
  { value: 'FIXED_KEY', label: '단일 Partition에 집중' },
  { value: 'NULL', label: '키 없이 발행' },
]

const inputClass = 'w-full min-w-0 rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100'
const labelClass = 'grid gap-1.5 text-sm text-slate-300'

export function LabPublisher({ busy, run }: {
  busy: boolean
  run: (action: () => Promise<string>) => Promise<void>
}) {
  const [productCode, setProductCode] = useState(products[0])
  const [quantityText, setQuantity] = useState('1')
  const [customerId, setCustomerId] = useState('lab-customer')
  const [keyStrategy, setKeyStrategy] = useState<KeyStrategy>('ORDER_ID')
  const [countText, setCount] = useState('20')
  const [intervalText, setInterval] = useState('0')
  const [rawPayload, setRawPayload] = useState('{"invalid":')
  const [poisonKey, setPoisonKey] = useState('')
  const [eventId, setEventId] = useState('')
  const events = useObservatoryStore((state) => state.events)
  const recentEvents = [...new Map(events.filter((event) => event.eventId).slice().reverse()
    .map((event) => [event.eventId, event])).values()].reverse()

  const quantity = Number(quantityText)
  const count = Number(countText)
  const intervalMs = Number(intervalText)
  const validQuantity = Number.isInteger(quantity) && quantity >= 1 && quantity <= 2_147_483_647
  const validBurst = Number.isInteger(count) && count >= 1 && count <= 200 &&
    intervalText !== '' && Number.isInteger(intervalMs) && intervalMs >= 0 && intervalMs <= 500
  const orderParams = { productCode, quantity, keyStrategy }

  return (
    <Panel title="커스텀 메시지 발행 (Publisher)" subtitle="주문과 장애 메시지를 발행하고 Partition별 흐름을 비교하세요.">
      <form className="space-y-4 p-5" onSubmit={(event) => {
        event.preventDefault()
        if (busy || !validQuantity || !customerId.trim()) return
        void run(async () => {
          const order = await createOrder({ ...orderParams, customerId: customerId.trim(), amount: 150000 * quantity })
          const delivery = order.published ? '발행 완료' : order.outboxUsed ? 'Outbox 발행 대기' : '미발행'
          return `주문 ${order.orderId} · ${delivery}`
        })
      }}>
        <fieldset disabled={busy} className="grid gap-3 sm:grid-cols-3">
          <legend className="sr-only">주문 정보</legend>
          <label className={labelClass}>상품
            <select className={inputClass} value={productCode} onChange={(event) => setProductCode(event.target.value)}>
              {products.map((product) => <option key={product}>{product}</option>)}
            </select>
          </label>
          <label className={labelClass}>수량
            <input className={inputClass} type="number" min={1} max={2147483647} required
              value={quantityText} onChange={(event) => setQuantity(event.target.value)} />
          </label>
          <label className={labelClass}>고객 ID
            <input className={inputClass} required value={customerId} onChange={(event) => setCustomerId(event.target.value)} />
          </label>
        </fieldset>
        <fieldset disabled={busy}>
          <legend className="mb-2 text-sm text-slate-300">Partition Key 전략</legend>
          <div className="grid gap-2 sm:grid-cols-2">
            {keyStrategies.map(({ value, label }) => (
              <label key={value} className={`flex cursor-pointer items-center gap-3 rounded-md border p-3 ${keyStrategy === value
                ? 'border-teal-400/60 bg-teal-400/10' : 'border-slate-800 bg-slate-950/60'}`}>
                <input name="keyStrategy" type="radio" value={value} checked={keyStrategy === value}
                  onChange={() => setKeyStrategy(value)} className="accent-teal-400" />
                <span>
                  <code className="block text-sm text-teal-200">{value}</code>
                  <span className="text-xs text-slate-400">{label}</span>
                </span>
              </label>
            ))}
          </div>
        </fieldset>
        <fieldset disabled={busy} className="grid gap-3 sm:grid-cols-2">
          <legend className="sr-only">Burst 설정</legend>
          <label className={labelClass}>Burst 건수 (1–200)
            <input className={inputClass} type="number" min={1} max={200}
              value={countText} onChange={(event) => setCount(event.target.value)} />
          </label>
          <label className={labelClass}>발행 간격 (0–500ms)
            <input className={inputClass} type="number" min={0} max={500}
              value={intervalText} onChange={(event) => setInterval(event.target.value)} />
          </label>
        </fieldset>
        <div className="flex flex-wrap gap-2">
          <button type="submit" formNoValidate className="action-button" disabled={busy || !validQuantity || !customerId.trim()}>
            <Package size={16} aria-hidden /> 단건 주문
          </button>
          <button type="button" className="action-button" disabled={busy || !validBurst} onClick={() => void run(async () => {
            await burstOrders({ count, intervalMs, productCode, keyStrategy })
            return `${count}건 Burst 요청 완료`
          })}><Zap size={16} aria-hidden /> Burst 주문</button>
          <button type="button" className="action-button" disabled={busy || !validQuantity} onClick={() => void run(async () => {
            const order = await createAndCancelOrder(orderParams)
            return `주문 ${order.orderId} 생성 및 즉시 취소 요청 완료`
          })}>생성 후 즉시 취소</button>
        </div>
        <p className="text-xs text-slate-400">고객 ID는 단건 주문에, 수량은 단건 및 생성·취소 실험에 적용됩니다.</p>
      </form>

      <section className="space-y-3 border-t border-slate-800 p-5">
        <h3 className="font-medium text-slate-100">장애 메시지 주입</h3>
        <div className="grid gap-4 md:grid-cols-2">
          <form className="space-y-3 rounded-lg border border-slate-800 bg-slate-950/60 p-4" onSubmit={(event) => {
            event.preventDefault()
            if (busy || !rawPayload.length) return
            void run(async () => {
              await injectPoisonPill({ targetTopic: 'order.events', key: poisonKey || null, rawPayload })
              return 'Poison Pill을 order.events에 발행했습니다.'
            })
          }}>
            <label className={labelClass}>Raw Poison Pill JSON
              <textarea className={inputClass + ' font-mono'} rows={3} required spellCheck={false}
                disabled={busy} value={rawPayload} onChange={(event) => setRawPayload(event.target.value)} />
            </label>
            <label className={labelClass}>메시지 Key
              <input className={inputClass} disabled={busy} placeholder="비워 두면 null" value={poisonKey}
                onChange={(event) => setPoisonKey(event.target.value)} />
            </label>
            <button type="submit" className="action-button" disabled={busy || !rawPayload.length}>
              <TriangleAlert size={16} aria-hidden /> Poison Pill 주입
            </button>
          </form>
          <form className="space-y-3 rounded-lg border border-slate-800 bg-slate-950/60 p-4" onSubmit={(event) => {
            event.preventDefault()
            if (busy || !eventId.trim()) return
            void run(async () => {
              await injectDuplicate(eventId.trim())
              return `이벤트 ${eventId.trim()}를 동일한 ID로 다시 발행했습니다.`
            })
          }}>
            <label className={labelClass}>최근 관측 이벤트
              <select className={inputClass} disabled={busy || !recentEvents.length}
                value={recentEvents.some((event) => event.eventId === eventId) ? eventId : ''}
                onChange={(event) => setEventId(event.target.value)}>
                <option value="">{recentEvents.length ? '이벤트 선택' : '관측 이벤트 없음'}</option>
                {recentEvents.map((event) => (
                  <option key={event.eventId} value={event.eventId}>{event.eventType} · {event.eventId}</option>
                ))}
              </select>
            </label>
            <label className={labelClass}>이벤트 ID 직접 입력
              <input className={inputClass + ' font-mono'} disabled={busy} required value={eventId}
                onChange={(event) => setEventId(event.target.value)} />
            </label>
            <button type="submit" className="action-button" disabled={busy || !eventId.trim()}>
              <Repeat2 size={16} aria-hidden /> 중복 전달 주입
            </button>
          </form>
        </div>
      </section>
    </Panel>
  )
}
