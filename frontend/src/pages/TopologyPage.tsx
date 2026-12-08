import { useEffect, useRef, useState } from 'react'
import { Package, Radio, RotateCcw, TriangleAlert, X, Zap } from 'lucide-react'
import { burstOrders, createOrder, fetchRecentEvents, injectPoisonPill, resetLab } from '../api/client'
import { Panel } from '../components/Panel'
import { TopologyCanvas } from '../components/TopologyCanvas'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { KeyStrategy, ObservedEvent } from '../types/contracts'
import { getMessageFlow, pulseColors, type PulseTone } from '../types/topology'

const products = ['SKU-KEYBOARD', 'SKU-MONITOR', 'SKU-LIMITED'] as const
const keyStrategies: KeyStrategy[] = ['ORDER_ID', 'CUSTOMER_ID', 'FIXED_KEY', 'NULL']
const legend: Record<PulseTone, string> = {
  normal: '정상', retry: '재시도', error: 'DLT · 오류', compensation: '보상',
}
const timeFormat = new Intl.DateTimeFormat('ko-KR', { timeStyle: 'medium' })

function QuickActions() {
  const [productCode, setProductCode] = useState<string>(products[0])
  const [keyStrategy, setKeyStrategy] = useState<KeyStrategy>('ORDER_ID')
  const [busy, setBusy] = useState(false)
  const [notice, setNotice] = useState<{ error: boolean; text: string }>()
  const resetStore = useObservatoryStore((state) => state.resetStore)

  async function run(action: () => Promise<string>) {
    setBusy(true)
    setNotice(undefined)
    try {
      setNotice({ error: false, text: await action() })
    } catch (error) {
      setNotice({ error: true, text: error instanceof Error ? error.message : '요청에 실패했습니다.' })
    } finally {
      setBusy(false)
    }
  }

  return (
    <Panel title="빠른 실행">
      <div className="flex flex-wrap items-end gap-3 px-5 py-4">
        <label className="grid gap-1.5 text-xs text-slate-300">
          상품
          <select value={productCode} onChange={(event) => setProductCode(event.target.value)}
            disabled={busy} className="action-button counter">
            {products.map((product) => <option key={product}>{product}</option>)}
          </select>
        </label>
        <label className="grid gap-1.5 text-xs text-slate-300">
          KeyStrategy
          <select value={keyStrategy} onChange={(event) => {
            const strategy = keyStrategies.find((key) => key === event.target.value)
            if (strategy) setKeyStrategy(strategy)
          }} disabled={busy} className="action-button counter">
            {keyStrategies.map((strategy) => <option key={strategy}>{strategy}</option>)}
          </select>
        </label>
        <button type="button" disabled={busy} className="action-button" onClick={() => void run(async () => {
          const order = await createOrder({ customerId: 'lab-customer', productCode, quantity: 1, amount: 150000, keyStrategy })
          const delivery = order.published ? '발행 완료' : order.outboxUsed ? 'Outbox 발행 대기' : '미발행'
          return `주문 ${order.orderId} · ${delivery}`
        })}><Package size={15} aria-hidden="true" /> 단건 주문</button>
        <button type="button" disabled={busy} className="action-button" onClick={() => void run(async () => {
          await burstOrders({ count: 20, productCode, keyStrategy, intervalMs: 0 })
          return '20건 Burst 요청이 완료되었습니다.'
        })}><Zap size={15} aria-hidden="true" /> 20건 Burst</button>
        <button type="button" disabled={busy} className="action-button" onClick={() => void run(async () => {
          await injectPoisonPill({ targetTopic: 'order.events', key: null, rawPayload: '{"invalid":' })
          return 'Poison Pill 발행 요청이 완료되었습니다.'
        })}><TriangleAlert size={15} aria-hidden="true" /> Poison Pill</button>
        <button type="button" disabled={busy} className="action-button" onClick={() => {
          if (!window.confirm('실험 데이터와 설정을 초기화할까요?')) return
          void run(async () => {
            await resetLab()
            resetStore()
            return '실험 데이터 초기화가 완료되었습니다.'
          })
        }}><RotateCcw size={15} aria-hidden="true" /> Reset Lab</button>
        {busy && <span className="py-2 text-sm text-slate-400" role="status">요청 처리 중…</span>}
        {notice && <div role={notice.error ? 'alert' : 'status'}
          className={`basis-full break-all rounded-md border px-3 py-2 text-sm ${notice.error
            ? 'border-rose-400/30 bg-rose-400/10 text-rose-200'
            : 'border-emerald-400/30 bg-emerald-400/10 text-emerald-200'}`}>
          {notice.text}
        </div>}
      </div>
    </Panel>
  )
}

function formatPayload(raw?: string) {
  if (raw == null) return '수신된 Payload가 없습니다.'
  try {
    const payload: unknown = JSON.parse(raw)
    return JSON.stringify(payload, null, 2)
  } catch {
    return raw
  }
}

function EventDrawer({ event, onClose }: { event: ObservedEvent; onClose: () => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [details, setDetails] = useState<ObservedEvent>()
  const needsDetails = event.payloadRaw == null || event.headers == null

  useEffect(() => {
    const panel = dialog.current
    panel?.showModal()
    return () => panel?.close()
  }, [])

  useEffect(() => {
    if (!needsDetails) return
    const controller = new AbortController()
    void fetchRecentEvents(500, controller.signal).then((events) => {
      if (!controller.signal.aborted) setDetails(events.find(({ id }) => id === event.id))
    }).catch(() => {})
    return () => controller.abort()
  }, [event.id, needsDetails])

  const headers = event.headers ?? details?.headers
  return (
    <dialog ref={dialog} onCancel={onClose} aria-labelledby="event-drawer-title"
      className="fixed inset-y-0 right-0 left-auto m-0 h-dvh max-h-none w-full max-w-lg border-l border-slate-700 bg-slate-900 p-0 text-slate-100 shadow-2xl backdrop:bg-slate-950/70">
      <div className="sticky top-0 flex items-start justify-between gap-4 border-b border-slate-700 bg-slate-900 p-5">
        <div className="min-w-0">
          <h2 id="event-drawer-title" className="text-lg font-semibold">이벤트 검사</h2>
          <p className="counter mt-1 break-all text-xs text-teal-300">{event.topic} · P{event.partition}@{event.offset} · {event.eventType}</p>
        </div>
        <button type="button" onClick={onClose} className="action-button" aria-label="이벤트 검사 닫기"><X size={18} /></button>
      </div>
      <div className="space-y-5 p-5">
        <div>
          <h3 className="text-sm font-semibold">Payload</h3>
          <pre className="mt-2 whitespace-pre-wrap break-all rounded-lg bg-slate-950 p-4 text-xs">{formatPayload(event.payloadRaw ?? details?.payloadRaw)}</pre>
        </div>
        <div>
          <h3 className="text-sm font-semibold">Headers</h3>
          <pre className="mt-2 whitespace-pre-wrap break-all rounded-lg bg-slate-950 p-4 text-xs">{headers ? JSON.stringify(headers, null, 2) : '수신된 Headers가 없습니다.'}</pre>
        </div>
      </div>
    </dialog>
  )
}

function EventFeed() {
  const events = useObservatoryStore((state) => state.events)
  const latestDlt = useObservatoryStore((state) => state.latestDltRecord)
  const latestAnomaly = useObservatoryStore((state) => state.anomalies[0])
  const [selected, setSelected] = useState<ObservedEvent>()
  const selectedEvent = selected && (events.find(({ id }) => id === selected.id) ?? selected)

  return (
    <Panel title="실시간 이벤트 스트림" actions={<span className="status-pill counter">{events.length} / 500</span>}>
      {(latestDlt || latestAnomaly) && <div className="grid gap-1 border-b border-slate-800 px-5 py-3 text-xs">
        {latestDlt && <p className="break-all text-rose-300">DLT · {latestDlt.dltTopic} · {latestDlt.exceptionMessage}</p>}
        {latestAnomaly && <p className="break-all text-amber-300">{latestAnomaly.severity} · {latestAnomaly.summary}</p>}
      </div>}
      {events.length ? (
        <div className="max-h-96 overflow-auto">
          <table className="data-table">
            <thead className="sticky top-0 bg-slate-900">
              <tr>{['Topic', 'Partition@Offset', 'Key', 'Event Type', 'Trace ID', '관측 시각'].map(
                (heading) => <th key={heading} scope="col">{heading}</th>,
              )}</tr>
            </thead>
            <tbody className="counter">
              {events.map((event) => (
                <tr key={event.id} onClick={() => setSelected(event)} className="cursor-pointer hover:bg-slate-800/70">
                  <td><button type="button" onClick={(click) => {
                    click.stopPropagation()
                    setSelected(event)
                  }} aria-label={`${event.topic} P${event.partition}@${event.offset} 이벤트 검사`}
                    className="text-left text-teal-300 underline decoration-teal-300/40 underline-offset-4">
                    {event.topic}
                  </button></td>
                  <td>P{event.partition}@{event.offset}</td>
                  <td>{event.key ?? 'null'}</td>
                  <td style={{ color: pulseColors[getMessageFlow(event).tone] }}>{event.eventType}</td>
                  <td>{event.traceId || '—'}</td>
                  <td><time dateTime={event.observedAt}>{Number.isFinite(Date.parse(event.observedAt))
                    ? timeFormat.format(new Date(event.observedAt)) : event.observedAt}</time></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      ) : (
        <div className="empty-state"><Radio className="mx-auto mb-3 text-slate-500" size={22} aria-hidden="true" />수신된 이벤트가 없습니다.</div>
      )}
      {selectedEvent && <EventDrawer key={selectedEvent.id} event={selectedEvent} onClose={() => setSelected(undefined)} />}
    </Panel>
  )
}

export function TopologyPage() {
  const labRevision = useObservatoryStore((state) => state.labRevision)
  return (
    <div className="space-y-5">
      <QuickActions />
      <Panel title="Live Topology" actions={
        <ul aria-label="메시지 흐름 범례" className="flex flex-wrap gap-3 text-xs text-slate-300">
          {(Object.keys(legend) as PulseTone[]).map((tone) => (
            <li key={tone} className="flex items-center gap-1.5">
              <span className="size-2 rounded-full" style={{ backgroundColor: pulseColors[tone] }} />
              {legend[tone]}
            </li>
          ))}
        </ul>
      }>
        <TopologyCanvas />
      </Panel>
      <EventFeed key={labRevision} />
    </div>
  )
}
