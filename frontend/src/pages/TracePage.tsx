import { useState, type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import { RefreshCw, Search } from 'lucide-react'
import { fetchAnomalies, fetchDbStateSnapshot, fetchDltRecords, fetchRecentEvents, fetchTrace } from '../api/client'
import { Panel } from '../components/Panel'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { AnomalyRecord, ObservedEvent } from '../types/contracts'

const schemaTabs = ['order_svc', 'payment_svc', 'inventory_svc', 'observatory_svc'] as const

function JsonBlock({ value }: { value: unknown }) {
  return <pre className="max-h-72 overflow-auto whitespace-pre-wrap break-all rounded bg-slate-950 p-3 text-xs text-slate-300">{JSON.stringify(value, null, 2) ?? '—'}</pre>
}

function decodePayload(raw?: string) {
  if (raw == null) return undefined
  try {
    return JSON.parse(raw) as unknown
  } catch {
    return raw
  }
}

function Waterfall({ events }: { events: ObservedEvent[] }) {
  const sorted = [...events].sort((left, right) =>
    Date.parse(left.observedAt) - Date.parse(right.observedAt) || left.id - right.id)
  const start = Date.parse(sorted[0].observedAt)
  return (
    <ol className="mx-6 mb-5 space-y-4 border-l border-slate-700 pl-5">
      {sorted.map((event) => (
        <li key={event.id} className="relative space-y-2 rounded-lg border border-slate-800 p-3">
          <span className="absolute top-5 -left-6 size-2 rounded-full bg-teal-400" aria-hidden="true" />
          <div className="flex flex-wrap items-center gap-2">
            <span className="counter text-sm text-teal-300">+{Date.parse(event.observedAt) - start} ms</span>
            <span className="status-pill">{event.eventType}</span>
            <span className="counter break-all text-xs">{event.topic} · P{event.partition}@{event.offset}</span>
          </div>
          <p className="counter break-all text-xs text-slate-400">{event.producer} · Key {event.key ?? 'null'}</p>
          <details className="text-sm">
            <summary className="cursor-pointer text-sky-300">Payload · Headers</summary>
            <div className="mt-2 grid gap-3 md:grid-cols-2">
              <div className="min-w-0"><h3 className="mb-1 text-xs">Payload</h3><JsonBlock value={decodePayload(event.payloadRaw)} /></div>
              <div className="min-w-0"><h3 className="mb-1 text-xs">Headers</h3><JsonBlock value={event.headers} /></div>
            </div>
          </details>
        </li>
      ))}
    </ol>
  )
}

function StateTable({ title, columns, rows }: {
  title: string
  columns: string[]
  rows: { key: string | number; cells: ReactNode[] }[]
}) {
  return (
    <section className="min-w-0 space-y-2">
      <h3 className="counter text-sm font-semibold">{title}</h3>
      {rows.length === 0 ? <p className="text-sm text-slate-400">표시할 행이 없습니다.</p> : (
        <div className="max-h-72 overflow-auto rounded-lg border border-slate-800">
          <table className="data-table" aria-label={title}>
            <thead className="sticky top-0 bg-slate-900"><tr>{columns.map((label) => <th key={label} scope="col">{label}</th>)}</tr></thead>
            <tbody>{rows.map(({ key, cells }) => <tr key={key}>{cells.map((cell, index) => <td key={columns[index]}>{cell}</td>)}</tr>)}</tbody>
          </table>
        </div>
      )}
    </section>
  )
}

function StockBar({ available, reserved }: { available: number; reserved: number }) {
  const share = available + reserved > 0 ? available / (available + reserved) : 0
  return (
    <div className="min-w-32 space-y-1">
      <p className="counter text-xs">가용 {available} · 예약 {reserved}</p>
      <div className="h-2 overflow-hidden rounded bg-amber-700/50" aria-hidden="true">
        <div className="h-full bg-teal-400" style={{ width: `${share * 100}%` }} />
      </div>
    </div>
  )
}

function DbInspector() {
  const [schema, setSchema] = useState<(typeof schemaTabs)[number]>('order_svc')
  const [autoRefresh, setAutoRefresh] = useState(false)
  const revision = useObservatoryStore((state) => state.labRevision)
  const liveEvents = useObservatoryStore((state) => state.events)
  const liveAnomalies = useObservatoryStore((state) => state.anomalies)
  const db = useQuery({
    queryKey: ['db-state', revision],
    queryFn: ({ signal }) => fetchDbStateSnapshot(signal),
    refetchInterval: autoRefresh ? 3000 : false,
  })
  const observing = schema === 'observatory_svc'
  const latestDlt = useObservatoryStore((state) => state.latestDltRecord)
  const observatory = useQuery({
    queryKey: ['observatory-db-state', revision],
    queryFn: async ({ signal }) => {
      const [events, anomalies] = await Promise.all([
        fetchRecentEvents(50, signal), fetchAnomalies(50, signal),
      ])
      return { events, anomalies }
    },
    enabled: observing,
    refetchInterval: autoRefresh ? 3000 : false,
  })
  const dlt = useQuery({
    queryKey: ['observatory-dlt-state', revision],
    queryFn: ({ signal }) => fetchDltRecords('ALL', signal),
    enabled: observing,
    refetchInterval: autoRefresh ? 3000 : false,
    retry: false,
  })
  const dltRows = [...new Map([
    ...(latestDlt ? [{ ...latestDlt, status: 'PENDING' as const }] : []),
    ...(dlt.data ?? []),
  ].map((record) => [record.id, record])).values()].sort((left, right) => right.id - left.id)
  const current = observing ? observatory : db
  function refresh() {
    void current.refetch()
    if (observing) void dlt.refetch()
  }
  const data = db.data
  const paymentCounts = new Map<string, number>()
  for (const { orderId } of data?.payments ?? []) {
    paymentCounts.set(orderId, (paymentCounts.get(orderId) ?? 0) + 1)
  }
  const records = observatory.data
  const observedEvents = [...new Map([...liveEvents, ...records?.events ?? []].map((event) => [event.id, event])).values()]
    .sort((left, right) => right.id - left.id).slice(0, 50)
  const observedAnomalies = [...new Map([...liveAnomalies, ...records?.anomalies ?? []].map((anomaly) => [anomaly.id, anomaly])).values()]
    .sort((left, right) => right.id - left.id).slice(0, 50)
  return (
    <Panel title="DB State Inspector" subtitle="서비스별 스키마와 최근 테이블 행"
      actions={<div className="flex flex-wrap items-center gap-3">
        <label className="flex items-center gap-2 text-sm"><input type="checkbox" checked={autoRefresh} onChange={(event) => setAutoRefresh(event.target.checked)} />3초 자동 새로고침</label>
        <button className="action-button" type="button" disabled={current.isFetching || (observing && dlt.isFetching)} onClick={refresh}>
          <RefreshCw size={14} aria-hidden="true" />새로고침
        </button>
      </div>}>
      <div role="group" aria-label="서비스 스키마" className="flex flex-wrap gap-2 border-b border-slate-800 px-5 py-4">
        {schemaTabs.map((name) => (
          <button type="button" key={name} aria-pressed={schema === name} aria-controls="db-schema"
            onClick={() => setSchema(name)} className={`action-button ${schema === name ? 'border-teal-400/50 text-teal-200' : ''}`}>
            <code>{name}</code>
          </button>
        ))}
      </div>
      <div id="db-schema" className="space-y-5 p-5">
        {current.isPending && !current.isError && <p role="status" className="text-sm text-slate-400">DB 상태 조회 중…</p>}
        {current.isError && <p role="alert" className="text-sm text-rose-300">{current.error.message}</p>}
        {schema === 'order_svc' && data && <>
          <StateTable title="orders" columns={['Order ID', '고객', '상품', '수량', '금액', '상태', 'Trace ID']}
            rows={data.orders.map((row) => ({ key: row.id, cells: [row.id, row.customerId, row.productCode, row.quantity, row.amount, row.status, row.traceId] }))} />
          <StateTable title="outbox_events" columns={['Event ID', 'Order ID', 'Topic', '이벤트', '상태', '재시도', '마지막 오류']}
            rows={data.outboxEvents.map((row) => ({ key: row.id, cells: [row.eventId, row.aggregateId, row.topic, row.eventType, row.status, row.retryCount, row.lastError ?? '—'] }))} />
        </>}
        {schema === 'payment_svc' && data && <>
          <StateTable title="payments" columns={['Order ID', 'Event ID', '금액', '상태', '실패 사유']}
            rows={data.payments.map((row) => ({
              key: row.id,
              cells: [<span>{row.orderId} {(paymentCounts.get(row.orderId) ?? 0) > 1 && <span className="status-pill border-rose-500/50 text-rose-300">중복 Order ID</span>}</span>,
                row.eventId, row.amount, row.status, row.failureReason ?? '—'],
            }))} />
          <StateTable title="processed_events" columns={['Event ID', 'Consumer Group', '처리 시각']}
            rows={data.paymentProcessedEvents.map((row) => ({ key: JSON.stringify([row.eventId, row.consumerGroup]), cells: [row.eventId, row.consumerGroup, row.processedAt] }))} />
        </>}
        {schema === 'inventory_svc' && data && <>
          <StateTable title="inventory_items" columns={['상품 코드', '상품', '재고', '수정 시각']}
            rows={data.inventoryItems.map((row) => ({ key: row.productCode, cells: [row.productCode, row.productName,
              <StockBar available={row.availableQty} reserved={row.reservedQty} />, row.updatedAt] }))} />
          <StateTable title="inventory_reservations" columns={['Order ID', '상품 코드', '수량', '상태', '수정 시각']}
            rows={data.inventoryReservations.map((row) => ({ key: JSON.stringify([row.orderId, row.productCode]), cells: [row.orderId, row.productCode, row.quantity, row.status, row.updatedAt] }))} />
        </>}
        {observing && <>
          <StateTable title="observed_events" columns={['이벤트', 'Topic', 'Partition / Offset', 'Trace ID', '관측 시각']}
            rows={observedEvents.map((row) => ({ key: row.id, cells: [row.eventType, row.topic, `P${row.partition}@${row.offset}`, row.traceId ?? '—', row.observedAt] }))} />
          {dlt.isError && <p role="status" className="text-sm text-slate-400">DLT 이력 조회 실패 · {dlt.error.message}</p>}
          <StateTable title="dlt_records" columns={['Topic', 'Trace ID', '예외', '상태', '적재 시각']}
            rows={dltRows.map((row) => ({ key: row.id, cells: [row.dltTopic, row.traceId ?? '—', row.exceptionClass, row.status, row.createdAt] }))} />
          <StateTable title="anomalies" columns={['이상 유형', '심각도', 'Trace ID', '감지 시각']}
            rows={observedAnomalies.map((row) => ({ key: row.id, cells: [row.anomalyType, row.severity, row.traceId ?? '—', row.detectedAt] }))} />
        </>}
      </div>
    </Panel>
  )
}

function AnomalyFeed({ anomalies, loadTrace }: {
  anomalies: AnomalyRecord[]
  loadTrace: (id: string) => void
}) {
  const latest = anomalies[0]
  const latestId = latest?.traceId ?? latest?.orderId
  return (
    <Panel title="이상 징후 (Anomaly)">
      {latest ? <>
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-rose-500/30 bg-rose-950/30 px-5 py-3">
          <p role="status" className="break-words text-sm text-rose-200">최근 경보 · {latest.severity} · {latest.summary}</p>
          {latestId && <button type="button" className="action-button" onClick={() => loadTrace(latestId)}>Trace 보기</button>}
        </div>
        <ul className="max-h-80 divide-y divide-slate-800 overflow-y-auto">
          {anomalies.map((anomaly) => {
            const id = anomaly.traceId ?? anomaly.orderId
            return (
              <li key={anomaly.id} className="flex flex-wrap items-center justify-between gap-2 px-5 py-3">
                <div className="min-w-0 space-y-1">
                  <p className="counter break-all text-xs text-rose-300">{anomaly.severity} · {anomaly.anomalyType}</p>
                  <p className="break-words text-sm">{anomaly.summary}</p>
                  <p className="counter break-all text-xs text-slate-400">{anomaly.serviceName} · {anomaly.detectedAt}</p>
                </div>
                {id && <button type="button" className="action-button max-w-full break-all" onClick={() => loadTrace(id)}>{id}</button>}
              </li>
            )
          })}
        </ul>
      </> : <p className="empty-state">수신한 이상 징후가 없습니다.</p>}
    </Panel>
  )
}

export function TracePage() {
  const [input, setInput] = useState('')
  const [query, setQuery] = useState('')
  const events = useObservatoryStore((state) => state.events)
  const anomalies = useObservatoryStore((state) => state.anomalies)
  const revision = useObservatoryStore((state) => state.labRevision)
  const trace = useQuery({
    queryKey: ['trace', revision, query],
    queryFn: ({ signal }) => fetchTrace(query, signal),
    enabled: query !== '',
  })
  const recent = [...new Set(events.flatMap(({ traceId, orderId }) =>
    [traceId, orderId].filter((id): id is string => Boolean(id))))].slice(0, 10)
  const related = [...new Map([...trace.data?.anomalies ?? [], ...anomalies].map((row) => [row.id, row])).values()]
    .sort((left, right) => Date.parse(right.detectedAt) - Date.parse(left.detectedAt) || right.id - left.id)
  function loadTrace(id: string) {
    const next = id.trim()
    if (!next) return
    setInput(next)
    if (query === next) void trace.refetch()
    else setQuery(next)
  }

  return (
    <div className="space-y-5">
      <AnomalyFeed anomalies={related} loadTrace={loadTrace} />
      <Panel title="Trace Waterfall" subtitle="traceId 또는 orderId로 주문의 이벤트 흐름 조회">
        <form className="flex flex-wrap gap-2 p-5" onSubmit={(event) => { event.preventDefault(); loadTrace(input) }}>
          <label className="min-w-48 flex-1">
            <span className="sr-only">traceId 또는 orderId</span>
            <input type="search" value={input} onChange={(event) => setInput(event.target.value)} placeholder="traceId 또는 orderId"
              className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm placeholder:text-slate-500" />
          </label>
          <button type="submit" disabled={!input.trim()} className="action-button"><Search size={15} aria-hidden="true" />검색</button>
        </form>
        {recent.length > 0 && <div aria-label="최근 주문 및 Trace" className="flex flex-wrap gap-2 px-5 pb-5">
          {recent.map((id) => <button key={id} type="button" aria-pressed={query === id}
            className="action-button counter max-w-full break-all py-1 text-xs" onClick={() => loadTrace(id)}>{id}</button>)}
        </div>}
        {query && trace.isFetching && <p role="status" className="px-5 pb-4 text-sm text-slate-400">Trace 조회 중…</p>}
        {query && trace.isError && <p role="alert" className="px-5 pb-4 text-sm text-rose-300">{trace.error.message}</p>}
        {trace.data && (trace.data.events.length > 0 ? <Waterfall events={trace.data.events} /> : <p className="empty-state">일치하는 이벤트가 없습니다.</p>)}
        {!query && <p className="empty-state">검색하거나 최근 주문 및 Trace를 선택하세요.</p>}
      </Panel>
      <DbInspector />
    </div>
  )
}
