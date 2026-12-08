import { useEffect, useState } from 'react'
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { RotateCw, X } from 'lucide-react'
import { fetchDltRecord, fetchDltRecords, replayDltBatch, replayDltRecord } from '../api/client'
import { refreshPendingDltCount } from '../api/useObservatoryStream'
import { Panel } from '../components/Panel'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { DltRecord, DltRecordStatus, DltReplayRequest } from '../types/contracts'

const filters = ['ALL', 'PENDING', 'REPLAYED'] as const
const dateTime = new Intl.DateTimeFormat('ko-KR', { dateStyle: 'short', timeStyle: 'medium' })
const fieldStyle = 'w-full rounded-md border border-slate-700 bg-slate-950 p-2 font-mono text-sm text-slate-100'
type StatusFilter = typeof filters[number]
type Replay = { id: number; body: DltReplayRequest } | { ids: number[] }

function location(record: DltRecord) {
  return `${record.originalTopic} · P${record.originalPartition}@${record.originalOffset}`
}

function formatDate(value?: string | null) {
  return value ? <time dateTime={value}>{dateTime.format(new Date(value))}</time> : '—'
}

function StatusBadge({ status }: { status: DltRecordStatus }) {
  return (
    <span className={`status-pill ${status === 'PENDING' ? 'text-amber-300' : 'text-emerald-300'}`}>
      {status}
    </span>
  )
}

function ReplayEditor({ record, busy, onReplay }: {
  record: DltRecord
  busy: boolean
  onReplay: (body: DltReplayRequest) => void
}) {
  const [payload, setPayload] = useState(record.payloadRaw ?? '')
  const [overrideKey, setOverrideKey] = useState('')
  let formatted: string | undefined
  try {
    const parsed: unknown = JSON.parse(payload)
    formatted = JSON.stringify(parsed, null, 2)
  } catch {
    // Preserve malformed payloads in the editor for repair.
  }
  const readOnly = record.status === 'REPLAYED'

  function fillSample() {
    const uuid = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/i
    const originalKey = record.messageKey ?? ''
    const orderId = uuid.test(originalKey) ? originalKey : crypto.randomUUID()
    setPayload(JSON.stringify({
      eventId: crypto.randomUUID(),
      traceId: record.traceId || `trc-${crypto.randomUUID()}`,
      eventType: 'ORDER_CREATED',
      schemaVersion: 1,
      occurredAt: new Date().toISOString(),
      producer: 'order-service',
      payload: { orderId, customerId: 'cust-001', productCode: 'SKU-KEYBOARD', quantity: 1,
        amount: 150000, keyStrategy: 'ORDER_ID' },
    }, null, 2))
    setOverrideKey(originalKey === orderId ? '' : orderId)
  }

  return (
    <form className="grid gap-4 p-5" onSubmit={(event) => {
      event.preventDefault()
      if (readOnly || busy || formatted === undefined) return
      onReplay({
        editedPayload: payload === record.payloadRaw ? undefined : payload,
        overrideKey: overrideKey === '' ? undefined : overrideKey,
      })
    }}>
      <dl className="grid gap-2 break-all text-sm">
        <div><dt className="text-slate-400">예외 클래스</dt><dd className="font-mono text-rose-300">{record.exceptionClass}</dd></div>
        <div><dt className="text-slate-400">예외 메시지</dt><dd className="whitespace-pre-wrap">{record.exceptionMessage}</dd></div>
        <div><dt className="text-slate-400">원본 위치</dt><dd className="font-mono">{location(record)}</dd></div>
        <div><dt className="text-slate-400">메시지 Key</dt><dd className="font-mono">{record.messageKey ?? '—'}</dd></div>
      </dl>
      <section className="min-w-0 overflow-x-auto">
        <h3 className="mb-2 text-sm font-semibold">Headers</h3>
        <table className="data-table whitespace-normal break-all text-left text-sm [&_td]:p-2 [&_th]:p-2">
          <thead><tr><th scope="col">Key</th><th scope="col">Value</th></tr></thead>
          <tbody>
            {Object.entries(record.headers ?? {}).map(([key, value]) => (
              <tr key={key}><th scope="row" className="font-mono">{key}</th><td className="font-mono">{value}</td></tr>
            ))}
            {!Object.keys(record.headers ?? {}).length && (
              <tr><td colSpan={2} className="empty-state">헤더가 없습니다.</td></tr>
            )}
          </tbody>
        </table>
      </section>
      <div className="grid gap-2">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <label htmlFor="dlt-payload" className="text-sm font-semibold">JSON Payload</label>
          <span role="status" className={`status-pill ${formatted === undefined ? 'text-rose-300' : 'text-emerald-300'}`}>
            {formatted === undefined ? 'JSON 문법 오류' : 'JSON 문법 유효'}
          </span>
        </div>
        <textarea id="dlt-payload" rows={12} spellCheck={false} value={payload} readOnly={readOnly || busy}
          onChange={(event) => setPayload(event.target.value)} className={fieldStyle} />
        <div className="flex flex-wrap gap-2">
          <button type="button" className="action-button" disabled={readOnly || busy || formatted === undefined}
            onClick={() => formatted !== undefined && setPayload(formatted)}>Format JSON</button>
          <button type="button" className="action-button" disabled={readOnly || busy}
            onClick={fillSample}>정상 ORDER_CREATED 샘플 채우기</button>
        </div>
      </div>
      <label className="grid gap-2 text-sm">
        Override Key (선택)
        <input className={fieldStyle} value={overrideKey} disabled={readOnly || busy}
          onChange={(event) => setOverrideKey(event.target.value)} placeholder="비워두면 원본 Key 사용" />
      </label>
      <button type="submit" className="action-button justify-self-start"
        disabled={readOnly || busy || formatted === undefined}>
        <RotateCw size={15} aria-hidden="true" />Replay Single
      </button>
    </form>
  )
}

export function DltConsolePage() {
  const labRevision = useObservatoryStore((state) => state.labRevision)
  return <DltConsole key={labRevision} labRevision={labRevision} />
}

function DltConsole({ labRevision }: { labRevision: number }) {
  const client = useQueryClient()
  const dltCount = useObservatoryStore((state) => state.dltCount)
  const [filter, setFilter] = useState<StatusFilter>('ALL')
  const [activeId, setActiveId] = useState<number>()
  const [checked, setChecked] = useState<number[]>([])
  const [toast, setToast] = useState<{ error: boolean; message: string }>()
  const listKey = ['observatory-dlt-state', labRevision] as const
  const detailKey = ['dlt-detail', labRevision] as const
  const list = useQuery({
    queryKey: listKey,
    queryFn: ({ signal }) => fetchDltRecords('ALL', signal),
  })
  const detail = useQuery({
    queryKey: [...detailKey, activeId],
    queryFn: ({ signal }) => {
      if (activeId === undefined) throw new Error('DLT 레코드를 선택하세요.')
      return fetchDltRecord(activeId, signal)
    },
    enabled: activeId !== undefined,
  })

  useEffect(() => {
    void client.invalidateQueries({ queryKey: ['observatory-dlt-state', labRevision] })
  }, [client, dltCount, labRevision])

  const refresh = () => Promise.all([
    client.invalidateQueries({ queryKey: listKey }),
    client.invalidateQueries({ queryKey: detailKey }),
    refreshPendingDltCount().catch(() => {}),
  ])

  const replay = useMutation({
    mutationFn: async (input: Replay) =>
      'ids' in input ? replayDltBatch(input.ids) : [await replayDltRecord(input.id, input.body)],
    onSuccess: (records) => {
      const state = useObservatoryStore.getState()
      if (state.labRevision !== labRevision) return
      const updated = new Map(records.map((record) => [record.id, record]))
      client.setQueryData<DltRecord[]>(listKey, (previous) =>
        previous?.map((record) => updated.get(record.id) ?? record))
      for (const record of records) client.setQueryData([...detailKey, record.id], record)
      state.setDltCount(Math.max(0, state.dltCount - records.length))
      setChecked((previous) => previous.filter((id) => !updated.has(id)))
      setToast({ error: false, message: `Replay 완료 · ${records.length}건` })
      return refresh()
    },
    onError: (error) => {
      setToast({ error: true, message: `Replay 실패 · ${error.message}` })
      if (useObservatoryStore.getState().labRevision === labRevision) return refresh()
    },
  })

  const rows = (list.data ?? []).filter((record) => filter === 'ALL' || record.status === filter)
  const selectedIds = rows.filter((record) => record.status === 'PENDING' && checked.includes(record.id))
    .map((record) => record.id)
  const detailRecord = detail.data

  function startReplay(input: Replay) {
    setToast(undefined)
    replay.mutate(input)
  }

  return (
    <div className="grid items-start gap-5 xl:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)]">
      <Panel title="DLT 레코드" subtitle="격리된 메시지와 원본 Kafka 위치"
        actions={<span className="status-pill text-amber-300">Pending <strong className="counter">{dltCount}</strong></span>}>
        <div className="flex flex-wrap items-center gap-2 border-b border-slate-800 px-5 py-3">
          <div role="group" aria-label="DLT 상태 필터" className="flex flex-wrap gap-2">
            {filters.map((status) => (
              <button key={status} type="button" aria-pressed={status === filter}
                className={`action-button ${status === filter ? 'border-teal-500 text-teal-200' : ''}`}
                onClick={() => { setFilter(status); setChecked([]) }}>{status}</button>
            ))}
          </div>
          <button type="button" className="action-button" disabled={list.isFetching || replay.isPending}
            onClick={() => void refresh()}><RotateCw size={15} aria-hidden="true" />새로고침</button>
          <button type="button" className="action-button" disabled={!selectedIds.length || replay.isPending}
            onClick={() => startReplay({ ids: selectedIds })}>Batch Replay Selected ({selectedIds.length})</button>
        </div>
        {selectedIds.length > 0 && <p className="px-5 pt-3 text-sm text-slate-400">일괄 Replay는 원본 Payload와 Key를 사용합니다.</p>}
        {list.isError && <p role="alert" className="px-5 py-3 text-sm text-rose-300">DLT 목록 조회 실패 · {list.error.message}</p>}
        <div className="overflow-x-auto">
          <table className="data-table text-left text-sm [&_td]:px-3 [&_td]:py-2 [&_th]:px-3 [&_th]:py-2">
            <thead>
              <tr>
                {['선택', 'ID', 'DLT Topic', '원본 위치', '예외', 'Trace ID', '상태', '시각'].map((heading) => (
                  <th key={heading} scope="col">{heading}</th>
                ))}
              </tr>
            </thead>
            <tbody>
              {rows.map((record) => (
                <tr key={record.id} onClick={() => setActiveId(record.id)}
                  className={`cursor-pointer ${activeId === record.id ? 'bg-teal-950/70' : 'hover:bg-slate-800/50'}`}>
                  <td onClick={(event) => event.stopPropagation()}>
                    {record.status === 'PENDING' && <input type="checkbox" aria-label={`DLT #${record.id} 일괄 선택`}
                      checked={checked.includes(record.id)} disabled={replay.isPending}
                      onChange={(event) => {
                        const selected = event.target.checked
                        setChecked((previous) => selected ? [...previous, record.id] : previous.filter((id) => id !== record.id))
                      }} />}
                  </td>
                  <td><button type="button" aria-pressed={activeId === record.id}
                    onClick={() => setActiveId(record.id)} className="text-teal-200 underline">#{record.id}</button></td>
                  <td><span className="status-pill font-mono">{record.dltTopic}</span></td>
                  <td className="font-mono">{location(record)}</td>
                  <td>
                    <span className="block max-w-48 truncate font-mono" title={record.exceptionClass}>{record.exceptionClass}</span>
                    <span className="block max-w-48 truncate text-slate-400" title={record.exceptionMessage}>{record.exceptionMessage}</span>
                  </td>
                  <td className="max-w-40 truncate font-mono" title={record.traceId ?? undefined}>{record.traceId ?? '—'}</td>
                  <td><StatusBadge status={record.status} /></td>
                  <td className="whitespace-nowrap">
                    <div>적재 {formatDate(record.createdAt)}</div>
                    <div className="text-slate-400">Replay {formatDate(record.replayedAt)}</div>
                  </td>
                </tr>
              ))}
              {!rows.length && !list.isError && (
                <tr><td colSpan={8} className="empty-state">{list.isPending ? 'DLT 목록을 불러오는 중…' : '표시할 DLT 레코드가 없습니다.'}</td></tr>
              )}
            </tbody>
          </table>
        </div>
      </Panel>

      <Panel title="Payload & Header Inspector" subtitle="원본 메시지 확인 및 Replay 편집"
        actions={detailRecord && <StatusBadge status={detailRecord.status} />}>
        {activeId === undefined && <p className="empty-state">DLT 레코드를 선택하세요.</p>}
        {activeId !== undefined && detail.isPending && <p className="empty-state" role="status">레코드를 불러오는 중…</p>}
        {detail.isError && <p className="px-5 py-4 text-rose-300" role="alert">상세 조회 실패 · {detail.error.message}</p>}
        {detailRecord && <ReplayEditor key={detailRecord.id} record={detailRecord} busy={replay.isPending}
          onReplay={(body) => startReplay({ id: detailRecord.id, body })} />}
      </Panel>

      {(toast || replay.isPending) && (
        <div className={`fixed bottom-5 right-5 z-50 flex max-w-[min(26rem,calc(100vw-2.5rem))] items-center gap-3 rounded-lg border bg-slate-950 px-4 py-3 text-sm shadow-xl ${toast?.error ? 'border-rose-500 text-rose-300' : 'border-teal-500 text-teal-100'}`}>
          <span role={toast?.error ? 'alert' : 'status'}>{toast?.message ?? 'Replay 요청 처리 중…'}</span>
          {toast && <button type="button" aria-label="알림 닫기" onClick={() => setToast(undefined)}>
            <X size={16} aria-hidden="true" />
          </button>}
        </div>
      )}
    </div>
  )
}

