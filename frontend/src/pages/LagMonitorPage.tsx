import { useMutation } from '@tanstack/react-query'
import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { controlConsumer } from '../api/client'
import { Panel } from '../components/Panel'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { ConsumerAction, ConsumerService } from '../types/contracts'

const controls: { service: ConsumerService; groupId: string }[] = [
  { service: 'payment', groupId: 'payment-group' },
  { service: 'inventory', groupId: 'inventory-group' },
  { service: 'order', groupId: 'order-saga-group' },
]
const lagLines = [
  { key: 'totalLag', label: 'Total Lag', color: '#e2e8f0' },
  { key: 'paymentLag', label: 'Payment', color: '#38bdf8' },
  { key: 'inventoryLag', label: 'Inventory', color: '#2dd4bf' },
  { key: 'orderSagaLag', label: 'Order Saga', color: '#c084fc' },
]
const clock = new Intl.DateTimeFormat('ko-KR', { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false })
const formatTime = (time: number) => clock.format(time)
const tooltipStyle = { background: '#0f172a', borderColor: '#334155', color: '#e2e8f0' }

function ConsumerControls({ service }: { service: ConsumerService }) {
  const status = useObservatoryStore((state) => state.serviceStatuses[`${service}-service`])
  const command = useMutation({
    mutationFn: (action: ConsumerAction) => controlConsumer(service, action),
  })
  return (
    <div className="space-y-2">
      <p className="counter text-xs text-slate-400">{status?.consumerState ?? '상태 대기'}</p>
      <div className="flex gap-2">
        <button type="button" className="action-button" disabled={command.isPending} onClick={() => command.mutate('pause')}>Pause</button>
        <button type="button" className="action-button" disabled={command.isPending} onClick={() => command.mutate('resume')}>Resume</button>
      </div>
      {command.isError && <p role="alert" className="text-xs text-rose-300">{command.error.message}</p>}
      {command.isSuccess && <p role="status" className="text-xs text-teal-300">{command.variables} 요청 완료</p>}
    </div>
  )
}

function GroupStateBadge({ state }: { state: string }) {
  const tone = state === 'STABLE' ? 'border-teal-400/40 text-teal-300'
    : state.includes('REBALANCE') ? 'border-amber-400/40 text-amber-300' : 'text-slate-400'
  return <span className={`status-pill counter ${tone}`}>{state}</span>
}

export function LagMonitorPage() {
  const snapshot = useObservatoryStore((state) => state.lagSnapshot)
  const history = useObservatoryStore((state) => state.lagHistory)
  const transitions = useObservatoryStore((state) => state.groupTransitions)
  const topics = snapshot?.topics ?? []
  const groups = snapshot?.groups ?? []
  const rows = [
    ...controls.map(({ groupId, service }) => ({ groupId, service, group: groups.find((item) => item.groupId === groupId) })),
    ...groups.filter((group) => !controls.some(({ groupId }) => groupId === group.groupId))
      .map((group) => ({ groupId: group.groupId, service: undefined, group })),
  ]

  return (
    <div className="space-y-5">
      <Panel title="Partition Offset 현황" subtitle="Log End Offset (LEO) · Committed Offset · Lag"
        actions={snapshot && <time dateTime={snapshot.timestamp} className="status-pill counter">{formatTime(Date.parse(snapshot.timestamp))}</time>}>
        {topics.length === 0 && <p className="empty-state">수신한 Partition Offset이 없습니다.</p>}
        <div className="divide-y divide-slate-800">
          {topics.map(({ topic, partitions }) => {
            const sorted = [...partitions].sort((left, right) => left.partition - right.partition)
            const scale = Math.max(1, ...sorted.map(({ endOffset }) => endOffset))
            const total = sorted.reduce((sum, partition) => sum + partition.endOffset, 0)
            return (
              <section key={topic} className="space-y-3 p-5">
                <h3 className="counter text-sm font-semibold">{topic}</h3>
                <div className="grid gap-3 lg:grid-cols-3">
                  {sorted.map(({ partition, endOffset }) => {
                    const offsets = groups.flatMap((group) => group.partitionLags
                      .filter((entry) => entry.topic === topic && entry.partition === partition)
                      .map((entry) => ({ groupId: group.groupId, ...entry })))
                    const hot = sorted.length > 1 && total > 0 && endOffset / total >= 0.7
                    return (
                      <div key={partition} className={`min-w-0 space-y-2 rounded-lg border p-3 ${hot ? 'border-amber-500/50' : 'border-slate-800'}`}>
                        <div className="flex flex-wrap justify-between gap-1 text-sm">
                          <span className="counter">P{partition} · LEO {endOffset}</span>
                          {hot && <span className="text-xs text-amber-300">Hot Partition · {Math.round(100 * endOffset / total)}% LEO</span>}
                        </div>
                        <div className="h-2 overflow-hidden rounded bg-slate-800" aria-hidden="true">
                          <div className={`h-full ${hot ? 'bg-amber-400' : 'bg-sky-400'}`} style={{ width: `${100 * endOffset / scale}%` }} />
                        </div>
                        {offsets.map(({ groupId, committedOffset, lag }) => {
                          const committed = Math.max(0, Math.min(endOffset, committedOffset))
                          return (
                            <div key={groupId} className="space-y-1">
                              <p className="break-words text-xs text-slate-300">{groupId} · Commit {committedOffset < 0 ? '미커밋' : committedOffset} · <span className="text-rose-300">Lag {lag}</span></p>
                              <div className="flex h-1.5 overflow-hidden rounded bg-slate-800" aria-hidden="true">
                                <div className="bg-teal-400" style={{ width: `${100 * committed / scale}%` }} />
                                <div className="bg-rose-400" style={{ width: `${100 * Math.min(endOffset - committed, Math.max(0, lag)) / scale}%` }} />
                              </div>
                            </div>
                          )
                        })}
                        {offsets.length === 0 && <p className="text-xs text-slate-400">그룹 Offset 없음</p>}
                      </div>
                    )
                  })}
                </div>
              </section>
            )
          })}
        </div>
      </Panel>

      <Panel title="실시간 Lag 및 Throughput" subtitle="최근 60개 스냅샷 · Throughput은 전체 토픽 LEO 증가량 기준">
        {history.length === 0 ? <p className="empty-state">스냅샷을 기다리는 중입니다.</p> : (
          <div className="grid gap-5 p-4 xl:grid-cols-2">
            <div className="min-w-0">
              <h3 className="mb-3 text-sm">Consumer Lag (msg)</h3>
              <ResponsiveContainer width="100%" height={240}>
                <LineChart data={history}>
                  <CartesianGrid stroke="#1e293b" strokeDasharray="4 4" />
                  <XAxis dataKey="time" type="number" scale="time" domain={['dataMin', 'dataMax']} tickFormatter={formatTime} tick={{ fontSize: 11 }} minTickGap={24} />
                  <YAxis width={48} allowDecimals={false} tick={{ fontSize: 11 }} />
                  <Tooltip contentStyle={tooltipStyle} labelFormatter={formatTime} />
                  <Legend />
                  {lagLines.map(({ key, label, color }) => <Line key={key} dataKey={key} name={label} stroke={color} strokeWidth={2} isAnimationActive={false} />)}
                </LineChart>
              </ResponsiveContainer>
            </div>
            <div className="min-w-0">
              <h3 className="mb-3 text-sm">Throughput (msg/s)</h3>
              <ResponsiveContainer width="100%" height={240}>
                <LineChart data={history}>
                  <CartesianGrid stroke="#1e293b" strokeDasharray="4 4" />
                  <XAxis dataKey="time" type="number" scale="time" domain={['dataMin', 'dataMax']} tickFormatter={formatTime} tick={{ fontSize: 11 }} minTickGap={24} />
                  <YAxis width={48} tick={{ fontSize: 11 }} />
                  <Tooltip contentStyle={tooltipStyle} labelFormatter={formatTime} formatter={(value: number) => value.toFixed(1)} />
                  <Line dataKey="tps" name="msg/s" stroke="#fbbf24" strokeWidth={2} isAnimationActive={false} />
                </LineChart>
              </ResponsiveContainer>
            </div>
          </div>
        )}
      </Panel>

      <Panel title="Consumer Group & Rebalance Inspector" subtitle="그룹 상태 · 멤버 · Partition 할당">
        <div className="overflow-x-auto">
          <table className="data-table">
            <thead><tr><th scope="col">Consumer Group</th><th scope="col">상태</th><th scope="col">Total Lag</th><th scope="col">멤버 / 호스트 · 할당된 Partition</th><th scope="col">Consumer 제어</th></tr></thead>
            <tbody>
              {rows.map(({ groupId, group, service }) => (
                <tr key={groupId} className="align-top">
                  <td className="counter">{groupId}</td>
                  <td>{group ? <GroupStateBadge state={group.state} /> : '—'}</td>
                  <td className="counter">{group?.totalLag ?? '—'}</td>
                  <td>
                    {group?.members.length ? <ul className="space-y-2">{group.members.map(({ memberId, host, assignedPartitions }) => (
                      <li key={memberId}>
                        <code className="text-xs">{memberId} · {host}</code>
                        <div className="mt-1 flex flex-wrap gap-1">
                          {assignedPartitions.map((partition) => <span key={partition} className="status-pill counter">{partition}</span>)}
                          {assignedPartitions.length === 0 && <span className="text-xs text-slate-400">할당 없음</span>}
                        </div>
                      </li>
                    ))}</ul> : <span className="text-slate-400">{group ? '활성 멤버 없음' : '—'}</span>}
                  </td>
                  <td>{service ? <ConsumerControls service={service} /> : '—'}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="space-y-2 border-t border-slate-800 px-5 py-4">
          <h3 className="text-sm font-semibold">최근 그룹 상태 전이</h3>
          {transitions.length === 0 ? <p className="text-sm text-slate-400">수신한 상태 전이가 없습니다.</p> : (
            <ol className="max-h-52 space-y-2 overflow-y-auto">
              {[...transitions].reverse().map(({ time, groupId, from, to }) => (
                <li key={JSON.stringify([time, groupId])} className="flex flex-wrap items-center gap-2 text-xs">
                  <time className="counter text-slate-400" dateTime={new Date(time).toISOString()}>{formatTime(time)}</time>
                  <span className="counter">{groupId}</span>
                  <GroupStateBadge state={from} /> → <GroupStateBadge state={to} />
                </li>
              ))}
            </ol>
          )}
        </div>
      </Panel>
    </div>
  )
}
