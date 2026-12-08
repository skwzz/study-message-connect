import {
  Background, BaseEdge, Controls, Handle, MarkerType, Position, ReactFlow,
  getBezierPath, useNodesState,
  type Edge, type EdgeProps, type Node, type NodeProps,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import { Boxes, CreditCard, Database, GitBranch, Package, Radio, TriangleAlert, type LucideIcon } from 'lucide-react'
import { edgePulseDuration, useObservatoryStore } from '../store/useObservatoryStore'
import { edgeId, pulseColors, topologyEdges, type TopologyNodeId } from '../types/topology'

type CanvasNode = Node<{
  id: TopologyNodeId
  title: string
  detail: string
  icon: LucideIcon
  kind: 'service' | 'topic' | 'wire-tap'
  group?: string
}, 'topology'>

const nodes: CanvasNode[] = [
  { id: 'order-service', type: 'topology', position: { x: 0, y: 152 }, data: { id: 'order-service', title: 'Order Service', detail: 'Transactional Outbox', icon: Package, kind: 'service', group: 'order-saga-group' } },
  { id: 'order.events', type: 'topology', position: { x: 250, y: 152 }, data: { id: 'order.events', title: 'order.events', detail: 'Kafka Topic', icon: GitBranch, kind: 'topic' } },
  { id: 'payment-service', type: 'topology', position: { x: 500, y: 48 }, data: { id: 'payment-service', title: 'Payment Service', detail: 'payment-group', icon: CreditCard, kind: 'service', group: 'payment-group' } },
  { id: 'inventory-service', type: 'topology', position: { x: 500, y: 254 }, data: { id: 'inventory-service', title: 'Inventory Service', detail: 'inventory-group', icon: Boxes, kind: 'service', group: 'inventory-group' } },
  { id: 'payment.events', type: 'topology', position: { x: 750, y: 48 }, data: { id: 'payment.events', title: 'payment.events', detail: 'Kafka Topic', icon: Database, kind: 'topic' } },
  { id: 'inventory.events', type: 'topology', position: { x: 750, y: 254 }, data: { id: 'inventory.events', title: 'inventory.events', detail: 'Kafka Topic', icon: Database, kind: 'topic' } },
  { id: 'retry-dlt', type: 'topology', position: { x: 500, y: 448 }, data: { id: 'retry-dlt', title: 'Retry & DLT Topics', detail: '재시도 · 실패 격리', icon: TriangleAlert, kind: 'topic' } },
  { id: 'observatory-service', type: 'topology', position: { x: 1000, y: 152 }, data: { id: 'observatory-service', title: 'Observatory', detail: 'Wire-Tap', icon: Radio, kind: 'wire-tap', group: 'observatory-tap-group' } },
]

const edges: Edge[] = topologyEdges.map(([source, target]) => {
  const feedback = target === 'order-service'
  const retry = source === 'retry-dlt' || target === 'retry-dlt'
  const tap = target === 'observatory-service'
  const anomalyTap = tap && source.endsWith('-service')
  return {
    id: edgeId(source, target), source, target, type: 'pulse',
    sourceHandle: feedback ? 'return' : retry && !tap ? 'retry-out' : tap && source === 'order.events' ? 'tap' : 'out',
    targetHandle: feedback ? 'return-in' : retry && !tap ? 'retry-in' : 'in',
    markerEnd: anomalyTap ? undefined : { type: MarkerType.ArrowClosed, color: '#64748b' },
    style: { stroke: '#475569', strokeWidth: 1.5, opacity: anomalyTap ? 0 : 1, strokeDasharray: tap || feedback ? '5 5' : undefined },
  }
})

function TopologyCard({ data, selected }: NodeProps<CanvasNode>) {
  const { id, title, detail, icon: Icon, kind, group } = data
  const status = useObservatoryStore((state) => state.serviceStatuses[id])
  const lag = useObservatoryStore((state) => state.lagSnapshot)
  const connected = useObservatoryStore((state) => state.sseConnected)
  const count = useObservatoryStore((state) => state.nodeMessageCounts[id] ?? 0)
  const top = lag?.topics.find(({ topic }) => topic === id)
  const topicLag = lag?.groups.flatMap(({ partitionLags }) => partitionLags).filter(
    ({ topic }) => topic === id || (id === 'retry-dlt' && /-retry-|-dlt$/.test(topic)),
  )
  const lagTotal = group
    ? lag?.groups.find(({ groupId }) => groupId === group)?.totalLag
    : topicLag?.length ? topicLag.reduce((sum, partition) => sum + partition.lag, 0) : undefined
  const topicPresent = id === 'retry-dlt'
    ? lag?.topics.some(({ topic }) => /-retry-|-dlt$/.test(topic))
    : lag ? Boolean(top) : undefined
  const up = kind === 'topic'
    ? topicPresent
    : status?.up ?? (kind === 'wire-tap' && connected ? true : undefined)
  const consumer = status?.consumerState ?? (kind === 'wire-tap' && connected ? 'RUNNING' : undefined)

  return (
    <div className={`w-48 rounded-xl border bg-slate-900 p-3 shadow-lg ${selected ? 'border-teal-300' : 'border-slate-700'}`}>
      <Handle id="in" type="target" position={Position.Left} />
      <Handle id="out" type="source" position={Position.Right} />
      {id === 'order.events' && <Handle id="tap" type="source" position={Position.Top} />}
      {id === 'order-service' && <Handle id="return-in" type="target" position={Position.Top} />}
      {(id === 'payment.events' || id === 'inventory.events') && <Handle id="return" type="source" position={Position.Top} />}
      {(id === 'payment-service' || id === 'inventory-service' || id === 'retry-dlt') && <>
        <Handle id="retry-out" type="source" position={id === 'retry-dlt' ? Position.Left : Position.Bottom} />
        <Handle id="retry-in" type="target" position={id === 'retry-dlt' ? Position.Top : Position.Left} style={id === 'retry-dlt' ? undefined : { top: '78%' }} />
      </>}
      <div className="flex items-center gap-2">
        <Icon size={16} className={kind === 'topic' ? 'text-sky-300' : 'text-teal-300'} aria-hidden="true" />
        <strong className="text-sm text-slate-100">{title}</strong>
      </div>
      <p className="counter mt-1 text-[11px] text-slate-400">{detail}</p>
      <div className="mt-2 flex gap-2 text-[10px] font-semibold">
        <span className={up === undefined ? 'text-slate-400' : up ? 'text-emerald-300' : 'text-rose-300'}>
          {up === undefined ? '대기' : up ? 'UP' : 'DOWN'}
        </span>
        {consumer && <span className={consumer === 'PAUSED' ? 'rounded bg-amber-400/15 px-1 text-amber-300' : 'rounded bg-emerald-400/15 px-1 text-emerald-300'}>{consumer}</span>}
      </div>
      <div className="counter mt-2 flex justify-between border-t border-slate-700/80 pt-2 text-[11px] text-slate-300">
        <span>Lag {lagTotal ?? '—'}</span><span title="관측된 메시지 흐름 기준">메시지 {count.toLocaleString()}</span>
      </div>
      {id === 'order.events' && <div className="counter mt-2 grid grid-cols-3 gap-1 text-center text-[10px]">
        {[0, 1, 2].map((partition) => (
          <span key={partition} title="Log End Offset" className="rounded bg-slate-800 px-1 py-0.5">
            P{partition}<br />{top?.partitions.find((entry) => entry.partition === partition)?.endOffset ?? '—'}
          </span>
        ))}
      </div>}
    </div>
  )
}

function PulseEdge({ id, markerEnd, style, ...coordinates }: EdgeProps) {
  const pulses = useObservatoryStore((state) => state.activeEdgePulses[id])
  const [path] = getBezierPath(coordinates)
  const color = pulses?.length ? pulseColors[pulses[pulses.length - 1].tone] : undefined
  return (
    <>
      <BaseEdge id={id} path={path} markerEnd={markerEnd} style={style} />
      {color && <path d={path} fill="none" stroke={color} strokeWidth={2.5} opacity={0.75} pointerEvents="none" />}
      {pulses?.map((pulse) => (
        <circle key={pulse.eventId} r={3.5} fill={pulseColors[pulse.tone]} className="topology-particle"
          style={{ filter: `drop-shadow(0 0 5px ${pulseColors[pulse.tone]})` }} pointerEvents="none">
          <animateMotion ref={(motion) => { (motion as SVGAnimationElement | null)?.beginElement() }} begin="indefinite" path={path} dur={`${edgePulseDuration}ms`} fill="freeze" />
        </circle>
      ))}
    </>
  )
}

const nodeTypes = { topology: TopologyCard }
const edgeTypes = { pulse: PulseEdge }

export function TopologyCanvas() {
  const [canvasNodes, , onNodesChange] = useNodesState(nodes)
  return (
    <div className="topology-canvas h-[430px] sm:h-[530px]" aria-label="Kafka 메시지 흐름 그래프">
      <ReactFlow nodes={canvasNodes} edges={edges} nodeTypes={nodeTypes} edgeTypes={edgeTypes}
        onNodesChange={onNodesChange} nodesConnectable={false} deleteKeyCode={null}
        colorMode="dark" fitView fitViewOptions={{ padding: 0.08 }} minZoom={0.2} maxZoom={2}
        panOnScroll selectionKeyCode={null}>
        <Background color="#263449" gap={20} size={1} />
        <Controls showInteractive={false} />
      </ReactFlow>
    </div>
  )
}




