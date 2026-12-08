import { create } from 'zustand'
import type {
  AnomalyRecord, DltRecordedEvent, LagSnapshot, ObservedEvent, ServiceStatusEvent, TopologySnapshot,
} from '../types/contracts'
import { getMessageFlow, type PulseTone } from '../types/topology'

const eventLimit = 500
const anomalyLimit = 200
export const edgePulseDuration = 1100
const maxParticlesPerEdge = 12

export interface EdgePulse {
  eventId: number
  timestamp: number
  tone: PulseTone
}

interface GroupTransition {
  time: number
  groupId: string
  from: string
  to: string
}

interface LagHistoryPoint {
  time: number
  totalLag: number
  tps: number
  paymentLag: number
  inventoryLag: number
  orderSagaLag: number
}

function totalEndOffset(snapshot: LagSnapshot) {
  return snapshot.topics.reduce((total, topic) =>
    total + topic.partitions.reduce((sum, partition) => sum + partition.endOffset, 0), 0)
}

interface ObservatoryState {
  events: ObservedEvent[]
  lagSnapshot: LagSnapshot | null
  lagHistory: LagHistoryPoint[]
  groupTransitions: GroupTransition[]
  serviceStatuses: Record<string, ServiceStatusEvent>
  anomalies: AnomalyRecord[]
  dltCount: number
  latestDltRecord: DltRecordedEvent | null
  sseConnected: boolean
  clusterMode: 'SINGLE' | 'HA'
  activeEdgePulses: Record<string, EdgePulse[]>
  nodeMessageCounts: Record<string, number>
  labRevision: number
}

interface ObservatoryActions {
  pushEvent: (event: ObservedEvent) => boolean
  setEvents: (events: ObservedEvent[]) => void
  hydrateEvents: (events: ObservedEvent[]) => void
  hydrateTopology: (snapshot: TopologySnapshot) => void
  setLagSnapshot: (lagSnapshot: LagSnapshot | null) => void
  upsertServiceStatus: (status: ServiceStatusEvent) => void
  pushAnomaly: (anomaly: AnomalyRecord) => void
  hydrateAnomalies: (history: AnomalyRecord[]) => void
  setAnomalies: (anomalies: AnomalyRecord[]) => void
  setDltCount: (dltCount: number) => void
  incrementDltCount: () => void
  recordDlt: (record: DltRecordedEvent) => void
  setSseConnected: (sseConnected: boolean) => void
  setClusterMode: (clusterMode: ObservatoryState['clusterMode']) => void
  recordEdgePulse: (edgeIds: readonly string[], pulse: EdgePulse) => void
  pruneEdgePulses: (now: number) => void
  resetStore: () => void
}

const initialState: ObservatoryState = {
  events: [],
  lagSnapshot: null,
  lagHistory: [],
  groupTransitions: [],
  serviceStatuses: {},
  anomalies: [],
  dltCount: 0,
  latestDltRecord: null,
  sseConnected: false,
  clusterMode: 'SINGLE',
  activeEdgePulses: {},
  nodeMessageCounts: {},
  labRevision: 0,
}

function addMessageCounts(counts: Record<string, number>, events: readonly ObservedEvent[]) {
  const next = { ...counts }
  for (const event of events) {
    for (const node of getMessageFlow(event).nodes) {
      next[node] = (next[node] ?? 0) + 1
    }
  }
  return next
}

export const useObservatoryStore = create<ObservatoryState & ObservatoryActions>()((set, get) => ({
  ...initialState,
  pushEvent: (event) => {
    if (get().events.some(({ id }) => id === event.id)) return false
    set(({ events, nodeMessageCounts }) => ({
      events: [event, ...events].slice(0, eventLimit),
      nodeMessageCounts: addMessageCounts(nodeMessageCounts, [event]),
    }))
    return true
  },
  setEvents: (events) => {
    const recent = events.slice(0, eventLimit)
    set({ events: recent, nodeMessageCounts: addMessageCounts({}, recent) })
  },
  hydrateEvents: (history) => set(({ events, nodeMessageCounts }) => {
    const merged = new Map(history.map((event) => [event.id, event]))
    const liveIds = new Set(events.map(({ id }) => id))
    for (const event of events) {
      const saved = merged.get(event.id)
      merged.set(event.id, { ...saved, ...event, payloadRaw: event.payloadRaw ?? saved?.payloadRaw,
        headers: event.headers ?? saved?.headers })
    }
    return {
      events: [...merged.values()].sort((left, right) => right.id - left.id).slice(0, eventLimit),
      nodeMessageCounts: addMessageCounts(nodeMessageCounts,
        [...new Map(history.map((event) => [event.id, event])).values()].filter(({ id }) => !liveIds.has(id))),
    }
  }),
  hydrateTopology: (snapshot) => set(({ serviceStatuses, nodeMessageCounts, clusterMode }) => {
    const statuses = Object.fromEntries(Object.values(snapshot.serviceStatuses ?? {}).map(
      (status) => [status.service, status],
    ))
    const chaosStatuses: Record<string, ServiceStatusEvent> = {}
    if (snapshot.chaos) {
      for (const [name, state] of Object.entries(snapshot.chaos)) {
        const service = `${name}-service`
        chaosStatuses[service] = {
          ...state, service, metrics: { processedCount: 0, duplicateSkippedCount: 0, errorCount: 0 },
        }
      }
    }
    const totals = { ...snapshot.nodeMessageCounts }
    for (const node of snapshot.nodes ?? []) {
      if (node.messageCount !== undefined) totals[node.id] = node.messageCount
    }
    for (const [id, count] of Object.entries(nodeMessageCounts)) {
      totals[id] = Math.max(totals[id] ?? 0, count)
    }
    return {
      serviceStatuses: { ...chaosStatuses, ...statuses, ...serviceStatuses },
      nodeMessageCounts: totals,
      clusterMode: snapshot.clusterMode ?? clusterMode,
    }
  }),
  setLagSnapshot: (lagSnapshot) => set((state) => {
    if (!lagSnapshot) return { lagSnapshot, lagHistory: [], groupTransitions: [] }
    const time = Date.parse(lagSnapshot.timestamp)
    const previous = state.lagSnapshot
    const elapsed = previous ? (time - Date.parse(previous.timestamp)) / 1000 : 0
    if (!Number.isFinite(time) || (previous && elapsed <= 0)) return state
    const groupLag = (groupId: string) => lagSnapshot.groups.find((group) => group.groupId === groupId)?.totalLag ?? 0
    const point: LagHistoryPoint = {
      time,
      totalLag: lagSnapshot.groups.reduce((total, group) => total + group.totalLag, 0),
      tps: previous ? Math.max(0, (totalEndOffset(lagSnapshot) - totalEndOffset(previous)) / elapsed) : 0,
      paymentLag: groupLag('payment-group'),
      inventoryLag: groupLag('inventory-group'),
      orderSagaLag: groupLag('order-saga-group'),
    }
    const previousStates = new Map(previous?.groups.map(({ groupId, state }) => [groupId, state]))
    const transitions = lagSnapshot.groups.flatMap(({ groupId, state: to }) => {
      const from = previousStates.get(groupId)
      return from && from !== to ? [{ time, groupId, from, to }] : []
    })
    return {
      lagSnapshot,
      lagHistory: [...state.lagHistory, point].slice(-60),
      groupTransitions: [...state.groupTransitions, ...transitions].slice(-20),
    }
  }),
  upsertServiceStatus: (status) => set(({ serviceStatuses }) => ({
    serviceStatuses: { ...serviceStatuses, [status.service]: status },
  })),
  pushAnomaly: (anomaly) => set(({ anomalies }) => ({
    anomalies: [anomaly, ...anomalies.filter(({ id }) => id !== anomaly.id)].slice(0, anomalyLimit),
  })),
  hydrateAnomalies: (history) => set(({ anomalies }) => {
    const merged = new Map(history.map((anomaly) => [anomaly.id, anomaly]))
    for (const anomaly of anomalies) {
      merged.set(anomaly.id, { ...merged.get(anomaly.id), ...anomaly })
    }
    return {
      anomalies: [...merged.values()].sort((left, right) =>
        Date.parse(right.detectedAt) - Date.parse(left.detectedAt) || right.id - left.id).slice(0, anomalyLimit),
    }
  }),
  setAnomalies: (anomalies) => set({ anomalies: anomalies.slice(0, anomalyLimit) }),
  setDltCount: (dltCount) => set({ dltCount }),
  incrementDltCount: () => set(({ dltCount }) => ({ dltCount: dltCount + 1 })),
  recordDlt: (record) => set((state) => state.latestDltRecord?.id === record.id ? state : ({
    latestDltRecord: record,
    dltCount: state.dltCount + 1,
  })),
  setSseConnected: (sseConnected) => set({ sseConnected }),
  setClusterMode: (clusterMode) => set({ clusterMode }),
  recordEdgePulse: (edgeIds, pulse) => set(({ activeEdgePulses }) => {
    const next = { ...activeEdgePulses }
    for (const id of edgeIds) {
      const active = next[id]?.filter(({ timestamp }) => pulse.timestamp - timestamp < edgePulseDuration) ?? []
      next[id] = [...active, pulse].slice(-maxParticlesPerEdge)
    }
    return { activeEdgePulses: next }
  }),
  pruneEdgePulses: (now) => set((state) => {
    const next = { ...state.activeEdgePulses }
    let changed = false
    for (const [id, pulses] of Object.entries(next)) {
      const active = pulses.filter(({ timestamp }) => now - timestamp < edgePulseDuration)
      if (active.length === pulses.length) continue
      changed = true
      if (active.length) next[id] = active
      else delete next[id]
    }
    return changed ? { activeEdgePulses: next } : state
  }),
  resetStore: () => set(({ labRevision, sseConnected }) => ({
    ...initialState, labRevision: labRevision + 1, sseConnected,
  })),
}))

