import { useEffect } from 'react'
import { fetchAnomalies, fetchDltRecords, fetchLagSnapshot, fetchRecentEvents, fetchTopologySnapshot } from './client'
import { useObservatoryStore } from '../store/useObservatoryStore'
import type { ObservatorySsePayloads } from '../types/contracts'
import { getMessageFlow } from '../types/topology'

export async function refreshPendingDltCount(signal?: AbortSignal) {
  const { labRevision } = useObservatoryStore.getState()
  while (!signal?.aborted) {
    const before = useObservatoryStore.getState()
    if (before.labRevision !== labRevision) return
    const records = await fetchDltRecords('PENDING', signal)
    const after = useObservatoryStore.getState()
    if (signal?.aborted || after.labRevision !== labRevision) return
    if (before.dltCount === after.dltCount && before.latestDltRecord === after.latestDltRecord) {
      after.setDltCount(records.length)
      return
    }
  }
}

export function useObservatoryStream() {
  const labRevision = useObservatoryStore((state) => state.labRevision)

  useEffect(() => {
    const controller = new AbortController()
    const { signal } = controller
    const { hydrateEvents, setLagSnapshot, hydrateTopology, hydrateAnomalies } = useObservatoryStore.getState()
    const current = () => !signal.aborted && useObservatoryStore.getState().labRevision === labRevision

    // Each endpoint can recover independently through the live stream or the next reset.
    const historyReady = fetchRecentEvents(500, signal).then((events) => {
      if (current()) hydrateEvents(events)
    }).catch(() => {})
    void fetchLagSnapshot(signal).then((lag) => {
      if (current()) setLagSnapshot(lag)
    }).catch(() => {})
    void fetchAnomalies(200, signal).then((anomalies) => {
      if (current()) hydrateAnomalies(anomalies)
    }).catch(() => {})
    void refreshPendingDltCount(signal).catch(() => {})
    void fetchTopologySnapshot(signal).then(async (topology) => {
      await historyReady
      if (current()) hydrateTopology(topology)
    }).catch(() => {})

    return () => controller.abort()
  }, [labRevision])

  useEffect(() => {
    const stream = new EventSource('/api/stream/events')
    const store = useObservatoryStore.getState()

    function subscribe<Name extends keyof ObservatorySsePayloads>(
      name: Name, receive: (payload: ObservatorySsePayloads[Name]) => void,
    ) {
      stream.addEventListener(name, (message: MessageEvent<unknown>) => {
        if (typeof message.data !== 'string') return
        let payload: unknown
        try {
          payload = JSON.parse(message.data)
        } catch {
          return
        }
        if (typeof payload === 'object' && payload !== null && !Array.isArray(payload)) {
          receive(payload as ObservatorySsePayloads[Name])
        }
      })
    }

    stream.onopen = () => store.setSseConnected(true)
    stream.onerror = () => store.setSseConnected(false)
    subscribe('MESSAGE_OBSERVED', (event) => {
      if (!store.pushEvent(event)) return
      const { edges, tone } = getMessageFlow(event)
      store.recordEdgePulse(edges, { eventId: event.id, timestamp: Date.now(), tone })
    })
    subscribe('LAG_SNAPSHOT', store.setLagSnapshot)
    subscribe('SERVICE_STATUS', store.upsertServiceStatus)
    subscribe('DLT_RECORDED', store.recordDlt)
    subscribe('ANOMALY_DETECTED', store.pushAnomaly)

    const timer = window.setInterval(() => store.pruneEdgePulses(Date.now()), 150)
    return () => {
      window.clearInterval(timer)
      stream.close()
      store.setSseConnected(false)
    }
  }, [])
}

