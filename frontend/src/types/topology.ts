import type { ObservedEvent } from './contracts'

export const topologyEdges = [
  ['order-service', 'order.events'],
  ['order.events', 'payment-service'],
  ['order.events', 'inventory-service'],
  ['payment-service', 'payment.events'],
  ['inventory-service', 'inventory.events'],
  ['payment.events', 'order-service'],
  ['inventory.events', 'order-service'],
  ['payment-service', 'retry-dlt'],
  ['inventory-service', 'retry-dlt'],
  ['retry-dlt', 'payment-service'],
  ['order.events', 'observatory-service'],
  ['payment.events', 'observatory-service'],
  ['inventory.events', 'observatory-service'],
  ['retry-dlt', 'observatory-service'],
  ['order-service', 'observatory-service'],
  ['payment-service', 'observatory-service'],
  ['inventory-service', 'observatory-service'],
] as const

export type TopologyNodeId = typeof topologyEdges[number][number]
export type PulseTone = 'normal' | 'retry' | 'error' | 'compensation'

export const pulseColors: Record<PulseTone, string> = {
  normal: '#34d399',
  retry: '#fbbf24',
  error: '#fb7185',
  compensation: '#22d3ee',
}

export const edgeId = (source: TopologyNodeId, target: TopologyNodeId) => `${source}:${target}`

export function getMessageFlow(event: ObservedEvent) {
  const retry = event.topic.includes('-retry-')
  const dlt = event.topic.endsWith('-dlt')
  let topic: TopologyNodeId
  let edges: readonly (readonly [TopologyNodeId, TopologyNodeId])[]

  switch (event.topic) {
    case 'order.events':
      topic = event.topic
      edges = topologyEdges.slice(0, 3)
      break
    case 'payment.events':
      topic = event.topic
      edges = [topologyEdges[3], topologyEdges[5]]
      break
    case 'inventory.events':
      topic = event.topic
      edges = [topologyEdges[4], topologyEdges[6]]
      break
    default:
      if (!retry && !dlt) {
        const producer = event.producer
        if (producer === 'order-service' || producer === 'payment-service' || producer === 'inventory-service') {
          return { nodes: [producer, 'observatory-service'], edges: [edgeId(producer, 'observatory-service')], tone: 'error' } as const
        }
        return { nodes: ['observatory-service'], edges: [], tone: 'error' } as const
      }
      topic = 'retry-dlt'
      edges = retry
        ? [topologyEdges[7], topologyEdges[9]]
        : [event.topic.endsWith('inventory-dlt') ? topologyEdges[8] : topologyEdges[7]]
  }

  const tone: PulseTone = dlt ? 'error'
    : retry || event.retryAttempt > 0 ? 'retry'
    : /FAILED|REJECTED|ERROR|ANOMALY|UNKNOWN/.test(event.eventType) ? 'error'
    : /CANCELLED|RELEASED/.test(event.eventType) ? 'compensation' : 'normal'

  const route = [...edges, [topic, 'observatory-service'] as const]
  return {
    nodes: [...new Set(route.flat())],
    edges: route.map(([source, target]) => edgeId(source, target)),
    tone,
  }
}

