import type {
  BurstOrderRequest, ChaosStateResponse, CreateAndCancelRequest, CreateOrderRequest, CreateOrderResponse,
  AnomalyRecord, ConsumerAction, ConsumerService, DbStateSnapshot, DltRecord, DltRecordStatus,
  DltReplayBatchRequest, DltReplayRequest, DuplicateInjectRequest,
  InventoryChaosConfig, LagSnapshot, ObservedEvent, OrderChaosConfig, PaymentChaosConfig, PoisonPillRequest,
  ScenarioApplyRequest, ScenarioApplyResponse, ScenarioId, TopologySnapshot, TraceResponse,
} from '../types/contracts'

async function request(path: string, init?: RequestInit) {
  const response = await fetch(`/api${path}`, init)
  if (!response.ok) throw new Error(`HTTP ${response.status} · ${path}`)
  return response
}

async function readJson<Result>(path: string, init?: RequestInit): Promise<Result> {
  return await (await request(path, init)).json() as Result
}

function post(body?: object): RequestInit {
  return body === undefined
    ? { method: 'POST' }
    : { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }
}

export const createOrder = (body: CreateOrderRequest) =>
  readJson<CreateOrderResponse>('/orders', post(body))

export async function cancelOrder(orderId: string): Promise<void> {
  await request(`/orders/${encodeURIComponent(orderId)}/cancel`, post())
}

export async function burstOrders(body: BurstOrderRequest): Promise<void> {
  await request('/orders/burst', post(body))
}

export async function injectPoisonPill(body: PoisonPillRequest): Promise<void> {
  await request('/inject/poison-pill', post(body))
}

export const fetchTopologySnapshot = (signal?: AbortSignal) =>
  readJson<TopologySnapshot>('/topology/snapshot', { signal })

export const fetchRecentEvents = (limit = 100, signal?: AbortSignal) =>
  readJson<ObservedEvent[]>(`/events/recent?${new URLSearchParams({ limit: String(limit) })}`, { signal })

export const fetchLagSnapshot = (signal?: AbortSignal) =>
  readJson<LagSnapshot>('/kafka/lag', { signal })

export const fetchChaosState = (signal?: AbortSignal) =>
  readJson<ChaosStateResponse>('/chaos/state', { signal })

export const fetchTrace = (traceIdOrOrderId: string, signal?: AbortSignal) =>
  readJson<TraceResponse>(`/traces/${encodeURIComponent(traceIdOrOrderId)}`, { signal })

export const fetchDbStateSnapshot = (signal?: AbortSignal) =>
  readJson<DbStateSnapshot>('/state/snapshot', { signal })

export const fetchAnomalies = (limit = 50, signal?: AbortSignal) =>
  readJson<AnomalyRecord[]>(`/anomalies?${new URLSearchParams({ limit: String(limit) })}`, { signal })

export const fetchDltRecords = (status: DltRecordStatus | 'ALL' = 'ALL', signal?: AbortSignal) =>
  readJson<DltRecord[]>(`/dlt/records?status=${status}`, { signal })

export const fetchDltRecord = (id: number, signal?: AbortSignal) =>
  readJson<DltRecord>(`/dlt/records/${id}`, { signal })

export const replayDltRecord = (id: number, body: DltReplayRequest) =>
  readJson<DltRecord>(`/dlt/records/${id}/replay`, post(body))

export const replayDltBatch = (ids: number[]) =>
  readJson<DltRecord[]>('/dlt/records/replay-batch', post({ ids } satisfies DltReplayBatchRequest))

export async function injectDuplicate(eventId: string): Promise<void> {
  await request('/inject/duplicate', post({ eventId } satisfies DuplicateInjectRequest))
}

export async function updateInventoryChaos(config: InventoryChaosConfig): Promise<void> {
  await request('/chaos/inventory', { ...post(config), method: 'PUT' })
}

export async function controlConsumer(service: ConsumerService, action: ConsumerAction): Promise<void> {
  await request(`/consumers/${service}/${action}`, post())
}

export async function resetLab(): Promise<void> {
  await request('/lab/reset', post())
}

export const createAndCancelOrder = (body: CreateAndCancelRequest) =>
  readJson<CreateOrderResponse>('/orders/create-and-cancel', post(body))

export async function updateOrderChaos(config: OrderChaosConfig): Promise<void> {
  await request('/chaos/order', { ...post(config), method: 'PUT' })
}

export async function updatePaymentChaos(config: PaymentChaosConfig): Promise<void> {
  await request('/chaos/payment', { ...post(config), method: 'PUT' })
}

export async function triggerOutboxRelay(): Promise<void> {
  await request('/outbox/relay-now', post())
}

export const applyScenario = (scenarioId: ScenarioId, body: ScenarioApplyRequest) =>
  readJson<ScenarioApplyResponse>(`/scenarios/${scenarioId}/apply`, post(body))
