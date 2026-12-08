export type KeyStrategy = 'ORDER_ID' | 'CUSTOMER_ID' | 'FIXED_KEY' | 'NULL'
export type RetryMode = 'NON_BLOCKING' | 'BLOCKING'
export type EventType =
  | 'ORDER_CREATED'
  | 'ORDER_CONFIRMED'
  | 'ORDER_CANCELLED'
  | 'PAYMENT_APPROVED'
  | 'PAYMENT_FAILED'
  | 'PAYMENT_DUPLICATE_SKIPPED'
  | 'STOCK_RESERVED'
  | 'STOCK_REJECTED'
  | 'STOCK_RELEASED'
  | 'ANOMALY_REPORTED'

export type AnomalyType =
  | 'ORDERING_VIOLATION'
  | 'DUPLICATE_PAYMENT'
  | 'DUAL_WRITE_ORPHAN'
  | 'POISON_PILL_ISOLATED'
  | 'CONSUMER_LAG_SPIKE'

export type AnomalySeverity = 'HIGH' | 'MEDIUM' | 'INFO'
export type ConsumerState = 'RUNNING' | 'PAUSED'
export type ConsumerService = 'payment' | 'inventory' | 'order'
export type ConsumerAction = 'pause' | 'resume'
export type DltRecordStatus = 'PENDING' | 'REPLAYED'
export type ScenarioPhase = 'PROBLEM' | 'SOLUTION'
export type ServiceName = 'order-service' | 'payment-service' | 'inventory-service' | 'observatory-service'

export interface OrderChaosConfig {
  outboxEnabled: boolean
  simulateDualWriteFailure: boolean
  duplicatePublishCount: number
}

export interface PaymentChaosConfig {
  idempotencyEnabled: boolean
  failureRatePercent: number
  forceDecline: boolean
  artificialDelayMs: number
  retryMode: RetryMode
}

export interface InventoryChaosConfig {
  idempotencyEnabled: boolean
  artificialDelayMs: number
  forceOutOfStock: boolean
}

interface ChaosServiceState<Config> {
  up: boolean
  consumerState: ConsumerState
  chaosConfig: Config
}

export interface ChaosStateResponse {
  order: ChaosServiceState<OrderChaosConfig>
  payment: ChaosServiceState<PaymentChaosConfig>
  inventory: ChaosServiceState<InventoryChaosConfig>
}

export interface ObservedEvent {
  id: number
  eventId: string
  traceId: string | null
  orderId: string | null
  topic: string
  partition: number
  offset: number
  key: string | null
  eventType: EventType | string
  producer: string
  retryAttempt: number
  replayedFromDlt: boolean
  observedAt: string
  payloadRaw?: string
  headers?: Record<string, string>
}

export interface TopicPartitionOffset {
  partition: number
  endOffset: number
}

export interface TopicOffsetSummary {
  topic: string
  partitions: TopicPartitionOffset[]
}

export interface ConsumerMemberInfo {
  memberId: string
  host: string
  assignedPartitions: string[]
}

export interface PartitionLagEntry {
  topic: string
  partition: number
  committedOffset: number
  endOffset: number
  lag: number
}

export interface ConsumerGroupLag {
  groupId: string
  state: string
  totalLag: number
  members: ConsumerMemberInfo[]
  partitionLags: PartitionLagEntry[]
}

export interface LagSnapshot {
  timestamp: string
  topics: TopicOffsetSummary[]
  groups: ConsumerGroupLag[]
}

export interface ServiceMetrics {
  processedCount: number
  duplicateSkippedCount: number
  errorCount: number
}

export interface ServiceStatusEvent {
  service: string
  up: boolean
  consumerState: ConsumerState
  chaosConfig: OrderChaosConfig | PaymentChaosConfig | InventoryChaosConfig | Record<string, unknown>
  metrics: ServiceMetrics
}

export interface DltRecord {
  id: number
  dltTopic: string
  dltPartition?: number
  dltOffset?: number
  originalTopic: string
  originalPartition: number
  originalOffset: number
  messageKey?: string | null
  traceId: string | null
  exceptionClass: string
  exceptionMessage: string
  payloadRaw?: string
  headers?: Record<string, string>
  status: DltRecordStatus
  replayedAt?: string | null
  createdAt: string
}

export interface AnomalyRecord {
  id: number
  anomalyType: AnomalyType
  severity: AnomalySeverity
  traceId: string | null
  orderId: string | null
  serviceName: string
  summary: string
  details?: Record<string, unknown>
  detectedAt: string
}

export interface TraceResponse {
  query: string
  traceId: string | null
  orderId: string | null
  events: ObservedEvent[]
  anomalies: AnomalyRecord[]
}

export interface OrderStateRow {
  id: string
  customerId: string
  productCode: string
  quantity: number
  amount: number
  status: string
  traceId: string
  keyStrategy: KeyStrategy
  createdAt: string
  updatedAt: string
}

export interface OutboxEventStateRow {
  id: number
  eventId: string
  aggregateId: string
  topic: string
  partitionKey: string | null
  eventType: EventType | string
  payload: Record<string, unknown>
  headers: Record<string, string>
  status: 'PENDING' | 'PUBLISHED' | 'FAILED'
  retryCount: number
  lastError: string | null
  createdAt: string
  publishedAt: string | null
}

export interface PaymentStateRow {
  id: number
  orderId: string
  eventId: string
  amount: number
  status: string
  failureReason: string | null
  createdAt: string
}

export interface ProcessedEventStateRow {
  eventId: string
  consumerGroup: string
  processedAt: string
}

export interface InventoryItemStateRow {
  productCode: string
  productName: string
  availableQty: number
  reservedQty: number
  updatedAt: string
}

export interface InventoryReservationStateRow {
  orderId: string
  productCode: string
  quantity: number
  status: string
  createdAt: string
  updatedAt: string
}

export interface DbStateSnapshot {
  orders: OrderStateRow[]
  outboxEvents: OutboxEventStateRow[]
  payments: PaymentStateRow[]
  paymentProcessedEvents: ProcessedEventStateRow[]
  inventoryItems: InventoryItemStateRow[]
  inventoryReservations: InventoryReservationStateRow[]
}

export interface CreateOrderRequest {
  customerId: string
  productCode: string
  quantity: number
  amount: number
  keyStrategy: KeyStrategy
}

export interface CreateOrderResponse {
  orderId: string
  traceId: string
  status: string
  outboxUsed: boolean
  published: boolean
}

export interface BurstOrderRequest {
  count: number
  productCode: string
  keyStrategy: KeyStrategy
  intervalMs: number
}

export interface CreateAndCancelRequest {
  productCode: string
  quantity: number
  keyStrategy: KeyStrategy
}

export interface PoisonPillRequest {
  targetTopic: string
  key: string | null
  rawPayload: string
}

export interface DuplicateInjectRequest {
  eventId: string
}

export interface ScenarioApplyRequest {
  phase: ScenarioPhase
  autoTrigger: boolean
}

export interface DltReplayRequest {
  editedPayload?: string
  overrideKey?: string
}

export interface DltReplayBatchRequest {
  ids: number[]
}

export type DltRecordedEvent = Pick<DltRecord,
  | 'id'
  | 'dltTopic'
  | 'originalTopic'
  | 'originalPartition'
  | 'originalOffset'
  | 'traceId'
  | 'exceptionClass'
  | 'exceptionMessage'
  | 'createdAt'
>

export interface ObservatorySsePayloads {
  MESSAGE_OBSERVED: ObservedEvent
  LAG_SNAPSHOT: LagSnapshot
  SERVICE_STATUS: ServiceStatusEvent
  DLT_RECORDED: DltRecordedEvent
  ANOMALY_DETECTED: AnomalyRecord
}


export interface TopologySnapshot {
  nodes?: { id: string; messageCount?: number }[]
  edges?: { id: string; source: string; target: string }[]
  serviceStatuses?: ServiceStatusEvent[] | Record<string, ServiceStatusEvent>
  nodeMessageCounts?: Record<string, number>
  chaos?: ChaosStateResponse
  clusterMode?: 'SINGLE' | 'HA'
}


export type ScenarioId =
  | 'dual-write-outbox'
  | 'duplicate-idempotency'
  | 'ordering-key'
  | 'hot-partition'
  | 'poison-pill'
  | 'blocking-vs-nonblocking'
  | 'slow-consumer-lag'
  | 'fanout-pause-resume'
  | 'saga-compensation'

export interface ScenarioApplyResponse {
  scenarioId: ScenarioId
  phase: ScenarioPhase
  autoTriggered: boolean
  summary: string
  appliedChaos: { [Service in ConsumerService]: ChaosStateResponse[Service]['chaosConfig'] }
  triggeredActions: string[]
  nextStep: string
}
