import { Activity, ArrowUp, Database, FlaskConical, Gauge, GitFork, RadioTower, ShieldAlert } from 'lucide-react'
import { useEffect, useState, type ReactNode } from 'react'
import { useObservatoryStore } from '../store/useObservatoryStore'

export type StudioTab = 'topology' | 'chaos' | 'lag' | 'trace' | 'dlt'

const views = {
  topology: { title: 'Topology', subtitle: '실시간 토폴로지', icon: GitFork },
  chaos: { title: 'Chaos Lab', subtitle: '발행 · Outbox · Idempotency', icon: FlaskConical },
  lag: { title: 'Lag Monitor', subtitle: 'Partition · Offset · Lag', icon: Gauge },
  trace: { title: 'Trace & State', subtitle: 'Trace 워터폴 · DB 정합성', icon: Database },
  dlt: { title: 'DLT Console', subtitle: 'DLT 검사 · Replay', icon: ShieldAlert },
} satisfies Record<StudioTab, { title: string; subtitle: string; icon: typeof GitFork }>

const tabs: StudioTab[] = ['topology', 'chaos', 'lag', 'trace', 'dlt']
const numberFormat = new Intl.NumberFormat('ko-KR')

interface LayoutProps {
  activeTab: StudioTab
  onTabChange: (tab: StudioTab) => void
  onScrollToTop: () => void
  children: ReactNode
}

export function Layout({ activeTab, onTabChange, onScrollToTop, children }: LayoutProps) {
  const [showScrollToTop, setShowScrollToTop] = useState(false)
  const sseConnected = useObservatoryStore((state) => state.sseConnected)
  const clusterMode = useObservatoryStore((state) => state.clusterMode)
  const totalLag = useObservatoryStore((state) =>
    state.lagSnapshot?.groups.reduce((total, group) => total + group.totalLag, 0),
  )
  const dltCount = useObservatoryStore((state) => state.dltCount)
  const anomalyCount = useObservatoryStore((state) => state.anomalies.length)
  const { title, subtitle } = views[activeTab]

  useEffect(() => {
    function updateVisibility() {
      setShowScrollToTop(window.scrollY > 240)
    }

    updateVisibility()
    window.addEventListener('scroll', updateVisibility, { passive: true })
    return () => window.removeEventListener('scroll', updateVisibility)
  }, [])

  return (
    <div className="min-h-screen bg-slate-950 lg:grid lg:grid-cols-[15rem_minmax(0,1fr)]">
      <aside className="border-b border-slate-800 bg-slate-900/80 p-4 lg:sticky lg:top-0 lg:h-screen lg:border-r lg:border-b-0">
        <div className="mb-5 flex items-center gap-3 px-2 lg:mb-11 lg:pt-3">
          <span className="grid size-10 shrink-0 place-items-center rounded-xl bg-teal-300 text-slate-950">
            <RadioTower size={22} aria-hidden="true" />
          </span>
          <div>
            <p className="font-semibold text-slate-100">Kafka Field Lab</p>
            <p className="text-xs text-slate-400">Order-to-Fulfillment</p>
          </div>
        </div>
        <nav aria-label="관제 화면" className="flex gap-2 overflow-x-auto pb-1 lg:flex-col">
          {tabs.map((tab) => {
            const { icon: Icon, title: label, subtitle: description } = views[tab]
            const active = tab === activeTab
            return (
              <button
                key={tab}
                type="button"
                aria-current={active ? 'page' : undefined}
                onClick={() => onTabChange(tab)}
                className={active
                  ? 'nav-button border-teal-400/35 bg-teal-400/10 text-teal-200'
                  : 'nav-button border-transparent text-slate-300 hover:bg-slate-800'}
              >
                <Icon size={18} className="shrink-0" aria-hidden="true" />
                <span>
                  <span className="block font-medium">{label}</span>
                  <span className="block text-xs text-slate-400">{description}</span>
                </span>
              </button>
            )
          })}
        </nav>
      </aside>

      <div className="min-w-0">
        <header className="flex flex-wrap items-center justify-between gap-x-8 gap-y-5 border-b border-slate-800 bg-slate-900/60 px-5 py-5 md:px-8">
          <div>
            <h1 className="text-2xl font-semibold tracking-tight text-white">{title}</h1>
            <p className="mt-1 text-sm text-slate-400">{subtitle}</p>
          </div>
          <div className="flex flex-wrap items-center gap-2" aria-label="클러스터 상태">
            <span role="status" className="status-pill">
              <span className={sseConnected
                ? 'size-2 rounded-full bg-emerald-400 motion-safe:animate-pulse'
                : 'size-2 rounded-full bg-rose-400'}
              />
              {sseConnected ? 'Live' : 'Disconnected'}
            </span>
            <span className="status-pill"><Activity size={14} aria-hidden="true" />{clusterMode === 'HA' ? '3-Broker HA' : '1-Broker KRaft'}</span>
            <span className="status-pill">Total Lag <strong className="counter text-teal-300">{totalLag === undefined ? '—' : numberFormat.format(totalLag)}</strong></span>
            <span className="status-pill">DLT <strong className="counter text-amber-300">{numberFormat.format(dltCount)}</strong></span>
            <span className="status-pill">Anomaly <strong className="counter text-rose-300">{numberFormat.format(anomalyCount)}</strong></span>
          </div>
        </header>

        <main className="mx-auto w-full max-w-[100rem] px-5 py-6 md:px-8 md:py-8">
          {children}
        </main>
      </div>

      {showScrollToTop && (
        <button
          type="button"
          aria-label="맨 위로 이동"
          onClick={onScrollToTop}
          className="fixed right-6 bottom-6 z-40 inline-flex items-center gap-2 rounded-xl border border-slate-700 bg-slate-900/95 px-4 py-3 text-sm font-medium text-slate-100 shadow-lg shadow-slate-950/50 transition-colors hover:border-teal-400/50 hover:text-teal-200 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-teal-300"
        >
          <ArrowUp size={16} className="text-teal-300" aria-hidden="true" />
          맨 위로
        </button>
      )}
    </div>
  )
}
