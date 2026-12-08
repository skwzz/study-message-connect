import { useLayoutEffect, useRef, useState } from 'react'
import { useObservatoryStream } from './api/useObservatoryStream'
import { Layout, type StudioTab } from './components/Layout'
import { ChaosLabPage } from './pages/ChaosLabPage'
import { DltConsolePage } from './pages/DltConsolePage'
import { LagMonitorPage } from './pages/LagMonitorPage'
import { TopologyPage } from './pages/TopologyPage'
import { TracePage } from './pages/TracePage'

const pages = {
  topology: TopologyPage,
  chaos: ChaosLabPage,
  lag: LagMonitorPage,
  trace: TracePage,
  dlt: DltConsolePage,
}

export default function App() {
  useObservatoryStream()
  const [activeTab, setActiveTab] = useState<StudioTab>('topology')
  const scrollPositions = useRef<Partial<Record<StudioTab, number>>>({})
  const scrollingToTop = useRef(false)
  const restoreFrame = useRef<number | null>(null)
  const Page = pages[activeTab]

  useLayoutEffect(() => {
    const top = scrollPositions.current[activeTab] ?? 0
    window.scrollTo({ top, behavior: 'instant' })
    restoreFrame.current = window.requestAnimationFrame(() => {
      window.scrollTo({ top, behavior: 'instant' })
      restoreFrame.current = null
    })

    function rememberScroll() {
      if (window.scrollY === 0) scrollingToTop.current = false
      if (restoreFrame.current === null && !scrollingToTop.current) {
        scrollPositions.current[activeTab] = window.scrollY
      }
    }

    function finishScrollToTop() {
      scrollingToTop.current = false
      rememberScroll()
    }

    window.addEventListener('scroll', rememberScroll, { passive: true })
    document.addEventListener('scrollend', finishScrollToTop)
    return () => {
      window.removeEventListener('scroll', rememberScroll)
      document.removeEventListener('scrollend', finishScrollToTop)
      if (restoreFrame.current !== null) {
        window.cancelAnimationFrame(restoreFrame.current)
        restoreFrame.current = null
      }
    }
  }, [activeTab])

  function scrollToTop() {
    if (restoreFrame.current !== null) {
      window.cancelAnimationFrame(restoreFrame.current)
      restoreFrame.current = null
    }
    scrollPositions.current[activeTab] = 0
    scrollingToTop.current = window.scrollY !== 0
    window.scrollTo({ top: 0, behavior: 'smooth' })
  }

  function changeTab(tab: StudioTab) {
    if (tab === activeTab) {
      scrollToTop()
      return
    }

    if (!scrollingToTop.current) {
      scrollPositions.current[activeTab] = window.scrollY
    }
    scrollingToTop.current = false
    setActiveTab(tab)
  }

  return (
    <Layout activeTab={activeTab} onTabChange={changeTab} onScrollToTop={scrollToTop}>
      <Page />
    </Layout>
  )
}

