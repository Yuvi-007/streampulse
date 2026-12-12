import { useCallback, useEffect, useMemo, useReducer, useState } from 'react'
import { api } from '../lib/api'
import { useSocket } from '../lib/useSocket'
import { useToast } from '../lib/toast'
import KpiRow from '../components/KpiRow'
import MetricsChart from '../components/MetricsChart'
import { Panel } from '../components/Panel'
import { CdnTable, CityMap, TopContent } from '../components/QoePanels'
import { AlertFeed, DemoControls, RetentionFeed, SwitchControls } from '../components/OpsPanels'
import GoldPanel from '../components/GoldPanel'

const CHART_WINDOW_MS = 60_000
const MAX_FEED = 25

const initial = {
  cdn: [],
  cities: [],
  top: [],
  alerts: {},
  atRisk: { count: 0, recovered: 0, top: [] },
  metrics: null,
  series: [],
  actions: [],
  commands: [],
  auto: null,
  nodes: [],
  ts: {},
}

const alertKey = (a) => `${a.scope}:${a.target}`

function point(metrics, t) {
  return { t, events_per_s: metrics.events_per_s, consumer_lag: metrics.consumer_lag, e2e_p95_ms: metrics.e2e_p95_ms }
}

function reducer(s, { type, data, at }) {
  switch (type) {
    case 'snapshot':
      return {
        ...s,
        cdn: data.cdn || [],
        cities: data.cities || [],
        top: data.top_content || [],
        alerts: Object.fromEntries((data.alerts || []).map((a) => [alertKey(a), a])),
        atRisk: data.at_risk || s.atRisk,
        metrics: data.metrics,
        series: data.metrics ? [point(data.metrics, at)] : s.series,
        actions: data.actions || [],
        commands: data.commands || [],
        auto: data.auto_switch,
        nodes: data.cdn_nodes || [],
        ts: { ...s.ts, snapshot: at },
      }
    case 'qoe':
      if (data?.kind === 'viewers_content') return { ...s, top: data.top_content || [], ts: { ...s.ts, top: at } }
      if (data?.kind === 'cdn_city') return { ...s, cdn: data.cdn || [], cities: data.cities || [], ts: { ...s.ts, qoe: at } }
      return s
    case 'alert': {
      if (!data?.scope) return s
      const alerts = { ...s.alerts }
      if (data.status === 'open') alerts[alertKey(data)] = data
      else delete alerts[alertKey(data)]
      return { ...s, alerts, ts: { ...s.ts, alerts: at } }
    }
    case 'metrics':
      return {
        ...s,
        metrics: data,
        series: [...s.series.filter((p) => p.t >= at - CHART_WINDOW_MS), point(data, at)],
        ts: { ...s.ts, metrics: at },
      }
    case 'atrisk':
      return { ...s, atRisk: { count: data.count, recovered: data.recovered, top: data.top || [] }, ts: { ...s.ts, atrisk: at } }
    case 'action':
      return { ...s, actions: [...(data.items || []), ...s.actions].slice(0, MAX_FEED), ts: { ...s.ts, actions: at } }
    case 'command':
      if (s.commands.some((c) => c.issued_at === data.issued_at && c.from_node === data.from_node)) return s
      return { ...s, commands: [data, ...s.commands].slice(0, 20) }
    case 'auto_switch':
      return { ...s, auto: data }
    default:
      return s
  }
}

export default function Noc() {
  const [s, dispatch] = useReducer(reducer, initial)
  const [busy, setBusy] = useState(false)
  const toast = useToast()

  useEffect(() => {
    const ctrl = new AbortController()
    api('/api/noc/snapshot', { signal: ctrl.signal })
      .then((data) => dispatch({ type: 'snapshot', data, at: Date.now() }))
      .catch((err) => {
        if (err.name !== 'AbortError') toast('Snapshot failed', { tone: 'error', body: err.message })
      })
    return () => ctrl.abort()
  }, [toast])

  const onMessage = useCallback((msg) => {
    dispatch({ type: msg.type, data: msg.data, at: Date.now() })
  }, [])
  const wsStatus = useSocket('/ws/noc', onMessage)

  const run = useCallback(
    async (label, fn) => {
      setBusy(true)
      try {
        return await fn()
      } catch (err) {
        toast(`${label} failed`, { tone: 'error', body: err.message })
        return null
      } finally {
        setBusy(false)
      }
    },
    [toast],
  )

  const onSwitch = useCallback(
    (from_node, to_node, percent) =>
      run('Switch', async () => {
        const cmd = await api('/api/cdn/switch', { method: 'POST', body: { from_node, to_node, percent } })
        dispatch({ type: 'command', data: cmd, at: Date.now() })
        toast(`SHIFT_TRAFFIC ${from_node} → ${to_node} (${percent}%)`, {
          tone: 'success',
          body: `cdn_commands p${cmd.kafka.partition}@${cmd.kafka.offset}`,
        })
      }),
    [run, toast],
  )

  const onAuto = useCallback(
    (enabled) =>
      run('Auto-switch', async () => {
        const st = await api('/api/cdn/auto-switch', { method: 'POST', body: { enabled } })
        dispatch({ type: 'auto_switch', data: st, at: Date.now() })
        toast(`Auto-switch ${st.enabled ? 'enabled' : 'disabled'}`, { tone: st.enabled ? 'success' : 'info' })
      }),
    [run, toast],
  )

  const onDemo = useCallback(
    (action, body, label) =>
      run(label, async () => {
        await api(`/api/demo/${action}`, { method: 'POST', body })
        toast(`${label} sent to simulator`, { tone: 'info' })
      }),
    [run, toast],
  )

  const alerts = useMemo(
    () => Object.values(s.alerts).sort((a, b) => String(b.raised_at).localeCompare(String(a.raised_at))),
    [s.alerts],
  )
  const alertKeys = useMemo(() => new Set(Object.keys(s.alerts)), [s.alerts])
  const viewers = useMemo(() => (s.cdn.length ? s.cdn.reduce((sum, n) => sum + (n.viewers || 0), 0) : null), [s.cdn])

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold text-slate-100">Network Operations Centre</h1>
          <p className="text-xs text-slate-500">Live cricket final · Redis pub/sub → WebSocket push (no polling)</p>
        </div>
        <div className="flex items-center gap-3">
          <span className={`text-xs ${wsStatus === 'live' ? 'text-emerald-400' : 'text-amber-300'}`}>ws/noc: {wsStatus}</span>
          <DemoControls onDemo={onDemo} busy={busy} />
        </div>
      </div>

      <KpiRow metrics={s.metrics} viewers={viewers} alerts={alerts.length} atRisk={s.atRisk} ts={s.ts} />

      <Panel title="Last 60 seconds" subtitle="events/s · consumer_lag · e2e_p95_ms (ch:metrics)" at={s.ts.metrics} bodyClass="py-2">
        <MetricsChart series={s.series} />
      </Panel>

      <div className="grid gap-3 xl:grid-cols-3">
        <Panel title="CDN health" subtitle="per node · 1-min tumbling window" at={s.ts.qoe}>
          <CdnTable cdn={s.cdn} alertKeys={alertKeys} />
        </Panel>
        <Panel title="City QoE" subtitle="bubble = viewers · colour = rebuffer ratio" at={s.ts.qoe}>
          <CityMap cities={s.cities} />
        </Panel>
        <Panel title={`QoE alerts (${alerts.length})`} subtitle="alerts:active keyed {scope}:{target}" at={s.ts.qoe}>
          <AlertFeed alerts={alerts} cdn={s.cdn} onSwitch={onSwitch} busy={busy} />
        </Panel>
      </div>

      <div className="grid gap-3 xl:grid-cols-3">
        <Panel title="CDN traffic switch" subtitle="POST /api/cdn/switch → Kafka cdn_commands">
          <SwitchControls nodes={s.nodes} auto={s.auto} onAuto={onAuto} onSwitch={onSwitch} commands={s.commands} busy={busy} />
        </Panel>
        <Panel title="At-risk & retention" subtitle="churn model → LOWER_BITRATE actions" at={s.ts.atrisk ?? s.ts.snapshot}>
          <RetentionFeed atRisk={s.atRisk} actions={s.actions} />
        </Panel>
        <Panel title="Top content" subtitle="live viewers per title" at={s.ts.top}>
          <TopContent items={s.top} />
        </Panel>
      </div>

      <Panel title="Gold insights" subtitle="batch ETL · Parquet lake via DuckDB">
        <GoldPanel limit={8} />
      </Panel>
    </div>
  )
}
