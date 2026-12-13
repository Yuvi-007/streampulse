import { useCallback, useEffect, useMemo, useReducer, useState } from 'react'
import { api } from '../lib/api'
import { useSocket } from '../lib/useSocket'
import { useToast } from '../lib/toast'
import { Link } from 'react-router-dom'
import KpiRow from '../components/KpiRow'
import MetricsChart from '../components/MetricsChart'
import { Button, ConnectionBadge, Panel } from '../components/Panel'
import { CdnTable, CityMap, TopContent } from '../components/QoePanels'
import { AlertFeed, DemoGuide, RetentionFeed, SwitchControls, sourceNode } from '../components/OpsPanels'
import GoldPanel from '../components/GoldPanel'
import { fmtInt, fmtPct, ratioTone } from '../lib/format'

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

const GLOW = {
  loading: ['rgb(107 112 121 / 0.35)', 'rgb(107 112 121 / 0.25)'],
  ok: ['rgb(45 212 191 / 0.55)', 'rgb(138 180 255 / 0.35)'],
  warn: ['rgb(245 181 68 / 0.5)', 'rgb(45 212 191 / 0.45)'],
  bad: ['rgb(255 106 61 / 0.7)', 'rgb(45 212 191 / 0.35)'],
}

function Fact({ value, label, tone = 'text-fg' }) {
  return (
    <div className="min-w-0">
      <div className={`num font-display text-4xl font-semibold sm:text-5xl ${tone}`}>{value}</div>
      <div className="mt-1 text-[13px] text-dim">{label}</div>
    </div>
  )
}

/** The first thing on the page: one plain sentence saying whether the match is streaming well. */
function StatusHero({ s, alerts, viewers, onSwitch, busy, wsStatus }) {
  const healthy = s.cdn.filter((n) => ratioTone(n.rebuffer_ratio) === 'good').length
  const shaky = s.cdn.filter((n) => ratioTone(n.rebuffer_ratio) === 'warn')
  const top = alerts[0]
  const state = !s.cdn.length ? 'loading' : alerts.length ? 'bad' : shaky.length ? 'warn' : 'ok'

  let headline
  let detail
  if (state === 'loading') {
    headline = 'Connecting to the live match…'
    detail = 'The first one-minute health report arrives shortly after the stream processor starts.'
  } else if (state === 'bad') {
    const node = top.scope === 'cdn_node' ? s.cdn.find((n) => n.cdn_node === top.target) : null
    const place = top.scope === 'cdn_node' ? `The ${node?.city || top.target} server` : `Viewers in ${top.target}`
    headline = `${place} ${top.scope === 'cdn_node' ? 'is' : 'are'} buffering. ${alerts.length > 1 ? `${alerts.length} problems need attention.` : 'Fans are noticing.'}`
    detail = `${fmtInt(top.viewers)} viewers on ${top.target} spend ${fmtPct(top.rebuffer_ratio)} of their time watching a spinner, above the 2% limit. Move them to a healthy server to fix it.`
  } else if (state === 'warn') {
    headline = `Mostly smooth, with a little buffering in ${shaky.map((n) => n.city).join(' and ')}.`
    detail = 'Nothing has crossed the 2% limit yet. StreamPulse will raise an alert the moment it does.'
  } else {
    headline = 'Every stream is playing smoothly.'
    detail = `StreamPulse watches every fan of the cricket final in real time. If video starts buffering anywhere, it flags the server within a minute, moves viewers to a healthy one, and uses AI to keep at-risk fans from leaving.`
  }

  const [a, b] = GLOW[state]
  const from = top ? sourceNode(top, s.cdn) : null

  return (
    <section className="relative isolate overflow-hidden rounded-3xl border border-line bg-panel px-6 py-8 sm:px-10 sm:py-10" style={{ '--glow-a': a, '--glow-b': b }}>
      <div className="stage-glow -z-10" aria-hidden="true" />
      <div className="absolute inset-0 -z-10 bg-gradient-to-b from-panel/10 via-panel/30 to-panel/60" aria-hidden="true" />
      <div className="flex flex-wrap items-center justify-between gap-3">
        <span className="inline-flex items-center gap-2 rounded-full border border-line-strong bg-ink/60 px-3 py-1 text-xs text-fg">
          <span className="h-2 w-2 rounded-full bg-bad" /> Live: Cricket final, last over
        </span>
        <ConnectionBadge status={wsStatus} />
      </div>
      <div className="mt-6 grid items-end gap-8 lg:grid-cols-[1.4fr_1fr]">
        <div className="max-w-2xl">
          <h1 className="font-display text-3xl leading-[1.08] font-semibold text-balance text-white sm:text-[44px]" aria-live="polite">
            {headline}
          </h1>
          <p className="mt-4 max-w-xl text-[15px] leading-relaxed text-dim">{detail}</p>
          <div className="mt-6 flex flex-wrap gap-2">
            {state === 'bad' && from && top.suggested_target ? (
              <>
                <Button tone="primary" size="md" disabled={busy} onClick={() => onSwitch(from, top.suggested_target, 60)}>
                  Move 60% of viewers to {top.suggested_target}
                </Button>
                <Button size="md" onClick={() => document.getElementById('alerts')?.scrollIntoView()}>
                  See the details
                </Button>
              </>
            ) : (
              <>
                <Button tone="primary" size="md" onClick={() => document.getElementById('demo')?.scrollIntoView()}>
                  Try the 3-step demo
                </Button>
                <Link
                  to="/viewer"
                  className="inline-flex items-center rounded-full border border-line-strong bg-raised px-4 py-2 text-sm font-medium text-fg transition hover:border-faint"
                >
                  See a viewer’s screen
                </Link>
              </>
            )}
          </div>
        </div>
        <div className="grid grid-cols-3 gap-4 border-t border-line pt-6 lg:border-t-0 lg:border-l lg:pt-0 lg:pl-8">
          <Fact value={fmtInt(viewers)} label="fans watching now" />
          <Fact
            value={s.cdn.length ? `${healthy}/${s.cdn.length}` : '—'}
            label="servers running smoothly"
            tone={state === 'bad' ? 'text-bad' : state === 'warn' ? 'text-warn' : 'text-ok'}
          />
          <Fact value={fmtInt(s.atRisk?.count)} label="fans the AI is trying to keep" tone={s.atRisk?.count ? 'text-warn' : 'text-fg'} />
        </div>
      </div>
    </section>
  )
}

function SectionHeading({ title, children }) {
  return (
    <div className="max-w-3xl pt-6">
      <h2 className="font-display text-2xl font-semibold text-fg">{title}</h2>
      {children && <p className="mt-1.5 text-[14px] leading-relaxed text-dim">{children}</p>}
    </div>
  )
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
        if (err.name !== 'AbortError') toast('Could not load the current state', { tone: 'error', body: `${err.message}. Live updates will fill the page in.` })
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
      run('Moving viewers', async () => {
        const cmd = await api('/api/cdn/switch', { method: 'POST', body: { from_node, to_node, percent } })
        dispatch({ type: 'command', data: cmd, at: Date.now() })
        toast(`Moving ${percent}% of viewers from ${from_node} to ${to_node}`, {
          tone: 'success',
          body: `Command sent to the CDN (Kafka cdn_commands, partition ${cmd.kafka.partition}, offset ${cmd.kafka.offset}).`,
        })
        return true
      }),
    [run, toast],
  )

  const onAuto = useCallback(
    (enabled) =>
      run('Auto-fix', async () => {
        const st = await api('/api/cdn/auto-switch', { method: 'POST', body: { enabled } })
        dispatch({ type: 'auto_switch', data: st, at: Date.now() })
        toast(st.enabled ? 'Auto-fix is on' : 'Auto-fix is off', {
          tone: st.enabled ? 'success' : 'info',
          body: st.enabled ? 'Struggling servers will have viewers moved automatically.' : 'You will need to move viewers yourself.',
        })
        return true
      }),
    [run, toast],
  )

  const onDemo = useCallback(
    (action, body, label) =>
      run(label, async () => {
        await api(`/api/demo/${action}`, { method: 'POST', body })
        toast(`${label}: sent to the simulator`, { tone: 'info' })
        return true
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
    <div className="space-y-4">
      <StatusHero s={s} alerts={alerts} viewers={viewers} onSwitch={onSwitch} busy={busy} wsStatus={wsStatus} />

      <Panel
        id="demo"
        title="Try it yourself"
        subtitle="Three steps show the whole loop: a server fails, StreamPulse notices, and viewers are moved somewhere healthy."
        help="These buttons talk to the traffic simulator that stands in for real viewers' video players. It sends heartbeats into Kafka, Spark turns them into one-minute health reports, and this page receives them over a WebSocket. Nothing is pre-recorded."
      >
        <DemoGuide onDemo={onDemo} onAuto={onAuto} auto={s.auto} alerts={alerts.length} busy={busy} />
      </Panel>

      <div className="grid gap-4 xl:grid-cols-3">
        <Panel
          className="xl:col-span-2"
          title="Where are people watching?"
          subtitle="Each circle is a city. Size shows how many fans are watching; colour shows how smooth their video is."
          help="Buffering is the share of watch time spent waiting for video to load, measured per city every minute by Spark Structured Streaming. Under 1% feels smooth. Over 2% raises an alert."
          at={s.ts.qoe}
          staleAfter={75}
        >
          <CityMap cities={s.cities} />
        </Panel>
        <Panel
          id="alerts"
          title={alerts.length ? `What needs attention (${alerts.length})` : 'What needs attention'}
          subtitle="Problems appear here the moment a server or city crosses the 2% buffering limit."
          help="Alerts are raised by the stream processor and kept in Redis (alerts:active). Each one suggests the healthiest server nearby. Moving viewers sends a SHIFT_TRAFFIC command to the CDN through Kafka."
          at={s.ts.alerts ?? s.ts.qoe}
          staleAfter={75}
        >
          <AlertFeed alerts={alerts} cdn={s.cdn} onSwitch={onSwitch} busy={busy} />
        </Panel>
      </div>

      <div className="grid gap-4 xl:grid-cols-5">
        <Panel
          className="xl:col-span-3"
          title="How is each server doing?"
          subtitle="Video reaches fans through content delivery network (CDN) servers spread across India."
          help="Each row is one CDN server, summarised over a one-minute window: how many viewers it serves, how much of their time is spent buffering, and the average picture quality it delivers."
          at={s.ts.qoe}
          staleAfter={75}
        >
          <CdnTable cdn={s.cdn} alertKeys={alertKeys} />
        </Panel>
        <Panel
          className="xl:col-span-2"
          title="Move viewers between servers"
          subtitle="Shift fans off a struggling server, by hand or automatically."
          help="Each move is a SHIFT_TRAFFIC command published to the Kafka topic cdn_commands, which the CDN simulator obeys. Auto-fix does the same thing for you whenever a server alert opens."
        >
          <SwitchControls nodes={s.nodes} auto={s.auto} onAuto={onAuto} onSwitch={onSwitch} commands={s.commands} busy={busy} />
        </Panel>
      </div>

      <div className="grid gap-4 xl:grid-cols-2">
        <Panel
          title="Who is about to stop watching?"
          subtitle="An AI model predicts which fans are likely to quit, and steps in before they do."
          help="A LightGBM churn model scores every active session from its recent buffering, bitrate and behaviour. Sessions with a quit risk of 30% or more are flagged, and the player is told to drop to a lower bitrate (LOWER_BITRATE) so the video stops stalling."
          at={s.ts.atrisk ?? s.ts.snapshot}
          staleAfter={30}
        >
          <RetentionFeed atRisk={s.atRisk} actions={s.actions} />
        </Panel>
        <Panel
          title="What are people watching?"
          subtitle="Titles ranked by how many fans are watching right now."
          at={s.ts.top}
          staleAfter={75}
        >
          <TopContent items={s.top} />
        </Panel>
      </div>

      <SectionHeading title="Under the hood">
        How fast StreamPulse turns a constant stream of player heartbeats into the picture above. These numbers prove the pipeline is keeping up in real time.
      </SectionHeading>
      <KpiRow metrics={s.metrics} ts={s.ts} />
      <Panel
        title="The last 60 seconds"
        subtitle="Throughput, backlog and delay, refreshed every second."
        help="Pushed from Redis pub/sub (ch:metrics) to this page over a WebSocket. There is no polling."
        at={s.ts.metrics}
      >
        <MetricsChart series={s.series} />
      </Panel>

      <SectionHeading title="Daily reports">
        Every night a batch job cleans the raw events (Bronze, then Silver) and builds summary tables (Gold). Here is the latest day.
      </SectionHeading>
      <Panel title="Watch time and server quality" subtitle="Switch tables or pick an earlier day.">
        <GoldPanel limit={8} />
      </Panel>
    </div>
  )
}
