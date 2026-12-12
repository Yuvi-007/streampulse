import { useEffect, useState } from 'react'
import { Button, Empty } from './Panel'
import { fmtInt, fmtPct, isNum, qualityOf } from '../lib/format'
import { istTime } from '../lib/time'

/** Pick the node to drain for an alert: the node itself, or the worst node in an alerting city. */
function sourceNode(alert, cdn) {
  if (alert.scope === 'cdn_node') return alert.target
  const inCity = cdn.filter((n) => n.city === alert.target)
  inCity.sort((a, b) => (b.rebuffer_ratio || 0) - (a.rebuffer_ratio || 0))
  return inCity[0]?.cdn_node || null
}

/** Active {scope}:{target} alerts (alerts:active / ch:alerts) with one-click "Apply switch". */
export function AlertFeed({ alerts, cdn, onSwitch, busy }) {
  if (!alerts.length) {
    return <Empty>No open QoE alerts · every node and city is under 2 % rebuffering</Empty>
  }
  return (
    <ul className="space-y-2">
      {alerts.map((a) => {
        const from = sourceNode(a, cdn)
        const to = a.suggested_target
        const key = `${a.scope}:${a.target}`
        return (
          <li key={key} className="animate-slide-in rounded-lg border border-rose-500/30 bg-rose-500/5 p-3">
            <div className="flex items-start justify-between gap-3">
              <div className="min-w-0">
                <div className="flex items-center gap-2">
                  <span className="rounded bg-rose-500/20 px-1.5 py-0.5 font-mono text-[10px] text-rose-200">{a.scope}</span>
                  <span className="font-mono text-sm font-semibold text-rose-100">{a.target}</span>
                </div>
                <div className="num mt-1 text-xs text-slate-300">
                  rebuffer <b className="text-rose-300">{fmtPct(a.rebuffer_ratio)}</b> · {fmtInt(a.viewers)} viewers
                </div>
                <div className="mt-0.5 text-[11px] text-slate-500">
                  raised {istTime(a.raised_at)} IST · window {istTime(a.window_start)} · {a.alert_id}
                </div>
              </div>
              <Button
                tone="danger"
                disabled={!from || !to || busy}
                onClick={() => onSwitch(from, to, 60)}
                title={to ? `Shift 60% of ${from} traffic to ${to}` : 'No healthy node suggested'}
              >
                Apply switch {from && to ? `${from} → ${to}` : ''}
              </Button>
            </div>
          </li>
        )
      })}
    </ul>
  )
}

/** Manual SHIFT_TRAFFIC form + Auto-Switch toggle + recent cdn_commands. */
export function SwitchControls({ nodes, auto, onAuto, onSwitch, commands, busy }) {
  const ids = nodes.map((n) => n.cdn_node)
  const [from, setFrom] = useState('PUN-01')
  const [to, setTo] = useState('MUM-02')
  const [percent, setPercent] = useState(60)

  useEffect(() => {
    if (ids.length && !ids.includes(from)) setFrom(ids[0])
    if (ids.length && !ids.includes(to)) setTo(ids[1] || ids[0])
  }, [ids.join(',')]) // eslint-disable-line react-hooks/exhaustive-deps

  const select = 'rounded-md border border-slate-700 bg-slate-950 px-2 py-1.5 font-mono text-xs text-slate-200'
  return (
    <div className="space-y-3">
      <div className="flex items-center justify-between rounded-lg border border-slate-800 bg-slate-950/40 px-3 py-2">
        <div>
          <div className="text-xs font-medium text-slate-200">Auto-switch</div>
          <div className="text-[11px] text-slate-500">
            On a node alert, shift {auto?.percent ?? 60}% to the suggested node
          </div>
        </div>
        <button
          type="button"
          role="switch"
          aria-checked={!!auto?.enabled}
          aria-label="Auto-switch"
          onClick={() => onAuto(!auto?.enabled)}
          className={`relative h-6 w-11 rounded-full transition ${auto?.enabled ? 'bg-emerald-500' : 'bg-slate-700'}`}
        >
          <span className={`absolute top-0.5 h-5 w-5 rounded-full bg-white shadow transition-all ${auto?.enabled ? 'left-5.5' : 'left-0.5'}`} />
        </button>
      </div>

      <form
        className="flex flex-wrap items-end gap-2"
        onSubmit={(e) => {
          e.preventDefault()
          onSwitch(from, to, Number(percent))
        }}
      >
        <label className="flex flex-col gap-1 text-[10px] tracking-wide text-slate-500 uppercase">
          From
          <select className={select} value={from} onChange={(e) => setFrom(e.target.value)}>
            {ids.map((id) => <option key={id}>{id}</option>)}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-[10px] tracking-wide text-slate-500 uppercase">
          To
          <select className={select} value={to} onChange={(e) => setTo(e.target.value)}>
            {ids.map((id) => <option key={id}>{id}</option>)}
          </select>
        </label>
        <label className="flex flex-col gap-1 text-[10px] tracking-wide text-slate-500 uppercase">
          Percent
          <input
            className={`${select} w-16`}
            type="number"
            min={1}
            max={100}
            value={percent}
            onChange={(e) => setPercent(e.target.value)}
          />
        </label>
        <Button type="submit" tone="primary" disabled={busy || from === to}>
          Apply switch
        </Button>
      </form>

      <div>
        <div className="mb-1 text-[10px] tracking-wide text-slate-500 uppercase">Recent cdn_commands</div>
        {commands.length ? (
          <ul className="max-h-32 space-y-1 overflow-y-auto text-xs scrollbar-thin">
            {commands.map((c) => (
              <li key={`${c.issued_at}-${c.from_node}`} className="num flex justify-between gap-2 text-slate-300">
                <span className="font-mono">
                  {c.from_node} → {c.to_node} · {c.percent}%
                  <span className={`ml-2 rounded px-1 text-[10px] ${c.requested_by === 'auto' ? 'bg-emerald-500/20 text-emerald-200' : 'bg-sky-500/20 text-sky-200'}`}>
                    {c.requested_by}
                  </span>
                </span>
                <span className="text-slate-500">
                  {istTime(c.issued_at)}
                  {c.kafka && ` · p${c.kafka.partition}@${c.kafka.offset}`}
                </span>
              </li>
            ))}
          </ul>
        ) : (
          <div className="text-xs text-slate-500">No switches issued in this backend session</div>
        )}
      </div>
    </div>
  )
}

/** At-risk sessions (atrisk:sessions) + LOWER_BITRATE retention actions (ch:actions). */
export function RetentionFeed({ atRisk, actions }) {
  const top = atRisk?.top || []
  return (
    <div className="space-y-3">
      <div className="grid grid-cols-2 gap-2">
        <div className="rounded-lg border border-amber-500/20 bg-amber-500/5 px-3 py-2">
          <div className="text-[10px] tracking-wide text-amber-300/80 uppercase">At-risk sessions</div>
          <div className="num text-xl font-semibold text-amber-200">{fmtInt(atRisk?.count)}</div>
        </div>
        <div className="rounded-lg border border-emerald-500/20 bg-emerald-500/5 px-3 py-2">
          <div className="text-[10px] tracking-wide text-emerald-300/80 uppercase">Recovered</div>
          <div className="num text-xl font-semibold text-emerald-200">{fmtInt(atRisk?.recovered)}</div>
        </div>
      </div>

      {top.length > 0 && (
        <ul className="space-y-1 text-xs">
          {top.slice(0, 5).map((s) => (
            <li key={s.session_id} className="num flex justify-between text-slate-300">
              <span className="font-mono">{s.session_id}</span>
              <span className="text-slate-500">
                {s.cdn_node || '—'} · {s.quality_label || '—'} · <b className="text-amber-300">{isNum(s.churn_score) ? s.churn_score.toFixed(2) : '—'}</b>
              </span>
            </li>
          ))}
        </ul>
      )}

      <div>
        <div className="mb-1 text-[10px] tracking-wide text-slate-500 uppercase">Retention actions (player_actions)</div>
        {actions.length ? (
          <ul className="max-h-40 space-y-1 overflow-y-auto text-xs scrollbar-thin">
            {actions.map((a, i) => (
              <li key={`${a.session_id}-${a.scored_at}-${i}`} className="num flex justify-between gap-2">
                <span className="font-mono text-slate-300">{a.session_id}</span>
                <span className="text-slate-400">
                  {a.action === 'LOWER_BITRATE'
                    ? `${qualityOf(a.from_kbps) || a.from_kbps} → ${qualityOf(a.to_kbps) || a.to_kbps}`
                    : a.action}{' '}
                  · churn {isNum(a.churn_score) ? a.churn_score.toFixed(2) : '—'} · {istTime(a.scored_at)}
                </span>
              </li>
            ))}
          </ul>
        ) : (
          <div className="text-xs text-slate-500">No retention actions yet · ml-scorer publishes them on ch:actions</div>
        )}
      </div>
    </div>
  )
}

const DEMO_ACTIONS = [
  { action: 'surge', label: 'Surge 5x', body: { factor: 5 }, tone: 'default' },
  { action: 'cdn-fault', label: 'Pune fault', body: { node: 'PUN-01', buffer_rate: 0.08 }, tone: 'danger' },
  { action: 'match-end', label: 'Match end', body: undefined, tone: 'default' },
  { action: 'reset', label: 'Reset', body: undefined, tone: 'ghost' },
]

/** Demo control panel -> POST /api/demo/* -> simulator control API. */
export function DemoControls({ onDemo, busy }) {
  return (
    <div className="flex flex-wrap gap-2">
      {DEMO_ACTIONS.map((d) => (
        <Button key={d.action} tone={d.tone} disabled={busy} onClick={() => onDemo(d.action, d.body, d.label)}>
          {d.label}
        </Button>
      ))}
    </div>
  )
}
