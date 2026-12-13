import { useEffect, useState } from 'react'
import { Button, Chip, Empty } from './Panel'
import { fmtInt, fmtPct, isNum, qualityOf, TONE_FILL } from '../lib/format'
import { istTime } from '../lib/time'

/** Pick the node to drain for an alert: the node itself, or the worst node in an alerting city. */
export function sourceNode(alert, cdn) {
  if (alert.scope === 'cdn_node') return alert.target
  const inCity = cdn.filter((n) => n.city === alert.target)
  inCity.sort((a, b) => (b.rebuffer_ratio || 0) - (a.rebuffer_ratio || 0))
  return inCity[0]?.cdn_node || null
}

function CheckIcon({ className = 'h-5 w-5' }) {
  return (
    <svg viewBox="0 0 20 20" className={className} aria-hidden="true">
      <circle cx="10" cy="10" r="9" fill="none" stroke="currentColor" strokeWidth="1.5" />
      <path d="M6 10.5l2.5 2.5L14 7.5" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  )
}

/** Open alerts (alerts:active / ch:alerts) written as plain sentences, each with a one-click fix. */
export function AlertFeed({ alerts, cdn, onSwitch, busy }) {
  if (!alerts.length) {
    return (
      <Empty icon={<CheckIcon className="h-7 w-7 text-ok" />}>
        <span className="text-dim">Nothing needs attention.</span> Every server and city is under the 2% buffering limit. Use “Break a server”
        in the demo above to see an alert appear here.
      </Empty>
    )
  }
  return (
    <ul className="space-y-3">
      {alerts.map((a) => {
        const from = sourceNode(a, cdn)
        const to = a.suggested_target
        const isNode = a.scope === 'cdn_node'
        const node = isNode ? cdn.find((n) => n.cdn_node === a.target) : null
        const place = isNode ? `Server ${a.target}${node?.city ? ` in ${node.city}` : ''}` : `Viewers in ${a.target}`
        return (
          <li key={`${a.scope}:${a.target}`} className="animate-slide-in rounded-xl border border-bad/35 bg-bad/[0.07] p-4">
            <div className="flex items-center justify-between gap-2">
              <Chip color={TONE_FILL.bad}>{isNode ? 'Server problem' : 'City problem'}</Chip>
              <span className="num text-xs text-faint">since {istTime(a.raised_at)} IST</span>
            </div>
            <p className="mt-2.5 text-[15px] leading-snug font-semibold text-fg">
              {place} {isNode ? 'is struggling' : 'are buffering too much'}
            </p>
            <p className="num mt-1 text-[13px] leading-snug text-dim">
              Video is buffering <b className="font-semibold text-bad">{fmtPct(a.rebuffer_ratio)}</b> of the time (limit 2%) for{' '}
              {fmtInt(a.viewers)} viewers.
            </p>
            {from && to ? (
              <Button tone="primary" size="md" className="mt-3 w-full" disabled={busy} onClick={() => onSwitch(from, to, 60)}>
                Move 60% of viewers from {from} to {to}
              </Button>
            ) : (
              <p className="mt-3 text-xs text-faint">No healthy server is available to take these viewers yet.</p>
            )}
          </li>
        )
      })}
    </ul>
  )
}

function Toggle({ on, onChange, label, disabled }) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={on}
      aria-label={label}
      disabled={disabled}
      onClick={() => onChange(!on)}
      className={`relative h-7 w-12 shrink-0 rounded-full transition disabled:opacity-50 ${on ? 'bg-ok' : 'bg-line-strong'}`}
    >
      <span className={`absolute top-1 h-5 w-5 rounded-full bg-white shadow transition-all ${on ? 'left-6' : 'left-1'}`} />
    </button>
  )
}

/** Manual SHIFT_TRAFFIC form, the auto-fix toggle and the recent cdn_commands. */
export function SwitchControls({ nodes, auto, onAuto, onSwitch, commands, busy }) {
  const ids = nodes.map((n) => n.cdn_node)
  const [from, setFrom] = useState('PUN-01')
  const [to, setTo] = useState('MUM-02')
  const [percent, setPercent] = useState(60)

  useEffect(() => {
    if (ids.length && !ids.includes(from)) setFrom(ids[0])
    if (ids.length && !ids.includes(to)) setTo(ids[1] || ids[0])
  }, [ids.join(',')]) // eslint-disable-line react-hooks/exhaustive-deps

  const select = 'w-full rounded-lg border border-line-strong bg-raised px-3 py-2 text-[13px] text-fg'
  return (
    <div className="space-y-4">
      <div className={`flex items-center justify-between gap-4 rounded-xl border px-4 py-3 transition ${auto?.enabled ? 'border-ok/40 bg-ok/[0.07]' : 'border-line bg-raised/50'}`}>
        <div>
          <div className="text-sm font-medium text-fg">Auto-fix {auto?.enabled ? 'is on' : 'is off'}</div>
          <div className="mt-0.5 text-xs leading-snug text-dim">
            When a server struggles, automatically move {auto?.percent ?? 60}% of its viewers to the suggested healthy server.
          </div>
        </div>
        <Toggle on={!!auto?.enabled} onChange={onAuto} label="Auto-fix" disabled={busy} />
      </div>

      <form
        className="space-y-3"
        onSubmit={(e) => {
          e.preventDefault()
          onSwitch(from, to, Number(percent))
        }}
      >
        <div className="text-sm font-medium text-fg">Or move viewers yourself</div>
        <div className="grid grid-cols-[1fr_auto_1fr] items-end gap-2">
          <label className="flex flex-col gap-1 text-xs text-dim">
            From server
            <select className={select} value={from} onChange={(e) => setFrom(e.target.value)}>
              {ids.map((id) => <option key={id}>{id}</option>)}
            </select>
          </label>
          <span className="pb-2 text-faint" aria-hidden="true">to</span>
          <label className="flex flex-col gap-1 text-xs text-dim">
            To server
            <select className={select} value={to} onChange={(e) => setTo(e.target.value)}>
              {ids.map((id) => <option key={id}>{id}</option>)}
            </select>
          </label>
        </div>
        <label className="block text-xs text-dim">
          <span className="flex justify-between">
            Share of viewers to move <b className="num font-semibold text-fg">{percent}%</b>
          </span>
          <input
            type="range"
            min={10}
            max={100}
            step={10}
            value={percent}
            onChange={(e) => setPercent(Number(e.target.value))}
            className="mt-2 w-full accent-ok"
          />
        </label>
        <Button type="submit" tone="primary" size="md" className="w-full" disabled={busy || from === to || !ids.length}>
          {from === to ? 'Pick two different servers' : `Move ${percent}% of viewers`}
        </Button>
      </form>

      <div>
        <div className="mb-1.5 text-xs text-faint">Recent moves</div>
        {commands.length ? (
          <ul className="max-h-36 space-y-1 overflow-y-auto pr-1 text-[13px] scrollbar-thin">
            {commands.map((c) => (
              <li key={`${c.issued_at}-${c.from_node}`} className="num flex items-center justify-between gap-2 rounded-lg px-2 py-1.5 odd:bg-raised/50">
                <span className="text-fg">
                  {c.from_node} to {c.to_node}, {c.percent}%
                </span>
                <span className="flex items-center gap-2 text-xs text-faint">
                  <Chip color={c.requested_by === 'auto' ? TONE_FILL.good : '#8ab4ff'}>{c.requested_by === 'auto' ? 'Auto-fix' : 'You'}</Chip>
                  {istTime(c.issued_at)}
                </span>
              </li>
            ))}
          </ul>
        ) : (
          <p className="text-xs text-faint">No viewers moved yet.</p>
        )}
      </div>
    </div>
  )
}

/** At-risk sessions (atrisk:sessions) and LOWER_BITRATE retention actions (ch:actions). */
export function RetentionFeed({ atRisk, actions }) {
  const top = atRisk?.top || []
  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3">
        <div className="rounded-xl border border-warn/25 bg-warn/[0.06] px-4 py-3">
          <div className="num font-display text-3xl font-semibold text-warn">{fmtInt(atRisk?.count)}</div>
          <div className="mt-0.5 text-xs text-dim">likely to quit right now</div>
        </div>
        <div className="rounded-xl border border-ok/25 bg-ok/[0.06] px-4 py-3">
          <div className="num font-display text-3xl font-semibold text-ok">{fmtInt(atRisk?.recovered)}</div>
          <div className="mt-0.5 text-xs text-dim">kept watching after the AI stepped in</div>
        </div>
      </div>

      {top.length > 0 && (
        <div>
          <div className="mb-1.5 text-xs text-faint">Highest risk right now</div>
          <ul className="space-y-1 text-[13px]">
            {top.slice(0, 4).map((s) => (
              <li key={s.session_id} className="num flex items-center justify-between gap-2 rounded-lg px-2 py-1.5 odd:bg-raised/50">
                <span className="truncate text-dim">
                  <span className="text-fg">{s.session_id}</span> on {s.cdn_node || '—'}, {s.quality_label || '—'}
                </span>
                <RiskBadge score={s.churn_score} />
              </li>
            ))}
          </ul>
        </div>
      )}

      <div>
        <div className="mb-1.5 text-xs text-faint">What the AI did</div>
        {actions.length ? (
          <ul className="max-h-40 space-y-1 overflow-y-auto pr-1 text-[13px] scrollbar-thin">
            {actions.map((a, i) => (
              <li key={`${a.session_id}-${a.scored_at}-${i}`} className="num rounded-lg px-2 py-1.5 odd:bg-raised/50">
                <div className="flex justify-between gap-2">
                  <span className="text-fg">
                    {a.action === 'LOWER_BITRATE'
                      ? `Lowered quality ${qualityOf(a.from_kbps) || a.from_kbps} to ${qualityOf(a.to_kbps) || a.to_kbps}`
                      : a.action}
                  </span>
                  <span className="text-xs text-faint">{istTime(a.scored_at)}</span>
                </div>
                <div className="text-xs text-faint">
                  for {a.session_id}, quit risk {isNum(a.churn_score) ? `${Math.round(a.churn_score * 100)}%` : '—'}
                </div>
              </li>
            ))}
          </ul>
        ) : (
          <p className="text-xs leading-snug text-faint">
            No interventions yet. When a viewer’s quit risk passes 30%, the AI lowers their video quality to stop the buffering, and it shows up here.
          </p>
        )}
      </div>
    </div>
  )
}

export function RiskBadge({ score }) {
  if (!isNum(score)) return <span className="text-faint">—</span>
  const pct = Math.round(score * 100)
  const color = score >= 0.3 ? TONE_FILL.warn : TONE_FILL.good
  return <Chip color={color}>{pct}% risk</Chip>
}

const SCENARIOS = [
  { action: 'surge', label: 'Send 5× more viewers', body: { factor: 5 }, hint: 'Simulates a last-over rush of fans' },
  { action: 'match-end', label: 'End the match', body: undefined, hint: 'Viewers start leaving' },
]

/**
 * Guided demo: break a server, fix it, reset. Each step calls the simulator through POST /api/demo/*
 * or the CDN auto-switch API, so judges can see the whole loop without knowing the system.
 */
export function DemoGuide({ onDemo, onAuto, auto, alerts, busy }) {
  const [done, setDone] = useState({})
  const mark = (k) => setDone((d) => ({ ...d, [k]: true }))
  const broke = done.fault
  const fixed = auto?.enabled || done.fix

  const steps = [
    {
      key: 'fault',
      title: 'Break a server',
      body: broke
        ? alerts > 0
          ? 'Done. The Pune server is now flagged in orange on the map and in “What needs attention”.'
          : 'Sent. The stream processor reports every minute, so the alert can take up to 60 seconds to appear.'
        : 'Make the Pune server (PUN-01) start buffering, as if its network were failing.',
      action: (
        <Button
          tone="danger"
          disabled={busy}
          onClick={async () => {
            if (await onDemo('cdn-fault', { node: 'PUN-01', buffer_rate: 0.08 }, 'Pune server fault')) mark('fault')
          }}
        >
          {broke ? 'Break it again' : 'Break the Pune server'}
        </Button>
      ),
    },
    {
      key: 'fix',
      title: 'Fix it',
      body: fixed
        ? 'Viewers will be moved to a healthy server. Watch buffering fall in the next report.'
        : 'Press the move button on the alert card, or turn on auto-fix and let StreamPulse handle it.',
      action: (
        <div className="flex flex-wrap gap-2">
          <Button tone={auto?.enabled ? 'ok' : 'default'} disabled={busy} onClick={() => onAuto(!auto?.enabled)}>
            {auto?.enabled ? 'Auto-fix is on' : 'Turn on auto-fix'}
          </Button>
          <Button tone="ghost" onClick={() => document.getElementById('alerts')?.scrollIntoView()}>
            Go to the alert
          </Button>
        </div>
      ),
    },
    {
      key: 'reset',
      title: 'Reset',
      body: done.reset ? 'Back to normal. You can run the demo again.' : 'Put every server back to normal.',
      action: (
        <Button
          tone="ghost"
          className="border-line-strong"
          disabled={busy}
          onClick={async () => {
            if (await onDemo('reset', undefined, 'Reset')) setDone({ reset: true })
          }}
        >
          Reset the demo
        </Button>
      ),
    },
  ]

  return (
    <div className="grid gap-3 lg:grid-cols-[1fr_1fr_1fr_auto]">
      {steps.map((s, i) => {
        const complete = s.key === 'fix' ? fixed : done[s.key]
        return (
          <div key={s.key} className={`flex flex-col justify-between gap-3 rounded-xl border p-4 transition ${complete ? 'border-ok/30 bg-ok/[0.05]' : 'border-line bg-raised/40'}`}>
            <div>
              <div className="flex items-center gap-2.5">
                <span
                  className={`num flex h-6 w-6 items-center justify-center rounded-full text-xs font-semibold ${complete ? 'bg-ok text-ink' : 'bg-line-strong text-fg'}`}
                >
                  {complete ? '✓' : i + 1}
                </span>
                <span className="text-sm font-semibold text-fg">{s.title}</span>
              </div>
              <p className="mt-2 text-[13px] leading-snug text-dim">{s.body}</p>
            </div>
            <div>{s.action}</div>
          </div>
        )
      })}
      <div className="flex flex-col gap-2 rounded-xl border border-line bg-raised/40 p-4 lg:w-52">
        <span className="text-sm font-semibold text-fg">More scenarios</span>
        {SCENARIOS.map((d) => (
          <Button key={d.action} disabled={busy} title={d.hint} onClick={() => onDemo(d.action, d.body, d.label)} className="justify-start">
            {d.label}
          </Button>
        ))}
      </div>
    </div>
  )
}
