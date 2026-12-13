import { LivePill } from './Panel'
import { fmtInt, fmtMs, fmtOne, isNum } from '../lib/format'

function Tile({ label, value, unit, goal, ok, explain, at }) {
  const tone = ok === undefined ? 'text-fg' : ok ? 'text-ok' : 'text-bad'
  return (
    <div className="flex min-w-0 flex-col gap-2 rounded-xl border border-line bg-raised/40 px-4 py-3.5">
      <div className="flex items-start justify-between gap-2">
        <span className="text-[13px] font-medium text-fg">{label}</span>
        <LivePill at={at} />
      </div>
      <div className={`num font-display text-3xl font-semibold ${tone}`}>
        {value}
        {unit && <span className="ml-1.5 font-sans text-sm font-normal text-faint">{unit}</span>}
      </div>
      <p className="text-xs leading-snug text-dim">{explain}</p>
      {goal && (
        <p className="text-xs text-faint">
          {ok === undefined ? '' : ok ? 'On target. ' : 'Over target. '}
          {goal}
        </p>
      )}
    </div>
  )
}

/** How fast the pipeline turns player heartbeats into this screen (ch:metrics). */
export default function KpiRow({ metrics, ts }) {
  const m = metrics || {}
  const e2e = m.e2e_p95_ms
  const ai = m.ai_p95_ms
  const lag = m.consumer_lag
  return (
    <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 xl:grid-cols-4">
      <Tile
        label="Player heartbeats per second"
        value={fmtOne(m.events_per_s)}
        explain={`Every player reports its health every few seconds. ${isNum(m.stream_eps) ? `The stream processor handles ${fmtOne(m.stream_eps)} rows a second.` : ''}`}
        at={ts.metrics}
      />
      <Tile
        label="Messages waiting in line"
        value={fmtInt(lag)}
        unit="messages"
        explain={`Heartbeats queued in Kafka across ${isNum(m.partitions) ? m.partitions : '—'} partitions, not yet processed.`}
        goal="Goal: under 10,000"
        ok={isNum(lag) ? lag < 10000 : undefined}
        at={ts.metrics}
      />
      <Tile
        label="Delay to this screen"
        value={fmtMs(e2e)}
        explain="Time from a viewer’s player sending a heartbeat to it showing up here (95th percentile)."
        goal="Goal: under 3 seconds"
        ok={isNum(e2e) ? e2e < 3000 : undefined}
        at={ts.metrics}
      />
      <Tile
        label="AI decision time"
        value={fmtMs(ai)}
        explain={
          isNum(ai)
            ? `How long the churn model takes to score a viewer. Scoring ${fmtOne(m.ai_scored_ps)} viewers a second.`
            : 'Waiting for the first timing report from the AI scorer.'
        }
        goal="Goal: under 500 ms"
        ok={isNum(ai) ? ai < 500 : undefined}
        at={isNum(ai) ? ts.metrics : null}
      />
    </div>
  )
}
