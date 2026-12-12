import { LivePill } from './Panel'
import { fmtInt, fmtMs, fmtOne, isNum } from '../lib/format'

function Tile({ label, value, unit, hint, tone = 'text-slate-100', at }) {
  return (
    <div className="flex min-w-0 flex-col justify-between gap-2 rounded-xl border border-slate-800 bg-slate-900/60 px-4 py-3">
      <div className="flex flex-wrap items-center justify-between gap-1">
        <span className="text-[11px] font-medium tracking-wide text-slate-400 uppercase">{label}</span>
        <LivePill at={at} />
      </div>
      <div className={`num truncate text-2xl font-semibold ${tone}`}>
        {value}
        {unit && <span className="ml-1 text-sm font-normal text-slate-500">{unit}</span>}
      </div>
      <div className="truncate text-[11px] text-slate-500">{hint}</div>
    </div>
  )
}

/** Metrics panel: live viewers, events/s, consumer lag, e2e p95, AI p95, open alerts. */
export default function KpiRow({ metrics, viewers, alerts, atRisk, ts }) {
  const m = metrics || {}
  const e2e = m.e2e_p95_ms
  const ai = m.ai_p95_ms
  const lag = m.consumer_lag
  return (
    <div className="grid grid-cols-2 gap-3 md:grid-cols-3 xl:grid-cols-6">
      <Tile label="Live viewers" value={fmtInt(viewers)} hint="sum of CDN node viewers · 1-min window" at={ts.qoe} />
      <Tile
        label="Events / s"
        value={fmtOne(m.events_per_s)}
        hint={`sim ${fmtOne(m.sim_eps)} · stream ${fmtOne(m.stream_eps)} rows/s`}
        at={ts.metrics}
      />
      <Tile
        label="Consumer lag"
        value={fmtInt(lag)}
        unit="msgs"
        hint={`${isNum(m.partitions) ? m.partitions : '—'} partitions · target < 10,000`}
        tone={isNum(lag) && lag >= 10000 ? 'text-rose-400' : 'text-slate-100'}
        at={ts.metrics}
      />
      <Tile
        label="E2E p95"
        value={fmtMs(e2e)}
        hint="event → screen · target < 3 s"
        tone={!isNum(e2e) ? 'text-slate-500' : e2e < 3000 ? 'text-emerald-400' : 'text-rose-400'}
        at={ts.metrics}
      />
      <Tile
        label="AI p95"
        value={fmtMs(ai)}
        hint={isNum(ai) ? `${fmtOne(m.ai_scored_ps)} scored/s · target < 500 ms` : 'no metrics:ml from ml-scorer yet'}
        tone={!isNum(ai) ? 'text-slate-500' : ai < 500 ? 'text-emerald-400' : 'text-rose-400'}
        at={isNum(ai) ? ts.metrics : null}
      />
      <Tile
        label="Open alerts"
        value={fmtInt(alerts)}
        hint={`at-risk ${fmtInt(atRisk?.count)} · recovered ${fmtInt(atRisk?.recovered)}`}
        tone={alerts > 0 ? 'text-rose-400' : 'text-emerald-400'}
        at={ts.qoe}
      />
    </div>
  )
}
