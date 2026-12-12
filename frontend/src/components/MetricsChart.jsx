import { CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { useNow, istTime } from '../lib/time'
import { fmtInt, fmtMs, fmtOne } from '../lib/format'

const WINDOW_MS = 60_000
const SERIES = {
  events_per_s: { name: 'events/s', color: '#34d399', fmt: fmtOne },
  consumer_lag: { name: 'consumer_lag', color: '#fbbf24', fmt: fmtInt },
  e2e_p95_ms: { name: 'e2e_p95_ms', color: '#38bdf8', fmt: fmtMs },
}

function ChartTooltip({ active, payload, label }) {
  if (!active || !payload?.length) return null
  return (
    <div className="rounded-md border border-slate-700 bg-slate-900/95 px-3 py-2 text-xs shadow-lg">
      <div className="mb-1 text-slate-400">{istTime(label)} IST</div>
      {payload.map((p) => (
        <div key={p.dataKey} className="num flex justify-between gap-4" style={{ color: p.color }}>
          <span>{SERIES[p.dataKey].name}</span>
          <span>{SERIES[p.dataKey].fmt(p.value)}</span>
        </div>
      ))}
    </div>
  )
}

/** Compact 60-second chart under the KPI row (v1.1 override #13). */
export default function MetricsChart({ series }) {
  const now = useNow(1000)
  const data = series.filter((p) => p.t >= now - WINDOW_MS)
  return (
    <div className="h-40 w-full">
      <ResponsiveContainer width="100%" height="100%">
        <LineChart data={data} margin={{ top: 6, right: 8, bottom: 0, left: 0 }}>
          <CartesianGrid stroke="#1e293b" strokeDasharray="3 3" />
          <XAxis
            dataKey="t"
            type="number"
            domain={[now - WINDOW_MS, now]}
            tickFormatter={istTime}
            tick={{ fill: '#64748b', fontSize: 10 }}
            stroke="#334155"
            tickCount={7}
            allowDataOverflow
          />
          <YAxis yAxisId="count" tick={{ fill: '#64748b', fontSize: 10 }} stroke="#334155" width={48} tickFormatter={fmtInt} />
          <YAxis
            yAxisId="ms"
            orientation="right"
            tick={{ fill: '#64748b', fontSize: 10 }}
            stroke="#334155"
            width={48}
            tickFormatter={(v) => `${Math.round(v)}ms`}
          />
          <Tooltip content={<ChartTooltip />} />
          <Legend wrapperStyle={{ fontSize: 11 }} iconType="plainline" />
          <Line yAxisId="count" dataKey="events_per_s" name="events/s" stroke={SERIES.events_per_s.color} dot={false} strokeWidth={2} isAnimationActive={false} connectNulls />
          <Line yAxisId="count" dataKey="consumer_lag" name="consumer_lag" stroke={SERIES.consumer_lag.color} dot={false} strokeWidth={2} isAnimationActive={false} connectNulls />
          <Line yAxisId="ms" dataKey="e2e_p95_ms" name="e2e_p95_ms (right axis)" stroke={SERIES.e2e_p95_ms.color} dot={false} strokeWidth={2} isAnimationActive={false} connectNulls />
        </LineChart>
      </ResponsiveContainer>
    </div>
  )
}
