import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts'
import { useNow, istTime } from '../lib/time'
import { fmtInt, fmtMs, fmtOne } from '../lib/format'

const WINDOW_MS = 60_000
const SERIES = {
  events_per_s: { name: 'Heartbeats per second', color: '#2dd4bf', fmt: fmtOne, axis: 'count' },
  consumer_lag: { name: 'Messages waiting', color: '#f5b544', fmt: fmtInt, axis: 'count' },
  e2e_p95_ms: { name: 'Delay to screen', color: '#8ab4ff', fmt: fmtMs, axis: 'ms' },
}

function ChartTooltip({ active, payload, label }) {
  if (!active || !payload?.length) return null
  return (
    <div className="rounded-lg border border-line-strong bg-panel/95 px-3 py-2 text-xs shadow-xl">
      <div className="mb-1 text-faint">{istTime(label)} IST</div>
      {payload.map((p) => (
        <div key={p.dataKey} className="num flex justify-between gap-5">
          <span style={{ color: p.color }}>{SERIES[p.dataKey].name}</span>
          <span className="text-fg">{SERIES[p.dataKey].fmt(p.value)}</span>
        </div>
      ))}
    </div>
  )
}

/** Rolling 60-second chart of the pipeline metrics. */
export default function MetricsChart({ series }) {
  const now = useNow(1000)
  const data = series.filter((p) => p.t >= now - WINDOW_MS)
  return (
    <div>
      <div className="mb-2 flex flex-wrap gap-x-5 gap-y-1 text-xs text-dim">
        {Object.entries(SERIES).map(([k, s]) => (
          <span key={k} className="inline-flex items-center gap-2">
            <span className="h-0.5 w-4 rounded-full" style={{ background: s.color }} />
            {s.name}
            {s.axis === 'ms' && <span className="text-faint">(right scale)</span>}
          </span>
        ))}
      </div>
      <div className="h-44 w-full">
        <ResponsiveContainer width="100%" height="100%">
          <LineChart data={data} margin={{ top: 6, right: 4, bottom: 0, left: 0 }}>
            <CartesianGrid stroke="#1b1d21" vertical={false} />
            <XAxis
              dataKey="t"
              type="number"
              domain={[now - WINDOW_MS, now]}
              tickFormatter={istTime}
              tick={{ fill: '#6b7079', fontSize: 11 }}
              stroke="#23262b"
              tickCount={7}
              allowDataOverflow
            />
            <YAxis yAxisId="count" tick={{ fill: '#6b7079', fontSize: 11 }} stroke="transparent" width={48} tickFormatter={fmtInt} />
            <YAxis
              yAxisId="ms"
              orientation="right"
              tick={{ fill: '#6b7079', fontSize: 11 }}
              stroke="transparent"
              width={52}
              tickFormatter={(v) => fmtMs(v)}
            />
            <Tooltip content={<ChartTooltip />} cursor={{ stroke: '#33373d' }} />
            {Object.entries(SERIES).map(([k, s]) => (
              <Line key={k} yAxisId={s.axis} dataKey={k} name={s.name} stroke={s.color} dot={false} strokeWidth={2} isAnimationActive={false} connectNulls />
            ))}
          </LineChart>
        </ResponsiveContainer>
      </div>
    </div>
  )
}
