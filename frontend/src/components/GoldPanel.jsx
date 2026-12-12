import { useEffect, useState } from 'react'
import { api } from '../lib/api'
import { Empty } from './Panel'
import { fmtInt, fmtOne, fmtPct, isNum } from '../lib/format'
import { istDate, istTime } from '../lib/time'

const TABLES = {
  watch_time: {
    label: 'Watch time',
    columns: [
      ['title', 'Title'],
      ['language', 'Lang'],
      ['city', 'City'],
      ['watch_minutes', 'Minutes', fmtInt],
      ['sessions', 'Sessions', fmtInt],
      ['unique_viewers', 'Viewers', fmtInt],
    ],
  },
  cdn_quality: {
    label: 'CDN quality',
    columns: [
      ['cdn_node', 'Node'],
      ['city', 'City'],
      ['heartbeats', 'Heartbeats', fmtInt],
      ['rebuffer_ratio', 'Rebuffer', (v) => fmtPct(v)],
      ['avg_bitrate_kbps', 'Avg kbps', fmtInt],
      ['p95_buffering_ms', 'p95 buf ms', fmtInt],
      ['alert_minutes', 'Alert min', fmtInt],
    ],
  },
}

/** Gold tables from /api/insights/gold (DuckDB over the Parquet lake; dt defaults to latest). */
export default function GoldPanel({ limit = 8, initialTable = 'watch_time', showTabs = true }) {
  const [table, setTable] = useState(initialTable)
  const [dt, setDt] = useState('latest')
  const [state, setState] = useState({ loading: true, data: null, error: null })

  useEffect(() => {
    const ctrl = new AbortController()
    setState((s) => ({ ...s, loading: true, error: null }))
    const q = new URLSearchParams({ table, limit: String(limit) })
    if (dt !== 'latest') q.set('dt', dt)
    api(`/api/insights/gold?${q}`, { signal: ctrl.signal })
      .then((data) => setState({ loading: false, data, error: null }))
      .catch((err) => {
        if (err.name !== 'AbortError') setState({ loading: false, data: null, error: err.message })
      })
    return () => ctrl.abort()
  }, [table, dt, limit])

  const { data, error, loading } = state
  const spec = TABLES[table]
  const dq = data?.dq
  const select = 'rounded-md border border-slate-700 bg-slate-950 px-2 py-1 text-xs text-slate-200'

  return (
    <div className="flex h-full flex-col gap-3">
      <div className="flex flex-wrap items-center gap-2">
        {showTabs &&
          Object.entries(TABLES).map(([key, t]) => (
            <button
              key={key}
              type="button"
              onClick={() => setTable(key)}
              className={`rounded-md px-2.5 py-1 text-xs font-medium ${table === key ? 'bg-sky-500/20 text-sky-200' : 'text-slate-400 hover:bg-slate-800'}`}
            >
              {t.label}
            </button>
          ))}
        <select className={select} value={dt} onChange={(e) => setDt(e.target.value)} aria-label="Partition date">
          <option value="latest">dt = latest</option>
          {(data?.available_dts || []).map((d) => (
            <option key={d} value={d}>
              dt = {d}
            </option>
          ))}
        </select>
        {dq && (
          <span
            className={`rounded-full px-2 py-0.5 text-[10px] font-medium ${dq.passed === dq.total ? 'bg-emerald-500/15 text-emerald-300' : 'bg-rose-500/15 text-rose-300'}`}
            title={dq.checks.map((c) => `${c.passed ? '✓' : '✗'} ${c.name}`).join('\n')}
          >
            DQ {dq.passed}/{dq.total} checks
          </span>
        )}
        {data && (
          <span className="ml-auto text-[11px] text-slate-500">
            {istDate(data.dt)} · {fmtInt(data.total_rows)} rows · report {istTime(dq?.generated_at)} IST
          </span>
        )}
      </div>

      {error ? (
        <Empty>Gold unavailable: {error}</Empty>
      ) : !data ? (
        <Empty>{loading ? 'Loading Gold partition…' : 'No data'}</Empty>
      ) : (
        <div className="overflow-x-auto scrollbar-thin">
          <table className="w-full text-left text-xs">
            <thead className="text-[10px] tracking-wide text-slate-500 uppercase">
              <tr>
                {spec.columns.map(([key, label, fmt]) => (
                  <th key={key} className={`pb-2 font-medium ${fmt ? 'text-right' : ''}`}>
                    {label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {data.rows.map((row, i) => (
                <tr key={i}>
                  {spec.columns.map(([key, , fmt]) => (
                    <td key={key} className={`max-w-48 truncate py-1.5 ${fmt ? 'num text-right' : 'text-slate-300'}`} title={String(row[key] ?? '')}>
                      {fmt ? fmt(row[key]) : row[key] ?? '—'}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {isNum(data.total_rows) && data.total_rows > data.rows.length && (
            <div className="mt-2 text-[11px] text-slate-500">
              Showing top {data.rows.length} of {fmtInt(data.total_rows)} ({fmtOne((100 * data.rows.length) / data.total_rows)}%)
            </div>
          )}
        </div>
      )}
    </div>
  )
}
