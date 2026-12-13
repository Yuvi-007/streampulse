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
      ['language', 'Language'],
      ['city', 'City'],
      ['watch_minutes', 'Minutes watched', fmtInt],
      ['sessions', 'Sessions', fmtInt],
      ['unique_viewers', 'Unique viewers', fmtInt],
    ],
  },
  cdn_quality: {
    label: 'Server quality',
    columns: [
      ['cdn_node', 'Server'],
      ['city', 'City'],
      ['heartbeats', 'Heartbeats', fmtInt],
      ['rebuffer_ratio', 'Buffering', (v) => fmtPct(v)],
      ['avg_bitrate_kbps', 'Avg kbps', fmtInt],
      ['p95_buffering_ms', 'Worst stalls (ms)', fmtInt],
      ['alert_minutes', 'Minutes in alert', fmtInt],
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
  const select = 'rounded-full border border-line-strong bg-raised px-3 py-1.5 text-xs text-fg'

  return (
    <div className="flex h-full flex-col gap-3">
      <div className="flex flex-wrap items-center gap-2">
        {showTabs &&
          Object.entries(TABLES).map(([key, t]) => (
            <button
              key={key}
              type="button"
              onClick={() => setTable(key)}
              aria-pressed={table === key}
              className={`rounded-full px-3.5 py-1.5 text-xs font-medium transition ${table === key ? 'bg-white text-ink' : 'border border-line-strong text-dim hover:text-fg'}`}
            >
              {t.label}
            </button>
          ))}
        <select className={select} value={dt} onChange={(e) => setDt(e.target.value)} aria-label="Report day">
          <option value="latest">Latest day</option>
          {(data?.available_dts || []).map((d) => (
            <option key={d} value={d}>
              {istDate(d)}
            </option>
          ))}
        </select>
        {dq && (
          <span
            className={`cursor-help rounded-full px-2.5 py-1 text-[11px] font-medium ${dq.passed === dq.total ? 'bg-ok/10 text-ok' : 'bg-bad/10 text-bad'}`}
            title={dq.checks.map((c) => `${c.passed ? '✓' : '✗'} ${c.name}`).join('\n')}
          >
            {dq.passed} of {dq.total} data-quality checks passed
          </span>
        )}
        {data && (
          <span className="num ml-auto text-xs text-faint">
            {istDate(data.dt)}, {fmtInt(data.total_rows)} rows, checked at {istTime(dq?.generated_at)} IST
          </span>
        )}
      </div>

      {error ? (
        <Empty>The daily report could not be loaded ({error}). Run the batch ETL to create it, then refresh.</Empty>
      ) : !data ? (
        <Empty>{loading ? 'Loading the daily report…' : 'No report for this day yet.'}</Empty>
      ) : (
        <div className="overflow-x-auto scrollbar-thin">
          <table className="w-full text-left text-[13px]">
            <thead className="text-xs text-faint">
              <tr className="border-b border-line">
                {spec.columns.map(([key, label, fmt]) => (
                  <th key={key} className={`px-1 pb-2 font-normal whitespace-nowrap ${fmt ? 'text-right' : ''}`}>
                    {label}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody className="divide-y divide-line/60">
              {data.rows.map((row, i) => (
                <tr key={i}>
                  {spec.columns.map(([key, , fmt]) => (
                    <td key={key} className={`max-w-56 truncate px-1 py-2 ${fmt ? 'num text-right text-fg' : 'text-dim'}`} title={String(row[key] ?? '')}>
                      {fmt ? fmt(row[key]) : row[key] ?? '—'}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
          {isNum(data.total_rows) && data.total_rows > data.rows.length && (
            <div className="mt-3 text-xs text-faint">
              Showing the top {data.rows.length} of {fmtInt(data.total_rows)} ({fmtOne((100 * data.rows.length) / data.total_rows)}%)
            </div>
          )}
        </div>
      )}
    </div>
  )
}
