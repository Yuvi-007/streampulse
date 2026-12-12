import { Empty } from './Panel'
import { fmtInt, fmtPct, isNum, ratioTone, TONE_FILL, TONE_TEXT } from '../lib/format'
import { istShort } from '../lib/time'

/** CDN node health table (snap:qoe:cdn via ch:qoe). */
export function CdnTable({ cdn, alertKeys }) {
  if (!cdn.length) return <Empty>Waiting for the first ch:qoe window from Spark…</Empty>
  return (
    <div className="overflow-x-auto scrollbar-thin">
      <table className="w-full text-left text-xs">
        <thead className="text-[10px] tracking-wide text-slate-500 uppercase">
          <tr>
            <th className="pb-2 font-medium">Node</th>
            <th className="pb-2 font-medium">City</th>
            <th className="pb-2 text-right font-medium">Viewers</th>
            <th className="pb-2 text-right font-medium">Rebuffer</th>
            <th className="pb-2 text-right font-medium">Avg kbps</th>
            <th className="pb-2 text-right font-medium">Window</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-slate-800/70">
          {cdn.map((n) => {
            const tone = ratioTone(n.rebuffer_ratio)
            const alerting = alertKeys.has(`cdn_node:${n.cdn_node}`)
            return (
              <tr key={n.cdn_node} className={alerting ? 'bg-rose-500/5' : undefined}>
                <td className="py-1.5 font-mono font-medium text-slate-100">
                  <span className="mr-2 inline-block h-2 w-2 rounded-full" style={{ background: TONE_FILL[tone] }} />
                  {n.cdn_node}
                </td>
                <td className="py-1.5 text-slate-400">{n.city}</td>
                <td className="num py-1.5 text-right">{fmtInt(n.viewers)}</td>
                <td className={`num py-1.5 text-right font-medium ${TONE_TEXT[tone]}`}>{fmtPct(n.rebuffer_ratio)}</td>
                <td className="num py-1.5 text-right text-slate-300">{fmtInt(n.avg_bitrate_kbps)}</td>
                <td className="num py-1.5 text-right text-slate-500">{istShort(n.window_start)}</td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}

// Rough India bounding box for an offline, tile-free projection (PROJECT_RULES §11 fallback).
const BOUNDS = { lonMin: 68, lonMax: 92, latMin: 7, latMax: 31 }
const W = 320
const H = 330

function project(lat, lon) {
  const x = ((lon - BOUNDS.lonMin) / (BOUNDS.lonMax - BOUNDS.lonMin)) * W
  const y = ((BOUNDS.latMax - lat) / (BOUNDS.latMax - BOUNDS.latMin)) * H
  return [x, y]
}

// Neighbouring cities (Mumbai/Pune, Bengaluru/Chennai) would overlap: place some labels elsewhere.
const LABEL_SIDE = { Pune: 'below', Bengaluru: 'left' }

function CityLabel({ city, x, y, r }) {
  const side = LABEL_SIDE[city]
  if (side === 'below') {
    return <text x={x} y={y + r + 10} fontSize="10" fill="#cbd5e1" textAnchor="middle">{city}</text>
  }
  if (side === 'left') {
    return <text x={x - r - 3} y={y + 3} fontSize="10" fill="#cbd5e1" textAnchor="end">{city}</text>
  }
  return <text x={x + r + 3} y={y + 3} fontSize="10" fill="#cbd5e1">{city}</text>
}

/** City bubbles sized by viewers and coloured by rebuffer ratio (snap:qoe:city). */
export function CityMap({ cities }) {
  const located = cities.filter((c) => isNum(c.lat) && isNum(c.lon))
  if (!located.length) return <Empty>Waiting for city windows…</Empty>
  const maxViewers = Math.max(...located.map((c) => c.viewers || 0), 1)
  return (
    <div className="flex flex-col gap-3 lg:flex-row">
      <svg viewBox={`0 0 ${W} ${H}`} className="h-64 w-full shrink-0 lg:w-1/2" role="img" aria-label="City QoE map">
        <defs>
          <pattern id="grid" width="20" height="20" patternUnits="userSpaceOnUse">
            <path d="M 20 0 L 0 0 0 20" fill="none" stroke="#1e293b" strokeWidth="0.6" />
          </pattern>
        </defs>
        <rect width={W} height={H} fill="url(#grid)" rx="8" />
        {located
          .slice()
          .sort((a, b) => (b.viewers || 0) - (a.viewers || 0))
          .map((c) => {
            const [x, y] = project(c.lat, c.lon)
            const r = 5 + 20 * Math.sqrt((c.viewers || 0) / maxViewers)
            const fill = TONE_FILL[ratioTone(c.rebuffer_ratio)]
            return (
              <g key={c.city}>
                <circle cx={x} cy={y} r={r} fill={fill} fillOpacity="0.22" stroke={fill} strokeWidth="1.5" />
                <circle cx={x} cy={y} r="2" fill={fill} />
                <CityLabel city={c.city} x={x} y={y} r={r} />
              </g>
            )
          })}
      </svg>
      <ul className="flex-1 divide-y divide-slate-800/70 text-xs">
        {cities.map((c) => {
          const tone = ratioTone(c.rebuffer_ratio)
          return (
            <li key={c.city} className="flex items-center justify-between py-1.5">
              <span className="text-slate-300">{c.city}</span>
              <span className="num flex gap-3">
                <span className="text-slate-400">{fmtInt(c.viewers)}</span>
                <span className={`w-14 text-right font-medium ${TONE_TEXT[tone]}`}>{fmtPct(c.rebuffer_ratio)}</span>
              </span>
            </li>
          )
        })}
      </ul>
    </div>
  )
}

/** Top content by live viewers (snap:viewers:content). */
export function TopContent({ items }) {
  if (!items.length) return <Empty>Waiting for viewers per content…</Empty>
  const max = Math.max(...items.map((i) => i.viewers || 0), 1)
  return (
    <ul className="space-y-1.5 text-xs">
      {items.slice(0, 8).map((i) => (
        <li key={i.content_id} className="relative overflow-hidden rounded-md bg-slate-800/40 px-2.5 py-1.5">
          <div className="absolute inset-y-0 left-0 bg-sky-500/15" style={{ width: `${(100 * (i.viewers || 0)) / max}%` }} />
          <div className="relative flex justify-between gap-3">
            <span className="truncate text-slate-200" title={i.content_id}>
              {i.title || i.content_id}
            </span>
            <span className="num shrink-0 text-slate-400">{fmtInt(i.viewers)}</span>
          </div>
        </li>
      ))}
    </ul>
  )
}
