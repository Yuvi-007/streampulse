import { useState } from 'react'
import { Chip, Empty } from './Panel'
import { fmtBitrate, fmtInt, fmtPct, isNum, qualityOf, ratioTone, TONE_FILL, TONE_TEXT, TONE_WORD } from '../lib/format'
import { istShort } from '../lib/time'

const LIMIT = 0.02 // alert threshold: 2 % of watch time spent buffering

/** Horizontal meter of a buffering ratio against the 2 % alert line. */
function BufferBar({ ratio }) {
  const tone = ratioTone(ratio)
  const scale = 0.04 // bar is full at 4 %, so the 2 % limit sits in the middle
  const w = isNum(ratio) ? Math.min(100, (100 * ratio) / scale) : 0
  return (
    <div className="flex items-center justify-end gap-2">
      <span className={`num w-12 text-right font-medium ${TONE_TEXT[tone]}`}>{fmtPct(ratio)}</span>
      <span className="relative hidden h-1.5 w-20 overflow-hidden rounded-full bg-raised sm:block" aria-hidden="true">
        <span className="absolute inset-y-0 left-0 rounded-full" style={{ width: `${w}%`, background: TONE_FILL[tone] }} />
        <span className="absolute inset-y-[-2px] left-1/2 w-px bg-fg/40" />
      </span>
    </div>
  )
}

/** One row per CDN server (snap:qoe:cdn via ch:qoe). */
export function CdnTable({ cdn, alertKeys }) {
  if (!cdn.length) return <Empty>Waiting for the first one-minute report from the stream processor. This takes up to a minute after start-up.</Empty>
  return (
    <div className="-mx-1 overflow-x-auto scrollbar-thin">
      <table className="w-full min-w-[560px] text-left text-[13px]">
        <thead className="text-xs text-faint">
          <tr className="border-b border-line">
            <th className="px-1 pb-2 font-normal">Server</th>
            <th className="px-1 pb-2 font-normal">Status</th>
            <th className="px-1 pb-2 text-right font-normal">Watching</th>
            <th className="px-1 pb-2 text-right font-normal" title="Share of watch time spent buffering. The red line is the 2% limit.">
              Buffering
            </th>
            <th className="px-1 pb-2 text-right font-normal" title="Average video bitrate delivered by this server">
              Picture
            </th>
          </tr>
        </thead>
        <tbody className="divide-y divide-line/60">
          {cdn.map((n) => {
            const tone = ratioTone(n.rebuffer_ratio)
            const alerting = alertKeys.has(`cdn_node:${n.cdn_node}`)
            return (
              <tr key={n.cdn_node} className={alerting ? 'bg-bad/[0.06]' : undefined}>
                <td className="px-1 py-2">
                  <div className="font-medium text-fg">{n.cdn_node}</div>
                  <div className="text-xs text-faint">{n.city}</div>
                </td>
                <td className="px-1 py-2">
                  <Chip color={TONE_FILL[tone]}>{TONE_WORD[tone]}</Chip>
                </td>
                <td className="num px-1 py-2 text-right text-fg">{fmtInt(n.viewers)}</td>
                <td className="px-1 py-2">
                  <BufferBar ratio={n.rebuffer_ratio} />
                </td>
                <td className="num px-1 py-2 text-right">
                  <span className="text-fg">{qualityOf(n.avg_bitrate_kbps) || '—'}</span>
                  <span className="ml-1.5 text-xs text-faint">{fmtBitrate(n.avg_bitrate_kbps)}</span>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
      <p className="mt-3 px-1 text-xs text-faint">
        Measured over the minute starting {istShort(cdn[0]?.window_start)} IST. A server is flagged when buffering passes 2%.
      </p>
    </div>
  )
}

// Offline equirectangular projection over mainland India (no map tiles needed).
const BOUNDS = { lonMin: 67, lonMax: 98, latMin: 6, latMax: 37 }
const W = 340
const H = 360

function project(lat, lon) {
  const x = ((lon - BOUNDS.lonMin) / (BOUNDS.lonMax - BOUNDS.lonMin)) * W
  const y = ((BOUNDS.latMax - lat) / (BOUNDS.latMax - BOUNDS.latMin)) * H
  return [x, y]
}

// Simplified outline of India (lon, lat), drawn only for orientation.
const OUTLINE = [
  [68.2, 23.6], [69.0, 22.3], [70.0, 20.9], [72.6, 21.0], [72.8, 19.0], [73.4, 16.0], [74.6, 13.0], [75.8, 11.0],
  [76.6, 8.9], [77.5, 8.1], [78.2, 8.9], [79.3, 10.3], [79.9, 12.0], [80.3, 13.6], [80.1, 15.5], [82.3, 16.6],
  [84.8, 19.2], [86.9, 20.8], [87.9, 22.0], [88.9, 21.6], [89.0, 22.9], [88.7, 24.3], [88.1, 25.5], [89.8, 26.0],
  [90.0, 25.2], [92.0, 25.0], [92.5, 23.0], [93.3, 22.5], [94.0, 24.0], [95.0, 26.0], [96.0, 27.3], [97.0, 28.2],
  [96.0, 29.3], [94.0, 29.0], [92.0, 27.8], [89.8, 28.0], [88.1, 27.9], [88.0, 26.5], [85.0, 27.3], [83.0, 27.4],
  [80.1, 28.8], [81.0, 30.2], [79.0, 31.3], [78.8, 32.5], [79.4, 34.0], [77.8, 35.5], [76.0, 36.0], [74.3, 35.0],
  [73.8, 34.3], [74.6, 33.0], [74.0, 32.2], [75.3, 32.2], [74.5, 31.0], [73.9, 30.0], [73.0, 29.2], [71.0, 27.8],
  [70.0, 26.8], [70.5, 25.6], [69.6, 24.3],
]
const OUTLINE_PATH = `M${OUTLINE.map(([lon, lat]) => project(lat, lon).map((v) => v.toFixed(1)).join(',')).join('L')}Z`

// Neighbouring cities (Mumbai/Pune, Bengaluru/Chennai) would overlap: place some labels elsewhere.
const LABEL_SIDE = { Pune: 'below', Mumbai: 'left', Bengaluru: 'left', Ahmedabad: 'left', Jaipur: 'left' }

function CityLabel({ city, x, y, r, active }) {
  const side = LABEL_SIDE[city]
  const props = { fontSize: 11, fill: active ? '#eeeff1' : '#a0a5ad', fontWeight: active ? 600 : 400 }
  if (side === 'below') return <text x={x} y={y + Math.max(r, 16) + 12} textAnchor="middle" {...props}>{city}</text>
  if (side === 'left') return <text x={x - r - 4} y={y + 4} textAnchor="end" {...props}>{city}</text>
  return <text x={x + r + 4} y={y + 4} {...props}>{city}</text>
}

function Legend() {
  return (
    <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs text-dim">
      {[
        ['good', 'Smooth (under 1% buffering)'],
        ['warn', 'Some buffering (1–2%)'],
        ['bad', 'Struggling (over 2%)'],
      ].map(([tone, label]) => (
        <span key={tone} className="inline-flex items-center gap-1.5">
          <span className="h-2.5 w-2.5 rounded-full" style={{ background: TONE_FILL[tone] }} />
          {label}
        </span>
      ))}
      <span className="text-faint">Bigger circle = more viewers</span>
    </div>
  )
}

/** City bubbles sized by viewers and coloured by buffering (snap:qoe:city). */
export function CityMap({ cities }) {
  const [hover, setHover] = useState(null)
  const located = cities.filter((c) => isNum(c.lat) && isNum(c.lon))
  if (!located.length) return <Empty>Waiting for the first city report. The map fills in within a minute.</Empty>
  const maxViewers = Math.max(...located.map((c) => c.viewers || 0), 1)
  const sorted = cities.slice().sort((a, b) => (b.viewers || 0) - (a.viewers || 0))
  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-col gap-5 md:flex-row">
        <svg viewBox={`0 0 ${W} ${H}`} className="mx-auto h-[26rem] w-full max-w-md shrink-0 md:w-[55%]" role="img" aria-label="Map of India showing viewers and buffering by city">
          <path d={OUTLINE_PATH} fill="#111316" stroke="#2a2e34" strokeWidth="1.2" strokeLinejoin="round" />
          {located
            .slice()
            .sort((a, b) => (b.viewers || 0) - (a.viewers || 0))
            .map((c) => {
              const [x, y] = project(c.lat, c.lon)
              const r = 5 + 18 * Math.sqrt((c.viewers || 0) / maxViewers)
              const tone = ratioTone(c.rebuffer_ratio)
              const fill = TONE_FILL[tone]
              const active = hover === c.city
              return (
                <g
                  key={c.city}
                  onMouseEnter={() => setHover(c.city)}
                  onMouseLeave={() => setHover(null)}
                  className="cursor-default"
                >
                  <title>{`${c.city}: ${fmtInt(c.viewers)} watching, ${fmtPct(c.rebuffer_ratio)} buffering`}</title>
                  {tone === 'bad' && (
                    <circle cx={x} cy={y} r={r} fill="none" stroke={fill} strokeWidth="1.5" className="animate-ping" style={{ transformBox: 'fill-box', transformOrigin: 'center' }} />
                  )}
                  <circle cx={x} cy={y} r={r} fill={fill} fillOpacity={active ? 0.4 : 0.2} stroke={fill} strokeWidth={active ? 2.2 : 1.4} />
                  <circle cx={x} cy={y} r="2.2" fill={fill} />
                  <CityLabel city={c.city} x={x} y={y} r={r} active={active} />
                </g>
              )
            })}
        </svg>
        <ul className="flex-1 self-center divide-y divide-line/60 text-[13px]">
          {sorted.map((c) => {
            const tone = ratioTone(c.rebuffer_ratio)
            return (
              <li
                key={c.city}
                onMouseEnter={() => setHover(c.city)}
                onMouseLeave={() => setHover(null)}
                className={`flex items-center justify-between gap-3 rounded-lg px-2 py-2 transition ${hover === c.city ? 'bg-raised' : ''}`}
              >
                <span className="flex items-center gap-2 text-fg">
                  <span className="h-2 w-2 rounded-full" style={{ background: TONE_FILL[tone] }} />
                  {c.city}
                </span>
                <span className="num flex items-baseline gap-4">
                  <span className="text-dim">{fmtInt(c.viewers)} watching</span>
                  <span className={`w-14 text-right font-medium ${TONE_TEXT[tone]}`}>{fmtPct(c.rebuffer_ratio)}</span>
                </span>
              </li>
            )
          })}
        </ul>
      </div>
      <Legend />
    </div>
  )
}

/** Titles ranked by live viewers (snap:viewers:content). */
export function TopContent({ items }) {
  if (!items.length) return <Empty>Waiting for viewer counts per title…</Empty>
  const max = Math.max(...items.map((i) => i.viewers || 0), 1)
  return (
    <ol className="space-y-1.5 text-[13px]">
      {items.slice(0, 8).map((i, idx) => (
        <li key={i.content_id} className="relative overflow-hidden rounded-lg bg-raised/60 px-3 py-2">
          <div
            className="absolute inset-y-0 left-0 bg-gradient-to-r from-ok/20 to-ok/5 transition-[width] duration-700"
            style={{ width: `${(100 * (i.viewers || 0)) / max}%` }}
          />
          <div className="relative flex items-center justify-between gap-3">
            <span className="flex min-w-0 items-center gap-2.5">
              <span className="num w-4 text-xs text-faint">{idx + 1}</span>
              <span className="truncate text-fg" title={i.content_id}>
                {i.title || i.content_id}
              </span>
            </span>
            <span className="num shrink-0 text-dim">{fmtInt(i.viewers)}</span>
          </div>
        </li>
      ))}
    </ol>
  )
}
