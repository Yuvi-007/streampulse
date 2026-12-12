const intFmt = new Intl.NumberFormat('en-IN', { maximumFractionDigits: 0 })
const oneFmt = new Intl.NumberFormat('en-IN', { maximumFractionDigits: 1 })

export const isNum = (v) => typeof v === 'number' && Number.isFinite(v)

export function fmtInt(v) {
  return isNum(v) ? intFmt.format(v) : '—'
}

export function fmtOne(v) {
  return isNum(v) ? oneFmt.format(v) : '—'
}

export function fmtPct(ratio, digits = 2) {
  return isNum(ratio) ? `${(ratio * 100).toFixed(digits)}%` : '—'
}

export function fmtMs(ms) {
  if (!isNum(ms)) return '—'
  return ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${Math.round(ms)} ms`
}

export const QUALITY = { 400: '240p', 800: '360p', 1500: '480p', 3000: '720p', 6000: '1080p' }

export function qualityOf(kbps) {
  if (!isNum(kbps)) return null
  let label = '240p'
  for (const [rung, q] of Object.entries(QUALITY)) if (kbps >= Number(rung)) label = q
  return label
}

/** Rebuffer ratio severity: the alert threshold is 2 %, healthy is < 1 %. */
export function ratioTone(ratio) {
  if (!isNum(ratio)) return 'muted'
  if (ratio > 0.02) return 'bad'
  if (ratio >= 0.01) return 'warn'
  return 'good'
}

export const TONE_TEXT = {
  good: 'text-emerald-400',
  warn: 'text-amber-300',
  bad: 'text-rose-400',
  muted: 'text-slate-500',
}

export const TONE_FILL = {
  good: '#34d399',
  warn: '#fbbf24',
  bad: '#fb7185',
  muted: '#64748b',
}
