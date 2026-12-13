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
  good: 'text-ok',
  warn: 'text-warn',
  bad: 'text-bad',
  muted: 'text-faint',
}

export const TONE_FILL = {
  good: '#2dd4bf',
  warn: '#f5b544',
  bad: '#ff6a3d',
  muted: '#6b7079',
}

/** Plain-language name for a buffering level, used in legends and status chips. */
export const TONE_WORD = {
  good: 'Smooth',
  warn: 'Some buffering',
  bad: 'Struggling',
  muted: 'No data',
}

/** "2.6 Mbps" for bitrates at or above 1000 kbps, otherwise "800 kbps". */
export function fmtBitrate(kbps) {
  if (!isNum(kbps)) return '—'
  return kbps >= 1000 ? `${(kbps / 1000).toFixed(1)} Mbps` : `${Math.round(kbps)} kbps`
}

export function plural(n, one, many = `${one}s`) {
  return `${fmtInt(n)} ${n === 1 ? one : many}`
}
