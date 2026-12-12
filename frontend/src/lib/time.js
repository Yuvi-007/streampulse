import { useEffect, useState } from 'react'

// The backend speaks UTC ISO-8601; this is the ONLY place timestamps become IST.
const IST = 'Asia/Kolkata'
const timeFmt = new Intl.DateTimeFormat('en-IN', {
  timeZone: IST, hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false,
})
const shortFmt = new Intl.DateTimeFormat('en-IN', {
  timeZone: IST, hour: '2-digit', minute: '2-digit', hour12: false,
})
const dateFmt = new Intl.DateTimeFormat('en-IN', {
  timeZone: IST, day: '2-digit', month: 'short', year: 'numeric',
})

function toDate(value) {
  if (value === null || value === undefined || value === '') return null
  const d = value instanceof Date ? value : new Date(value)
  return Number.isNaN(d.getTime()) ? null : d
}

export function istTime(value) {
  const d = toDate(value)
  return d ? timeFmt.format(d) : '—'
}

export function istShort(value) {
  const d = toDate(value)
  return d ? shortFmt.format(d) : '—'
}

export function istDate(value) {
  const d = toDate(value)
  return d ? dateFmt.format(d) : '—'
}

export function istStamp(value) {
  const d = toDate(value)
  return d ? `${timeFmt.format(d)} IST` : '—'
}

/** Re-renders the caller every `ms` and returns Date.now(). */
export function useNow(ms = 1000) {
  const [now, setNow] = useState(() => Date.now())
  useEffect(() => {
    const id = setInterval(() => setNow(Date.now()), ms)
    return () => clearInterval(id)
  }, [ms])
  return now
}
