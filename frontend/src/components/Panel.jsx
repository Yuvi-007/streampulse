import { useId, useState } from 'react'
import { useNow } from '../lib/time'

/** "Updated 3s ago" badge: teal while fresh, amber when stale, grey before the first message. */
export function LivePill({ at, staleAfter = 10 }) {
  const now = useNow(1000)
  if (!at) {
    return (
      <span className="inline-flex items-center gap-1.5 rounded-full border border-line px-2 py-0.5 text-[11px] text-faint">
        <span className="h-1.5 w-1.5 rounded-full bg-faint" /> Waiting for data
      </span>
    )
  }
  const age = Math.max(0, Math.round((now - at) / 1000))
  const fresh = age <= staleAfter
  return (
    <span
      className={`num inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[11px] ${
        fresh ? 'border-ok/30 text-ok' : 'border-warn/30 text-warn'
      }`}
      title={fresh ? 'Pushed live from the server' : 'No new data for a while'}
    >
      <span className="relative flex h-1.5 w-1.5">
        {fresh && <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-ok opacity-60" />}
        <span className={`relative inline-flex h-1.5 w-1.5 rounded-full ${fresh ? 'bg-ok' : 'bg-warn'}`} />
      </span>
      {age <= 1 ? 'Live now' : `Updated ${age}s ago`}
    </span>
  )
}

/**
 * A titled card. `title` asks the question the card answers, `subtitle` answers it in one line,
 * and `help` (optional) is revealed by the "What is this?" toggle for people who want the detail.
 */
export function Panel({ id, title, subtitle, help, at, staleAfter, actions, className = '', bodyClass = '', children }) {
  const [open, setOpen] = useState(false)
  const helpId = useId()
  return (
    <section id={id} className={`flex min-w-0 scroll-mt-20 flex-col rounded-2xl border border-line bg-panel ${className}`}>
      <header className="flex flex-wrap items-start justify-between gap-x-3 gap-y-2 px-5 pt-4 pb-3">
        <div className="min-w-0 flex-1">
          <h2 className="text-[15px] font-semibold text-fg">{title}</h2>
          {subtitle && <p className="mt-0.5 text-[13px] leading-snug text-dim">{subtitle}</p>}
        </div>
        <div className="flex shrink-0 flex-wrap items-center gap-2">
          {actions}
          {at !== undefined && <LivePill at={at} staleAfter={staleAfter} />}
          {help && (
            <button
              type="button"
              onClick={() => setOpen((o) => !o)}
              aria-expanded={open}
              aria-controls={helpId}
              className={`rounded-full border px-2.5 py-0.5 text-[11px] transition ${
                open ? 'border-info/40 bg-info/10 text-info' : 'border-line text-dim hover:border-line-strong hover:text-fg'
              }`}
            >
              {open ? 'Hide explanation' : 'What is this?'}
            </button>
          )}
        </div>
      </header>
      {help && open && (
        <div id={helpId} className="animate-slide-in mx-5 mb-3 rounded-xl border border-info/20 bg-info/5 px-4 py-3 text-[13px] leading-relaxed text-dim">
          {help}
        </div>
      )}
      <div className={`min-h-0 flex-1 px-5 pb-5 ${bodyClass}`}>{children}</div>
    </section>
  )
}

export function Empty({ children, icon }) {
  return (
    <div className="flex h-full min-h-20 flex-col items-center justify-center gap-2 rounded-xl border border-dashed border-line px-4 py-6 text-center text-[13px] text-faint">
      {icon}
      <div className="max-w-sm">{children}</div>
    </div>
  )
}

export function Button({ tone = 'default', size = 'sm', className = '', ...props }) {
  const tones = {
    default: 'border-line-strong bg-raised text-fg hover:border-faint',
    primary: 'border-white bg-white text-ink hover:bg-white/85',
    danger: 'border-bad/60 bg-bad text-ink hover:bg-bad/85',
    ok: 'border-ok/60 bg-ok text-ink hover:bg-ok/85',
    ghost: 'border-transparent bg-transparent text-dim hover:bg-raised hover:text-fg',
  }
  const sizes = {
    sm: 'px-3 py-1.5 text-xs',
    md: 'px-4 py-2 text-sm',
  }
  return (
    <button
      type="button"
      className={`inline-flex items-center justify-center gap-1.5 rounded-full border font-medium transition disabled:cursor-not-allowed disabled:opacity-40 ${sizes[size]} ${tones[tone]} ${className}`}
      {...props}
    />
  )
}

/** Small coloured status chip with a dot, e.g. "Smooth" / "Struggling". */
export function Chip({ color, children, className = '' }) {
  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded-full px-2 py-0.5 text-[11px] font-medium ${className}`}
      style={{ color, background: `${color}1a` }}
    >
      <span className="h-1.5 w-1.5 rounded-full" style={{ background: color }} />
      {children}
    </span>
  )
}

export function ConnectionBadge({ status }) {
  const live = status === 'live'
  return (
    <span
      className={`inline-flex items-center gap-1.5 text-xs ${live ? 'text-ok' : 'text-warn'}`}
      title={live ? 'Receiving live updates over a WebSocket' : 'Trying to reconnect to the live feed'}
    >
      <span className={`h-2 w-2 rounded-full ${live ? 'bg-ok' : 'animate-pulse bg-warn'}`} />
      {live ? 'Live feed connected' : status === 'connecting' ? 'Connecting…' : 'Reconnecting…'}
    </span>
  )
}
