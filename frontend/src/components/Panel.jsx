import { useNow } from '../lib/time'

/** "LIVE · updated Xs ago" pill: green while fresh, amber when stale, grey before first data. */
export function LivePill({ at, staleAfter = 10 }) {
  const now = useNow(1000)
  if (!at) {
    return (
      <span className="inline-flex items-center gap-1.5 rounded-full border border-slate-700 px-2 py-0.5 text-[10px] font-medium tracking-wide text-slate-500 uppercase">
        <span className="h-1.5 w-1.5 rounded-full bg-slate-600" /> waiting
      </span>
    )
  }
  const age = Math.max(0, Math.round((now - at) / 1000))
  const fresh = age <= staleAfter
  return (
    <span
      className={`num inline-flex items-center gap-1.5 rounded-full border px-2 py-0.5 text-[10px] font-medium tracking-wide uppercase ${
        fresh ? 'border-emerald-500/30 text-emerald-300' : 'border-amber-500/30 text-amber-300'
      }`}
    >
      <span className="relative flex h-1.5 w-1.5">
        {fresh && <span className="absolute inline-flex h-full w-full animate-ping rounded-full bg-emerald-400 opacity-60" />}
        <span className={`relative inline-flex h-1.5 w-1.5 rounded-full ${fresh ? 'bg-emerald-400' : 'bg-amber-400'}`} />
      </span>
      live · {age}s ago
    </span>
  )
}

export function Panel({ title, subtitle, at, staleAfter, actions, className = '', bodyClass = '', children }) {
  return (
    <section className={`flex min-w-0 flex-col rounded-xl border border-slate-800 bg-slate-900/60 shadow-sm ${className}`}>
      <header className="flex items-center justify-between gap-3 border-b border-slate-800/80 px-4 py-2.5">
        <div className="min-w-0">
          <h2 className="truncate text-sm font-semibold text-slate-100">{title}</h2>
          {subtitle && <p className="truncate text-[11px] text-slate-500">{subtitle}</p>}
        </div>
        <div className="flex shrink-0 items-center gap-2">
          {actions}
          {at !== undefined && <LivePill at={at} staleAfter={staleAfter} />}
        </div>
      </header>
      <div className={`min-h-0 flex-1 p-4 ${bodyClass}`}>{children}</div>
    </section>
  )
}

export function Empty({ children }) {
  return <div className="flex h-full min-h-16 items-center justify-center text-center text-xs text-slate-500">{children}</div>
}

export function Button({ tone = 'default', className = '', ...props }) {
  const tones = {
    default: 'border-slate-700 bg-slate-800 text-slate-200 hover:bg-slate-700',
    primary: 'border-emerald-500/50 bg-emerald-600/90 text-white hover:bg-emerald-500',
    danger: 'border-rose-500/50 bg-rose-600/80 text-white hover:bg-rose-500',
    ghost: 'border-transparent bg-transparent text-slate-300 hover:bg-slate-800',
  }
  return (
    <button
      type="button"
      className={`inline-flex items-center justify-center gap-1.5 rounded-md border px-3 py-1.5 text-xs font-medium transition focus-visible:ring-2 focus-visible:ring-sky-400 focus-visible:outline-none disabled:cursor-not-allowed disabled:opacity-50 ${tones[tone]} ${className}`}
      {...props}
    />
  )
}
