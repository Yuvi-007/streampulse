import { createContext, useCallback, useContext, useMemo, useRef, useState } from 'react'

const ToastContext = createContext(() => {})

const TONES = {
  info: 'border-sky-500/40 bg-sky-950/90 text-sky-100',
  success: 'border-emerald-500/40 bg-emerald-950/90 text-emerald-100',
  warn: 'border-amber-500/40 bg-amber-950/90 text-amber-100',
  error: 'border-rose-500/40 bg-rose-950/90 text-rose-100',
}

export function ToastProvider({ children }) {
  const [toasts, setToasts] = useState([])
  const seq = useRef(0)

  const push = useCallback((title, { tone = 'info', body, ttl = 4000 } = {}) => {
    const id = ++seq.current
    setToasts((t) => [...t.slice(-3), { id, title, body, tone }])
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), ttl)
  }, [])

  const value = useMemo(() => push, [push])

  return (
    <ToastContext.Provider value={value}>
      {children}
      <div className="pointer-events-none fixed right-4 bottom-4 z-50 flex w-80 flex-col gap-2" role="status" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className={`animate-slide-in rounded-lg border px-4 py-3 shadow-xl backdrop-blur ${TONES[t.tone]}`}>
            <div className="text-sm font-semibold">{t.title}</div>
            {t.body && <div className="mt-0.5 text-xs opacity-80">{t.body}</div>}
          </div>
        ))}
      </div>
    </ToastContext.Provider>
  )
}

export function useToast() {
  return useContext(ToastContext)
}
