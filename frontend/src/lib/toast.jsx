import { createContext, useCallback, useContext, useMemo, useRef, useState } from 'react'

const ToastContext = createContext(() => {})

const TONES = {
  info: 'border-info/40 text-info',
  success: 'border-ok/40 text-ok',
  warn: 'border-warn/40 text-warn',
  error: 'border-bad/50 text-bad',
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
      <div className="pointer-events-none fixed right-4 bottom-4 z-50 flex w-[22rem] max-w-[calc(100vw-2rem)] flex-col gap-2" role="status" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className={`animate-slide-in rounded-2xl border bg-raised/95 px-4 py-3 shadow-2xl shadow-black/60 backdrop-blur ${TONES[t.tone]}`}>
            <div className="text-sm font-semibold">{t.title}</div>
            {t.body && <div className="mt-0.5 text-xs leading-snug text-dim">{t.body}</div>}
          </div>
        ))}
      </div>
    </ToastContext.Provider>
  )
}

export function useToast() {
  return useContext(ToastContext)
}
