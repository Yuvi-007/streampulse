import React from 'react'

export default function App() {
  return (
    <div className="min-h-screen flex flex-col items-center justify-center p-6 bg-slate-950 text-slate-100">
      <div className="max-w-lg w-full rounded-xl border border-slate-800 bg-slate-900/80 p-6 shadow-lg">
        <div className="flex items-center justify-between mb-4">
          <h1 className="text-xl font-bold tracking-tight text-sky-400">
            StreamPulse UI Shell
          </h1>
          <span className="text-xs font-mono px-2.5 py-1 rounded bg-amber-500/10 text-amber-300 border border-amber-500/30">
            T-MINUS BOILERPLATE
          </span>
        </div>
        <p className="text-sm text-slate-300 mb-4">
          React + Vite + Tailwind + Recharts + react-leaflet shell verified. Business views
          (<code className="text-sky-300">/noc</code>, <code className="text-sky-300">/viewer</code>,{' '}
          <code className="text-sky-300">/insights</code>) unlock at 0:00 kick-off.
        </p>
        <div className="text-xs font-mono text-slate-400 border-t border-slate-800 pt-3">
          Display Timezone: Asia/Kolkata (IST) • Backend Target: {import.meta.env.VITE_API_URL || 'http://localhost:8000'}
        </div>
      </div>
    </div>
  )
}

// TODO (0:00 - R-3): Add React Router routes (/noc, /viewer, /insights), WebSocket hook, Recharts 60s line chart, and India CDN Leaflet map.