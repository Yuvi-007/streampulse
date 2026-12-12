import { NavLink, Navigate, Route, Routes } from 'react-router-dom'
import Noc from './pages/Noc'
import Viewer from './pages/Viewer'
import Insights from './pages/Insights'
import { istTime, useNow } from './lib/time'

function Clock() {
  const now = useNow(1000)
  return <span className="num font-mono text-xs text-slate-400">{istTime(now)} IST</span>
}

const link = ({ isActive }) =>
  `rounded-md px-3 py-1.5 text-sm font-medium transition ${isActive ? 'bg-slate-800 text-white' : 'text-slate-400 hover:text-slate-100'}`

export default function App() {
  return (
    <div className="min-h-screen">
      <header className="sticky top-0 z-40 border-b border-slate-800/80 bg-slate-950/80 backdrop-blur">
        <div className="mx-auto flex max-w-[1600px] items-center justify-between gap-4 px-4 py-2.5">
          <div className="flex items-center gap-6">
            <span className="flex items-center gap-2 text-sm font-semibold tracking-tight text-white">
              <svg viewBox="0 0 32 32" className="h-6 w-6" aria-hidden="true">
                <rect width="32" height="32" rx="8" fill="#0f172a" />
                <path d="M4 17h6l3-8 5 15 3-7h7" stroke="#34d399" strokeWidth="3" fill="none" strokeLinecap="round" strokeLinejoin="round" />
              </svg>
              StreamPulse
            </span>
            <nav className="flex gap-1">
              <NavLink to="/noc" className={link}>NOC</NavLink>
              <NavLink to="/viewer" className={link}>Viewer</NavLink>
              <NavLink to="/insights" className={link}>Insights</NavLink>
            </nav>
          </div>
          <Clock />
        </div>
      </header>
      <main className="mx-auto max-w-[1600px] px-4 py-4">
        <Routes>
          <Route path="/" element={<Navigate to="/noc" replace />} />
          <Route path="/noc" element={<Noc />} />
          <Route path="/viewer" element={<Viewer />} />
          <Route path="/insights" element={<Insights />} />
          <Route path="*" element={<Navigate to="/noc" replace />} />
        </Routes>
      </main>
    </div>
  )
}
