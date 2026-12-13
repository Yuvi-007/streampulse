import { NavLink, Navigate, Route, Routes } from 'react-router-dom'
import Noc from './pages/Noc'
import Viewer from './pages/Viewer'
import Insights from './pages/Insights'
import { istTime, useNow } from './lib/time'

function Clock() {
  const now = useNow(1000)
  return (
    <span className="num hidden text-xs text-dim sm:inline" title="India Standard Time">
      {istTime(now)} IST
    </span>
  )
}

const PAGES = [
  { to: '/noc', label: 'Control room', hint: 'What the operations team sees' },
  { to: '/viewer', label: 'Viewer app', hint: 'What one fan sees on their screen' },
  { to: '/insights', label: 'Daily reports', hint: 'Yesterday’s numbers from the batch pipeline' },
]

const link = ({ isActive }) =>
  `rounded-full px-3.5 py-1.5 text-[13px] font-medium transition whitespace-nowrap ${
    isActive ? 'bg-white text-ink' : 'text-dim hover:text-fg'
  }`

export function Logo({ className = 'h-7 w-7' }) {
  return (
    <svg viewBox="0 0 32 32" className={className} aria-hidden="true">
      <rect width="32" height="32" rx="9" fill="#16181b" />
      <path d="M4 17h6l3-8 5 15 3-7h7" stroke="#2dd4bf" strokeWidth="2.6" fill="none" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  )
}

export default function App() {
  return (
    <div className="min-h-screen">
      <a href="#main" className="sr-only focus:not-sr-only focus:fixed focus:top-2 focus:left-2 focus:z-50 focus:rounded-full focus:bg-white focus:px-4 focus:py-2 focus:text-ink">
        Skip to content
      </a>
      <header className="sticky top-0 z-40 border-b border-line/70 bg-ink/80 backdrop-blur-md">
        <div className="mx-auto flex max-w-[1440px] items-center justify-between gap-4 px-4 py-3 sm:px-6">
          <div className="flex min-w-0 items-center gap-6">
            <span className="flex items-center gap-2.5">
              <Logo />
              <span className="font-display text-[17px] font-semibold text-fg">StreamPulse</span>
            </span>
            <nav className="flex gap-1 overflow-x-auto scrollbar-thin" aria-label="Pages">
              {PAGES.map((p) => (
                <NavLink key={p.to} to={p.to} className={link} title={p.hint}>
                  {p.label}
                </NavLink>
              ))}
            </nav>
          </div>
          <Clock />
        </div>
      </header>
      <main id="main" className="mx-auto max-w-[1440px] px-4 pt-6 pb-16 sm:px-6">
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
