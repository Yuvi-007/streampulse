import { useCallback, useEffect, useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import { api, DEMO_SESSION_ID, DEMO_USER_ID } from '../lib/api'
import { useSocket } from '../lib/useSocket'
import { useToast } from '../lib/toast'
import { Button, Empty, LivePill, Panel } from '../components/Panel'
import { fmtInt, fmtPct, isNum, qualityOf } from '../lib/format'
import { istStamp, istTime } from '../lib/time'

const QUALITY_TONE = {
  '1080p': 'bg-emerald-500 text-emerald-950',
  '720p': 'bg-sky-500 text-sky-950',
  '480p': 'bg-amber-400 text-amber-950',
  '360p': 'bg-orange-500 text-orange-950',
  '240p': 'bg-rose-500 text-rose-950',
}

function QualityBadge({ label }) {
  // key={label} remounts the badge so it animates on every quality change.
  return (
    <span key={label || 'none'} className={`animate-pop inline-flex rounded-md px-2.5 py-1 text-sm font-bold shadow-lg ${QUALITY_TONE[label] || 'bg-slate-700 text-slate-200'}`}>
      {label || '—'}
    </span>
  )
}

function Player({ session, at }) {
  const ratio = session?.rebuffer_ratio_60s
  const buffering = isNum(ratio) && ratio > 0.02
  return (
    <div className="relative aspect-video overflow-hidden rounded-xl border border-slate-800 bg-gradient-to-br from-emerald-950 via-slate-900 to-sky-950">
      {/* animated placeholder for the simulated stream */}
      <div className="absolute inset-x-[18%] top-[22%] bottom-[22%] rounded-[50%] border-2 border-emerald-400/20" />
      <div className="absolute top-[30%] bottom-[30%] left-1/2 w-6 -translate-x-1/2 rounded-sm bg-amber-200/10" />
      <div className="absolute inset-0 overflow-hidden">
        <div className="animate-sweep absolute inset-y-0 w-1/3 bg-gradient-to-r from-transparent via-white/5 to-transparent" />
      </div>
      <div className="absolute top-3 left-3 flex items-center gap-2">
        <span className="rounded bg-rose-600 px-2 py-0.5 text-[11px] font-bold tracking-wider text-white">LIVE</span>
        <span className="rounded bg-black/40 px-2 py-0.5 text-[11px] text-slate-200">simulated stream · {session?.content_id || 'MATCH-FINAL-001'}</span>
      </div>
      <div className="absolute top-3 right-3">
        <QualityBadge label={session?.quality_label} />
      </div>
      {buffering && (
        <div className="absolute inset-0 flex items-center justify-center bg-black/30">
          <div className="h-10 w-10 animate-spin rounded-full border-4 border-white/20 border-t-white" aria-label="buffering" />
        </div>
      )}
      <div className="absolute inset-x-3 bottom-3 flex items-end justify-between gap-3">
        <div className="text-xs text-slate-300">
          <div className="text-base font-semibold text-white">Cricket Final · Last over</div>
          <div className="num">
            {session?.cdn_node || '—'} · {session?.city || '—'} · {fmtInt(session?.bitrate_kbps)} kbps · rebuffer 60s {fmtPct(ratio)}
          </div>
        </div>
        <LivePill at={at} staleAfter={15} />
      </div>
    </div>
  )
}

function RecCard({ item, rank, onEngage, pending }) {
  return (
    <li className="flex w-56 shrink-0 flex-col justify-between rounded-lg border border-slate-800 bg-slate-900/70 p-3">
      <div>
        <div className="flex items-start justify-between gap-2">
          <span className="text-[10px] font-semibold text-slate-500">#{rank}</span>
          {isNum(item.score) && <span className="num text-[10px] text-slate-500">score {item.score.toFixed(3)}</span>}
        </div>
        <div className="mt-1 line-clamp-2 text-sm font-semibold text-slate-100" title={item.title || item.content_id}>
          {item.title || item.content_id}
        </div>
        <div className="mt-0.5 truncate text-[11px] text-slate-400">
          {[item.genre, item.language].filter(Boolean).join(' · ') || item.content_id}
        </div>
        {item.reason && <div className="mt-2 line-clamp-2 text-[11px] text-emerald-300/90">{item.reason}</div>}
      </div>
      <div className="mt-3 flex gap-1.5">
        <Button className="flex-1" disabled={pending} onClick={() => onEngage('click_recommendation', item)} aria-label={`Play ${item.title || item.content_id}`}>
          ▶ Play
        </Button>
        <Button disabled={pending} onClick={() => onEngage('like', item)} aria-label={`Like ${item.title || item.content_id}`}>
          ♥ Like
        </Button>
        <Button disabled={pending} onClick={() => onEngage('watchlist', item)} aria-label={`Add ${item.title || item.content_id} to watchlist`}>
          ＋ List
        </Button>
      </div>
    </li>
  )
}

export default function Viewer() {
  const [params] = useSearchParams()
  const sessionId = params.get('session') || DEMO_SESSION_ID
  const userId = params.get('user') || DEMO_USER_ID
  const toast = useToast()

  const [session, setSession] = useState(null)
  const [sessionAt, setSessionAt] = useState(null)
  const [upNext, setUpNext] = useState(null)
  const [upNextAt, setUpNextAt] = useState(null)
  const [query, setQuery] = useState('')
  const [pending, setPending] = useState(false)
  const [log, setLog] = useState([])

  // First paint over REST; afterwards everything is pushed over /ws/viewer.
  useEffect(() => {
    const ctrl = new AbortController()
    api(`/api/viewer/session/${encodeURIComponent(sessionId)}`, { signal: ctrl.signal })
      .then((s) => {
        setSession(s)
        setSessionAt(Date.now())
      })
      .catch(() => {})
    api(`/api/viewer/${encodeURIComponent(userId)}/up-next`, { signal: ctrl.signal })
      .then((u) => {
        setUpNext(u)
        setUpNextAt(Date.now())
      })
      .catch(() => {})
    return () => ctrl.abort()
  }, [sessionId, userId])

  const onMessage = useCallback(
    (msg) => {
      if (msg.type === 'quality') {
        setSession({ ...msg.data, server_ts: msg.server_ts })
        setSessionAt(Date.now())
      } else if (msg.type === 'up_next') {
        setUpNext(msg.data)
        setUpNextAt(Date.now())
      } else if (msg.type === 'action' && msg.data?.action === 'LOWER_BITRATE') {
        const a = msg.data
        toast('Auto-switched to keep you watching', {
          tone: 'warn',
          body: `${qualityOf(a.from_kbps) || a.from_kbps} → ${qualityOf(a.to_kbps) || a.to_kbps} · ${istTime(a.scored_at)} IST`,
          ttl: 6000,
        })
      }
    },
    [toast],
  )
  const wsStatus = useSocket(
    `/ws/viewer/${encodeURIComponent(sessionId)}?user_id=${encodeURIComponent(userId)}`,
    onMessage,
  )

  const items = useMemo(() => upNext?.items || [], [upNext])
  const q = query.trim().toLowerCase()
  const visible = useMemo(
    () =>
      q
        ? items.filter((i) => [i.title, i.genre, i.language, i.content_id].some((f) => f && f.toLowerCase().includes(q)))
        : items,
    [items, q],
  )

  const engage = useCallback(
    async (action, contentId, queryText = null, label) => {
      setPending(true)
      try {
        const res = await api('/api/viewer/engage', {
          method: 'POST',
          body: { user_id: userId, content_id: contentId, action, query_text: queryText },
        })
        setLog((l) => [{ ...res.event, kafka: res.kafka, label }, ...l].slice(0, 8))
        toast(`${action} sent`, {
          tone: 'success',
          body: `${label || contentId} → engagement_event p${res.kafka.partition}@${res.kafka.offset}`,
        })
      } catch (err) {
        toast(`${action} failed`, { tone: 'error', body: err.message })
      } finally {
        setPending(false)
      }
    },
    [userId, toast],
  )

  const onEngage = useCallback(
    (action, item) => engage(action, item.content_id, null, item.title || item.content_id),
    [engage],
  )

  const onSearch = (e) => {
    e.preventDefault()
    if (!q) return
    // engagement_event needs a content_id: attach the search to the best visible match,
    // otherwise to what the viewer is watching right now.
    const target = visible[0] || null
    const contentId = target?.content_id || session?.content_id || 'MATCH-FINAL-001'
    engage('search', contentId, query.trim(), target?.title || contentId)
  }

  const sourceNote = {
    'ml-scorer': 'Session-aware re-rank from ml-scorer /rerank',
    'als-fallback': 'Re-ranker unreachable · showing raw ALS list from rec:{user_id}',
    unavailable: 'Re-ranker unreachable and no ALS list in Redis yet',
  }[upNext?.source]

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold text-slate-100">Viewer</h1>
          <p className="font-mono text-xs text-slate-500">
            session {sessionId} · user {userId}
          </p>
        </div>
        <span className={`text-xs ${wsStatus === 'live' ? 'text-emerald-400' : 'text-amber-300'}`}>ws/viewer: {wsStatus}</span>
      </div>

      <div className="grid gap-3 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <Player session={session} at={sessionAt} />
        </div>
        <Panel title="Session" subtitle="session:{id} · simulator demo view" at={sessionAt} staleAfter={15}>
          <dl className="grid grid-cols-2 gap-x-3 gap-y-2 text-xs">
            <dt className="text-slate-500">Quality</dt>
            <dd className="font-semibold text-slate-100">{session?.quality_label || '—'}</dd>
            <dt className="text-slate-500">Bitrate</dt>
            <dd className="num text-slate-200">{fmtInt(session?.bitrate_kbps)} kbps</dd>
            <dt className="text-slate-500">CDN node</dt>
            <dd className="font-mono text-slate-200">{session?.cdn_node || '—'}</dd>
            <dt className="text-slate-500">Rebuffer (60s)</dt>
            <dd className="num text-slate-200">{fmtPct(session?.rebuffer_ratio_60s)}</dd>
            <dt className="text-slate-500">Churn score</dt>
            <dd className="num text-slate-200">{isNum(session?.churn_score) ? session.churn_score.toFixed(2) : '—'}</dd>
            <dt className="text-slate-500">Status</dt>
            <dd className={session?.status === 'at_risk' ? 'text-amber-300' : 'text-slate-200'}>{session?.status || '—'}</dd>
            <dt className="text-slate-500">Updated</dt>
            <dd className="num text-slate-400">{istStamp(session?.server_ts)}</dd>
          </dl>
        </Panel>
      </div>

      <Panel
        title="Up next"
        subtitle={sourceNote || 'Loading recommendations…'}
        at={upNextAt}
        staleAfter={60}
        actions={
          <form onSubmit={onSearch} className="flex items-center gap-1.5" role="search">
            <input
              value={query}
              onChange={(e) => setQuery(e.target.value)}
              placeholder="Search titles, genres…"
              aria-label="Search"
              className="w-48 rounded-md border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-200 placeholder:text-slate-600"
            />
            <Button type="submit" tone="primary" disabled={!q || pending}>
              Search
            </Button>
          </form>
        }
      >
        {visible.length ? (
          <ol className="flex gap-3 overflow-x-auto pb-2 scrollbar-thin">
            {visible.map((item) => (
              <RecCard key={item.content_id} item={item} rank={items.indexOf(item) + 1} onEngage={onEngage} pending={pending} />
            ))}
          </ol>
        ) : (
          <Empty>
            {items.length
              ? `No up-next titles match “${query}” · press Search to log the query`
              : upNext
                ? `No recommendations for ${userId}${upNext.error ? ` (${upNext.error})` : ''}`
                : 'Loading…'}
          </Empty>
        )}
      </Panel>

      <Panel title="Engagement sent" subtitle="POST /api/viewer/engage → Kafka engagement_event">
        {log.length ? (
          <ul className="space-y-1 text-xs">
            {log.map((e) => (
              <li key={`${e.timestamp}-${e.kafka.offset}`} className="num flex justify-between gap-3">
                <span className="text-slate-300">
                  <b className="text-slate-100">{e.action}</b> · {e.label}
                  {e.query_text && <span className="text-slate-500"> · “{e.query_text}”</span>}
                </span>
                <span className="text-slate-500">
                  {istTime(e.timestamp)} IST · p{e.kafka.partition}@{e.kafka.offset}
                </span>
              </li>
            ))}
          </ul>
        ) : (
          <Empty>Like, add to watchlist, play or search to send engagement events</Empty>
        )}
      </Panel>
    </div>
  )
}
