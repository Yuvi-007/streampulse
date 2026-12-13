import { useCallback, useEffect, useMemo, useRef, useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { api, DEMO_SESSION_ID, DEMO_USER_ID } from '../lib/api'
import { useSocket } from '../lib/useSocket'
import { useToast } from '../lib/toast'
import { Button, Chip, ConnectionBadge, Empty, LivePill, Panel } from '../components/Panel'
import { fmtBitrate, fmtPct, isNum, qualityOf, ratioTone, TONE_FILL } from '../lib/format'
import { istStamp, istTime } from '../lib/time'

const LADDER = ['240p', '360p', '480p', '720p', '1080p']
const RISK_LINE = 0.3 // ml-scorer flags a session as at-risk at this churn score
const BUFFER_LIMIT = 0.02

const ACTION_WORDS = {
  click_recommendation: { done: 'Playing', verb: 'Play' },
  like: { done: 'Liked', verb: 'Like' },
  watchlist: { done: 'Saved to your list', verb: 'Save' },
  search: { done: 'Searched for', verb: 'Search' },
}

/* ---------- player ---------- */

function QualityBadge({ label }) {
  // key={label} remounts the badge so it animates on every quality change.
  return (
    <span key={label || 'none'} className="animate-pop inline-flex items-center gap-1.5 rounded-full bg-black/55 px-3 py-1 text-sm font-semibold text-white backdrop-blur">
      <span className="h-1.5 w-1.5 rounded-full bg-ok" />
      {label || '—'}
    </span>
  )
}

function Player({ session, at, notice }) {
  const ratio = session?.rebuffer_ratio_60s
  const buffering = isNum(ratio) && ratio > BUFFER_LIMIT
  return (
    <div className="relative aspect-video overflow-hidden rounded-3xl border border-line bg-[#06110d]">
      {/* stylised stadium for the simulated stream */}
      <div className="absolute inset-0 bg-[radial-gradient(70%_60%_at_50%_60%,#0f3d2c_0%,#07140f_60%,#030605_100%)]" />
      <div className="absolute inset-x-[16%] top-[24%] bottom-[14%] rounded-[50%] border border-ok/15" />
      <div className="absolute inset-x-[30%] top-[38%] bottom-[24%] rounded-[50%] border border-ok/10" />
      <div className="absolute top-[34%] bottom-[30%] left-1/2 w-[5%] -translate-x-1/2 rounded-sm bg-[#c9b98a]/20" />
      <div className="absolute inset-0 overflow-hidden">
        <div className="animate-sweep absolute inset-y-0 w-1/4 bg-gradient-to-r from-transparent via-white/[0.04] to-transparent" />
      </div>
      <div className="absolute inset-0 bg-gradient-to-t from-black/80 via-transparent to-black/40" />

      <div className="absolute top-4 left-4 flex items-center gap-2">
        <span className="rounded-md bg-bad px-2 py-0.5 text-[11px] font-bold text-ink">LIVE</span>
        <span className="rounded-md bg-black/50 px-2 py-0.5 text-[11px] text-fg backdrop-blur">Simulated stream</span>
      </div>
      <div className="absolute top-4 right-4">
        <QualityBadge label={session?.quality_label} />
      </div>

      {buffering && (
        <div className="absolute inset-0 flex flex-col items-center justify-center gap-3 bg-black/45">
          <div className="h-12 w-12 animate-spin rounded-full border-4 border-white/15 border-t-white" aria-hidden="true" />
          <span className="text-sm font-medium text-white">Buffering…</span>
        </div>
      )}

      {notice && (
        <div key={notice.id} className="animate-slide-in absolute inset-x-4 bottom-20 mx-auto max-w-md rounded-2xl border border-ok/40 bg-black/75 px-4 py-3 text-center backdrop-blur sm:bottom-24" role="status">
          <div className="text-sm font-semibold text-ok">StreamPulse stepped in</div>
          <div className="mt-0.5 text-[13px] text-fg">{notice.text}</div>
        </div>
      )}

      <div className="absolute inset-x-4 bottom-4 flex flex-wrap items-end justify-between gap-3">
        <div>
          <div className="font-display text-xl font-semibold text-white sm:text-2xl">Cricket final, last over</div>
          <div className="num mt-0.5 text-xs text-white/70">
            {session?.city ? `Watching from ${session.city}` : 'Waiting for the player'}
            {isNum(session?.bitrate_kbps) && `, ${fmtBitrate(session.bitrate_kbps)}`}
          </div>
        </div>
        <LivePill at={at} staleAfter={15} />
      </div>
    </div>
  )
}

/* ---------- "what StreamPulse sees" ---------- */

function Meter({ value, max, marker, markerLabel, color }) {
  const w = isNum(value) ? Math.min(100, (100 * value) / max) : 0
  const m = (100 * marker) / max
  return (
    <div className="relative pt-1 pb-5">
      <div className="relative h-2 overflow-hidden rounded-full bg-raised">
        <div className="absolute inset-y-0 left-0 rounded-full transition-[width] duration-700" style={{ width: `${w}%`, background: color }} />
      </div>
      <div className="absolute top-0 h-4 w-px bg-fg/60" style={{ left: `${m}%` }} />
      <div className="absolute top-5 -translate-x-1/2 text-[11px] whitespace-nowrap text-faint" style={{ left: `${m}%` }}>
        {markerLabel}
      </div>
    </div>
  )
}

function QualityLadder({ label }) {
  const idx = LADDER.indexOf(label)
  return (
    <div className="grid grid-cols-5 gap-1" role="img" aria-label={`Picture quality ${label || 'unknown'}`}>
      {LADDER.map((q, i) => (
        <div key={q} className="text-center">
          <div className={`h-2 rounded-full transition ${idx >= 0 && i <= idx ? 'bg-ok' : 'bg-raised'} ${i === idx ? 'ring-2 ring-ok/40' : ''}`} />
          <div className={`mt-1.5 text-[11px] ${i === idx ? 'font-semibold text-fg' : 'text-faint'}`}>{q}</div>
        </div>
      ))}
    </div>
  )
}

function verdict(session) {
  if (!session) return { tone: 'muted', text: 'Waiting for this viewer’s first heartbeat…' }
  const risky = session.status === 'at_risk' || (isNum(session.churn_score) && session.churn_score >= RISK_LINE)
  if (risky && session.last_action === 'LOWER_BITRATE')
    return { tone: 'warn', text: 'This fan was close to quitting, so the AI lowered the picture quality to stop the buffering.' }
  if (risky) return { tone: 'warn', text: 'This fan looks likely to quit. StreamPulse is stepping in.' }
  if (isNum(session.rebuffer_ratio_60s) && session.rebuffer_ratio_60s > BUFFER_LIMIT)
    return { tone: 'bad', text: 'The video keeps stalling. The AI is watching closely.' }
  return { tone: 'good', text: 'Watching happily. Nothing needs fixing.' }
}

function Insight({ session, at }) {
  const v = verdict(session)
  const ratio = session?.rebuffer_ratio_60s
  const risk = session?.churn_score
  const riskColor = isNum(risk) && risk >= RISK_LINE ? TONE_FILL.warn : TONE_FILL.good
  return (
    <Panel
      title="What StreamPulse sees"
      subtitle="The same viewer, through the eyes of the system."
      help="The player sends a heartbeat every few seconds. Spark works out how much this session buffered in the last minute, and the churn model (LightGBM) turns that into a quit risk. At 30% or more, the scorer tells the player to drop its bitrate (LOWER_BITRATE)."
      at={at}
      staleAfter={15}
      className="h-full"
    >
      <div className="space-y-5">
        <p className="rounded-xl px-4 py-3 text-[14px] leading-snug font-medium" style={{ color: TONE_FILL[v.tone], background: `${TONE_FILL[v.tone]}14` }} aria-live="polite">
          {v.text}
        </p>

        <div>
          <div className="mb-2 flex justify-between text-[13px]">
            <span className="text-dim">Picture quality</span>
            <span className="num text-fg">{fmtBitrate(session?.bitrate_kbps)}</span>
          </div>
          <QualityLadder label={session?.quality_label} />
        </div>

        <div>
          <div className="mb-1 flex justify-between text-[13px]">
            <span className="text-dim">Time spent buffering, last minute</span>
            <span className="num font-medium" style={{ color: TONE_FILL[ratioTone(ratio)] }}>
              {fmtPct(ratio)}
            </span>
          </div>
          <Meter value={ratio} max={0.04} marker={BUFFER_LIMIT} markerLabel="2% limit" color={TONE_FILL[ratioTone(ratio)]} />
        </div>

        <div>
          <div className="mb-1 flex justify-between text-[13px]">
            <span className="text-dim">Chance this fan quits</span>
            <span className="num font-medium" style={{ color: riskColor }}>
              {isNum(risk) ? `${Math.round(risk * 100)}%` : '—'}
            </span>
          </div>
          <Meter value={risk} max={1} marker={RISK_LINE} markerLabel="AI steps in at 30%" color={riskColor} />
        </div>

        <dl className="grid grid-cols-2 gap-3 border-t border-line pt-4 text-[13px]">
          <div>
            <dt className="text-faint">Served by</dt>
            <dd className="mt-0.5 text-fg">
              {session?.cdn_node || '—'}
              {session?.city && <span className="text-dim"> in {session.city}</span>}
            </dd>
          </div>
          <div>
            <dt className="text-faint">Last heartbeat</dt>
            <dd className="num mt-0.5 text-fg">{istStamp(session?.server_ts)}</dd>
          </div>
        </dl>
      </div>
    </Panel>
  )
}

/* ---------- recommendations ---------- */

function hash(str) {
  // FNV-1a with a final avalanche, so near-identical ids (T-01633, T-01634) get very different colours.
  let h = 2166136261
  for (let i = 0; i < str.length; i++) h = Math.imul(h ^ str.charCodeAt(i), 16777619)
  h ^= h >>> 16
  h = Math.imul(h, 2246822507)
  h ^= h >>> 13
  return h >>> 0
}

function Poster({ item }) {
  const h = hash(item.content_id || item.title || '')
  const hue = h % 360
  const hue2 = (hue + 40 + (h % 80)) % 360
  return (
    <div
      className="relative flex aspect-[16/10] items-end overflow-hidden rounded-xl p-3"
      style={{ background: `linear-gradient(135deg, hsl(${hue} 45% 24%), hsl(${hue2} 55% 9%))` }}
      aria-hidden="true"
    >
      <div className="absolute -top-6 -right-6 h-24 w-24 rounded-full" style={{ background: `hsl(${hue2} 70% 55% / 0.22)` }} />
      <span className="font-display relative line-clamp-2 text-lg leading-tight font-semibold text-white/90">{item.title || item.content_id}</span>
    </div>
  )
}

function RecCard({ item, rank, onEngage, pending, done }) {
  const name = item.title || item.content_id
  return (
    <li className="flex w-64 shrink-0 snap-start flex-col gap-3 rounded-2xl border border-line bg-raised/40 p-3">
      <div className="relative">
        <Poster item={item} />
        <span className="num absolute top-2 left-2 rounded-full bg-black/55 px-2 py-0.5 text-[11px] text-white backdrop-blur">#{rank}</span>
      </div>
      <div className="min-h-0 flex-1 px-1">
        <div className="text-xs text-dim">{[item.genre, item.language].filter(Boolean).join(', ') || item.content_id}</div>
        {item.reason && <p className="mt-1.5 line-clamp-2 text-[13px] leading-snug text-ok/90">{item.reason}</p>}
      </div>
      <div className="flex gap-1.5">
        <Button tone="primary" className="flex-1" disabled={pending} onClick={() => onEngage('click_recommendation', item)} aria-label={`Play ${name}`}>
          ▶ Play
        </Button>
        <Button disabled={pending} tone={done.like ? 'ok' : 'default'} onClick={() => onEngage('like', item)} aria-label={`Like ${name}`} aria-pressed={!!done.like}>
          ♥ Like
        </Button>
        <Button disabled={pending} tone={done.watchlist ? 'ok' : 'default'} onClick={() => onEngage('watchlist', item)} aria-label={`Save ${name} to your list`} aria-pressed={!!done.watchlist}>
          ＋ Save
        </Button>
      </div>
    </li>
  )
}

/* ---------- timeline ---------- */

const KIND_COLOR = {
  ai: TONE_FILL.good,
  quality: '#8ab4ff',
  risk: TONE_FILL.warn,
  you: '#eeeff1',
}

function Timeline({ items }) {
  if (!items.length) {
    return (
      <Empty>
        Nothing yet. Like or save a title, or break the Pune server from the{' '}
        <Link to="/noc" className="text-fg underline underline-offset-2">
          control room
        </Link>
        , and every reaction shows up here.
      </Empty>
    )
  }
  return (
    <div className="max-h-[420px] overflow-y-auto pl-2 scrollbar-thin">
    <ol className="relative space-y-3 border-l border-line pl-5">
      {items.map((e) => (
        <li key={e.id} className="animate-slide-in relative">
          <span className="absolute top-1.5 -left-[25px] h-2.5 w-2.5 rounded-full ring-4 ring-panel" style={{ background: KIND_COLOR[e.kind] }} />
          <div className="flex flex-wrap items-baseline justify-between gap-x-3">
            <span className="text-[13px] text-fg">{e.text}</span>
            <span className="num text-xs text-faint">{istTime(e.at)} IST</span>
          </div>
          {e.sub && <div className="mt-0.5 text-xs leading-snug text-faint">{e.sub}</div>}
        </li>
      ))}
    </ol>
    </div>
  )
}

/* ---------- page ---------- */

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
  const [timeline, setTimeline] = useState([])
  const [notice, setNotice] = useState(null)
  const [engaged, setEngaged] = useState({})
  const prev = useRef(null)
  const seq = useRef(0)

  const addEvent = useCallback((e) => {
    seq.current += 1
    const id = seq.current
    setTimeline((t) => [{ id, at: Date.now(), ...e }, ...t].slice(0, 15))
  }, [])

  // Compare every session update with the previous one and narrate what changed.
  const applySession = useCallback(
    (next) => {
      const before = prev.current
      if (before && next) {
        if (before.quality_label && next.quality_label && before.quality_label !== next.quality_label) {
          const up = LADDER.indexOf(next.quality_label) > LADDER.indexOf(before.quality_label)
          addEvent({
            kind: 'quality',
            text: `Picture quality ${up ? 'went up' : 'dropped'} from ${before.quality_label} to ${next.quality_label}`,
          })
        }
        if (before.status !== 'at_risk' && next.status === 'at_risk') {
          addEvent({
            kind: 'risk',
            text: 'StreamPulse flagged this fan as likely to quit',
            sub: isNum(next.churn_score) ? `Quit risk ${Math.round(next.churn_score * 100)}%` : undefined,
          })
        }
        if (before.status === 'at_risk' && next.status && next.status !== 'at_risk') {
          addEvent({ kind: 'ai', text: 'This fan is no longer at risk of quitting' })
        }
      }
      prev.current = next
      setSession(next)
      setSessionAt(Date.now())
    },
    [addEvent],
  )

  // First paint over REST; afterwards everything is pushed over /ws/viewer.
  useEffect(() => {
    const ctrl = new AbortController()
    prev.current = null
    api(`/api/viewer/session/${encodeURIComponent(sessionId)}`, { signal: ctrl.signal })
      .then(applySession)
      .catch(() => {})
    api(`/api/viewer/${encodeURIComponent(userId)}/up-next`, { signal: ctrl.signal })
      .then((u) => {
        setUpNext(u)
        setUpNextAt(Date.now())
      })
      .catch(() => {})
    return () => ctrl.abort()
  }, [sessionId, userId, applySession])

  useEffect(() => {
    if (!notice) return undefined
    const id = setTimeout(() => setNotice(null), 7000)
    return () => clearTimeout(id)
  }, [notice])

  const onMessage = useCallback(
    (msg) => {
      if (msg.type === 'quality') {
        applySession({ ...msg.data, server_ts: msg.server_ts })
      } else if (msg.type === 'up_next') {
        setUpNext(msg.data)
        setUpNextAt(Date.now())
      } else if (msg.type === 'action' && msg.data?.action === 'LOWER_BITRATE') {
        const a = msg.data
        const from = qualityOf(a.from_kbps) || `${a.from_kbps} kbps`
        const to = qualityOf(a.to_kbps) || `${a.to_kbps} kbps`
        seq.current += 1
        setNotice({ id: seq.current, text: `Quality lowered from ${from} to ${to} so the video keeps playing instead of buffering.` })
        addEvent({
          kind: 'ai',
          text: `AI lowered quality from ${from} to ${to} to stop buffering`,
          sub: isNum(a.churn_score) ? `Quit risk was ${Math.round(a.churn_score * 100)}%` : undefined,
        })
        toast('StreamPulse stepped in to keep you watching', {
          tone: 'warn',
          body: `${from} to ${to} at ${istTime(a.scored_at)} IST`,
          ttl: 6000,
        })
      }
    },
    [toast, applySession, addEvent],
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
      const words = ACTION_WORDS[action] || { done: action, verb: action }
      try {
        const res = await api('/api/viewer/engage', {
          method: 'POST',
          body: { user_id: userId, content_id: contentId, action, query_text: queryText },
        })
        const what = action === 'search' ? `“${queryText}”` : label || contentId
        setEngaged((e) => ({ ...e, [contentId]: { ...e[contentId], [action]: true } }))
        addEvent({
          kind: 'you',
          text: `${words.done} ${what}`,
          sub: `Sent to Kafka (engagement_event, partition ${res.kafka.partition}, offset ${res.kafka.offset}). The list re-ranks shortly.`,
        })
        toast(`${words.done} ${what}`, { tone: 'success', body: 'Your recommendations will update in a few seconds.' })
      } catch (err) {
        toast(`${words.verb} failed`, { tone: 'error', body: err.message })
      } finally {
        setPending(false)
      }
    },
    [userId, toast, addEvent],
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

  const source = {
    'ml-scorer': { color: TONE_FILL.good, text: 'Personalised live by AI' },
    'als-fallback': { color: TONE_FILL.warn, text: 'Live re-ranking offline, showing saved picks' },
    unavailable: { color: TONE_FILL.bad, text: 'Recommendations unavailable' },
  }[upNext?.source]

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div className="max-w-2xl">
          <h1 className="font-display text-3xl font-semibold text-white sm:text-4xl">One fan’s screen</h1>
          <p className="mt-2 text-[15px] leading-relaxed text-dim">
            This is what a fan watching the final sees. StreamPulse watches their stream live and steps in before buffering makes them quit. Break a server in
            the{' '}
            <Link to="/noc" className="text-fg underline underline-offset-2 hover:text-ok">
              control room
            </Link>{' '}
            and watch this screen react.
          </p>
        </div>
        <div className="flex flex-col items-end gap-1">
          <ConnectionBadge status={wsStatus} />
          <span className="num text-xs text-faint" title="Change with ?session= and ?user= in the address bar">
            Session {sessionId}, user {userId}
          </span>
        </div>
      </div>

      <div className="grid gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <Player session={session} at={sessionAt} notice={notice} />
        </div>
        <Insight session={session} at={sessionAt} />
      </div>

      <div className="grid gap-4 xl:grid-cols-3">
        <Panel
          className="xl:col-span-2"
          title="Picked for you"
          subtitle="Like, save or search, and the list re-ranks around what you just did."
          help="A collaborative-filtering model (ALS) builds each viewer's top 50 overnight. During the session, the ml-scorer re-ranks it using what you clicked, liked, saved or searched in the last 15 minutes. Every action is sent to Kafka as an engagement_event."
          at={upNextAt}
          staleAfter={60}
        >
          <div className="mb-4 flex flex-wrap items-center justify-between gap-3">
              <form onSubmit={onSearch} className="flex items-center gap-1.5" role="search">
                <input
                  value={query}
                  onChange={(e) => setQuery(e.target.value)}
                  placeholder="Search titles or genres"
                  aria-label="Search titles or genres"
                  className="w-56 rounded-full border border-line-strong bg-raised px-3.5 py-1.5 text-xs text-fg placeholder:text-faint"
                />
                <Button type="submit" tone="primary" disabled={!q || pending}>
                  Search
                </Button>
              </form>
              {source && <Chip color={source.color}>{source.text}</Chip>}
          </div>
          {visible.length ? (
            <ol className="flex snap-x gap-3 overflow-x-auto pb-2 scrollbar-thin">
              {visible.map((item) => (
                <RecCard
                  key={item.content_id}
                  item={item}
                  rank={items.indexOf(item) + 1}
                  onEngage={onEngage}
                  pending={pending}
                  done={engaged[item.content_id] || {}}
                />
              ))}
            </ol>
          ) : (
            <Empty>
              {items.length
                ? `No titles match “${query}”. Press Search to tell the recommender what you were looking for.`
                : upNext
                  ? `No recommendations for ${userId} yet${upNext.error ? ` (${upNext.error})` : ''}. Load the ALS lists into Redis to fill this row.`
                  : 'Loading recommendations…'}
            </Empty>
          )}
        </Panel>

        <Panel title="What just happened" subtitle="Every change to this fan’s stream, and every action you take, as it happens.">
          <Timeline items={timeline} />
        </Panel>
      </div>
    </div>
  )
}
