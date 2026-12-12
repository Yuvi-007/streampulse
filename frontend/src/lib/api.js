const env = import.meta.env

// Hosts/ports come from .env (VITE_API_URL / VITE_WS_URL). When they are not baked into the
// build (Docker image), use the same origin: nginx proxies /api and /ws to the backend.
const sameOriginWs = `${window.location.protocol === 'https:' ? 'wss' : 'ws'}://${window.location.host}`

export const API_URL = (env.VITE_API_URL || '').replace(/\/$/, '')
export const WS_URL = (env.VITE_WS_URL || sameOriginWs).replace(/\/$/, '')
export const DEMO_SESSION_ID = env.DEMO_SESSION_ID || 'S-DEMO-001'
export const DEMO_USER_ID = env.DEMO_USER_ID || 'U-00001'

export class ApiError extends Error {
  constructor(message, status) {
    super(message)
    this.status = status
  }
}

export async function api(path, { method = 'GET', body, signal } = {}) {
  const res = await fetch(`${API_URL}${path}`, {
    method,
    signal,
    headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
  })
  const text = await res.text()
  let data = null
  try {
    data = text ? JSON.parse(text) : null
  } catch {
    data = text
  }
  if (!res.ok) {
    const detail = data?.detail
    const msg = typeof detail === 'string' ? detail : detail ? JSON.stringify(detail) : `HTTP ${res.status}`
    throw new ApiError(msg, res.status)
  }
  return data
}
