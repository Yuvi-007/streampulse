import { useEffect, useRef, useState } from 'react'
import { WS_URL } from './api'

/** Reconnecting WebSocket. Returns 'connecting' | 'live' | 'reconnecting'. */
export function useSocket(path, onMessage) {
  const [status, setStatus] = useState('connecting')
  const handler = useRef(onMessage)

  useEffect(() => {
    handler.current = onMessage
  }, [onMessage])

  useEffect(() => {
    if (!path) return undefined
    let ws
    let retryTimer
    let closed = false
    let attempt = 0

    const connect = () => {
      ws = new WebSocket(`${WS_URL}${path}`)
      ws.onopen = () => {
        attempt = 0
        setStatus('live')
      }
      ws.onmessage = (event) => {
        let msg
        try {
          msg = JSON.parse(event.data)
        } catch {
          return
        }
        handler.current?.(msg)
      }
      ws.onclose = () => {
        if (closed) return
        setStatus('reconnecting')
        retryTimer = setTimeout(connect, Math.min(1000 * 2 ** attempt++, 8000))
      }
    }

    connect()
    const keepAlive = setInterval(() => {
      if (ws?.readyState === WebSocket.OPEN) ws.send('ping')
    }, 25000)

    return () => {
      closed = true
      clearTimeout(retryTimer)
      clearInterval(keepAlive)
      if (!ws) return
      ws.onmessage = null
      ws.onclose = null
      if (ws.readyState === WebSocket.CONNECTING) {
        ws.onopen = () => ws.close() // closing mid-handshake logs a browser warning
      } else {
        ws.close()
      }
    }
  }, [path])

  return status
}
