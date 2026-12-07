import { EventsOn } from '@shared/api'
import { useSearchStore } from '@entities/search'
import type { SearchMatch, SearchProgress } from '@entities/search'

/**
 * Search event subscriptions, keyed by session ID.
 *
 * They are made before StartSearch is called (the frontend chooses the
 * session ID), because a scan of a small topic can finish — and emit its
 * matches and final progress — before a component mounted afterwards would
 * subscribe. They live outside any component so results keep arriving while
 * the search tab is not the active one, and are dropped automatically when
 * the session is removed from the store.
 */
const subscriptions = new Map<string, () => void>()

export function subscribeSearch(sessionId: string) {
  if (subscriptions.has(sessionId)) return
  const offMatch = EventsOn(`search:match:${sessionId}`, (m: SearchMatch) =>
    useSearchStore.getState().appendMatch(sessionId, m),
  )
  const offProgress = EventsOn(`search:progress:${sessionId}`, (p: SearchProgress) =>
    useSearchStore.getState().updateProgress(sessionId, p),
  )
  subscriptions.set(sessionId, () => {
    offMatch()
    offProgress()
  })
}

export function unsubscribeSearch(sessionId: string) {
  subscriptions.get(sessionId)?.()
  subscriptions.delete(sessionId)
}

useSearchStore.subscribe((state) => {
  for (const id of [...subscriptions.keys()]) {
    if (!state.sessions[id]) unsubscribeSearch(id)
  }
})

/** RFC 4122 v4 UUID; crypto.randomUUID needs a secure context, which the webview may not be. */
export function newSessionId(): string {
  if (typeof crypto.randomUUID === 'function') {
    try {
      return crypto.randomUUID()
    } catch {
      // fall through
    }
  }
  const b = crypto.getRandomValues(new Uint8Array(16))
  b[6] = (b[6] & 0x0f) | 0x40
  b[8] = (b[8] & 0x3f) | 0x80
  const h = Array.from(b, (x) => x.toString(16).padStart(2, '0')).join('')
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`
}
