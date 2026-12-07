import { useEffect, useRef } from 'react'
import { toast } from 'sonner'
import { EventsOn } from '@shared/api'
import { useSessionStore } from '@entities/session'
import type { StreamStatus } from '@entities/session'
import type { KafkaMessage } from '@entities/message'

/**
 * Subscribes to the backend events of every stream session — messages
 * (`stream:<id>`) and connection health (`stream-status:<id>`) — for as long
 * as the session exists, whichever tab is active and whether or not the
 * stream pane is on screen (settings view, no broker selected). Wails events
 * are fire-and-forget: anything emitted while nobody listens is lost.
 *
 * Mount once, in a component that stays mounted (MainPage).
 */
export function useStreamSubscriptions() {
  const sessionIds = useSessionStore((s) => Object.keys(s.sessions).sort().join(','))
  const subs = useRef(new Map<string, () => void>())
  const pending = useRef(new Map<string, KafkaMessage[]>())
  const raf = useRef<number | null>(null)

  useEffect(() => {
    const store = useSessionStore.getState
    const wanted = new Set(sessionIds ? sessionIds.split(',') : [])

    // One animation-frame flush for all sessions keeps sort/merge cost
    // amortized under high throughput.
    const flush = () => {
      raf.current = null
      for (const [id, batch] of pending.current) {
        if (batch.length > 0) store().mergeMessages(id, batch)
      }
      pending.current.clear()
    }

    for (const id of wanted) {
      if (subs.current.has(id)) continue
      const offMsg = EventsOn(`stream:${id}`, (msg: KafkaMessage) => {
        if (store().sessions[id]?.paused) return // records already in flight when paused
        let batch = pending.current.get(id)
        if (!batch) pending.current.set(id, (batch = []))
        batch.push(msg)
        if (raf.current == null) raf.current = requestAnimationFrame(flush)
      })
      const offStatus = EventsOn(`stream-status:${id}`, (st: StreamStatus) => {
        const prev = store().sessions[id]
        store().setSessionStatus(id, st)
        if (st.state === 'error' && prev && prev.status?.state !== 'error') {
          toast.error(`Stream problem: ${prev.topic}`, {
            description: `${st.error ?? 'unknown error'} — still retrying`,
          })
        }
      })
      subs.current.set(id, () => {
        offMsg()
        offStatus()
      })
    }

    for (const [id, off] of subs.current) {
      if (!wanted.has(id)) {
        off()
        subs.current.delete(id)
        pending.current.delete(id)
      }
    }
  }, [sessionIds])

  // Unsubscribe everything on unmount.
  useEffect(
    () => () => {
      for (const off of subs.current.values()) off()
      subs.current.clear()
      if (raf.current != null) cancelAnimationFrame(raf.current)
    },
    [],
  )
}
