import { getLocale, translate } from './i18n'
import { useEffect, useRef, useState } from 'react'
import { gameDirections, type GameDirection } from './actions'
import { isStudioModalOpen, useActionGroup } from './interaction'
import { request, resultSchema, type Scenario, type Vec } from './protocol'
import { useWorld } from './store'

const renewAfter = 200
const changeInterval = 60
const center = { X: 0, Y: 0 }
type Session = {
  instance: string
  player?: string
  token?: string
  sequence: number
  held: Set<GameDirection>
  timer?: ReturnType<typeof setTimeout>
  lastSent: number
  sending: boolean
  leaving: boolean
}

function movement(held: Set<GameDirection>): Vec {
  let X = 0, Y = 0
  for (const direction of held) {
    X += gameDirections[direction][0]
    Y += gameDirections[direction][1]
  }
  return { X, Y }
}

function keyboardCommand(session: Session, action: 'keyboard-enter' | 'keyboard-move' | 'keyboard-leave', vector: Vec, inputSequence = 0) {
  const endpoint = session.player ? '/live-world/' + encodeURIComponent(session.instance) + '/command' : '/command'
  return request(endpoint, resultSchema, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    signal: AbortSignal.timeout(550),
    body: JSON.stringify({ instanceId: session.instance, id: crypto.randomUUID(), action, vector, inputSequence, inputLease: session.token, target: session.player }),
  })
}

export function usePlayerControl(mode: string, scenario: Scenario | undefined, busy: boolean, live?: { session: string; player?: string }) {
  const current = useRef<Session | null>(null)
  const [transition, setTransition] = useState<'entering' | 'leaving' | null>(null)
  const [error, setError] = useState('')
  const active = useWorld((state) => state.playerControl)
  const editing = useWorld((state) => Boolean(state.observerDraft || state.playerAOIDraft))
  const supported = mode === 'sandbox' && Boolean(live?.player || scenario?.commands.includes('keyboard-enter'))
  const instance = supported ? live?.session ?? scenario?.instanceId : undefined
  const canEnter = Boolean(instance && !editing && !active && !transition && !busy)
  const canvas = () => document.querySelector<HTMLCanvasElement>('canvas[data-studio-map]')

  function release(session: Session) {
    if (session.sending) return
    if (!session.token) {
      setTransition(null)
      return
    }
    const command = keyboardCommand(session, 'keyboard-leave', center)
    session.token = undefined
    // The server expires the lease if the connection cannot deliver a release.
    void command.catch(() => undefined).finally(() => setTransition(null))
  }

  function close(session: Session) {
    if (session.leaving) return
    session.leaving = true
    clearTimeout(session.timer)
    session.held.clear()
    if (current.current === session) {
      current.current = null
      setTransition('leaving')
      useWorld.setState({ playerControl: false })
    }
    release(session)
  }

  function schedule(session: Session, delay: number) {
    clearTimeout(session.timer)
    session.timer = setTimeout(() => void sendMovement(session), delay)
  }

  async function sendMovement(session: Session) {
    if (session.leaving || session.sending || !session.token) return
    const sent = movement(session.held)
    session.sending = true
    session.lastSent = performance.now()
    try {
      const reply = await keyboardCommand(session, 'keyboard-move', sent, ++session.sequence)
      if (!reply.accepted) throw new Error(reply.message ?? 'The Runtime rejected keyboard movement.')
    } catch (failure) {
      if (!session.leaving) {
        setError(failure instanceof Error ? failure.message : 'Player Control connection lost.')
        close(session)
      }
    } finally {
      session.sending = false
      if (session.leaving) {
        release(session)
      } else {
        const next = movement(session.held)
        const interval = next.X === sent.X && next.Y === sent.Y ? renewAfter : changeInterval
        schedule(session, Math.max(0, session.lastSent + interval - performance.now()))
      }
    }
  }

  async function enter() {
    if (!canEnter || !instance || current.current) return
    if (!canvas()) {
      setError('Wait for the world map to load before entering Player Control.')
      return
    }
    setTransition('entering')
    setError('')
    const session: Session = { instance, player: live?.player, held: new Set(), lastSent: 0, sequence: 0, sending: true, leaving: false }
    current.current = session
    try {
      const result = await keyboardCommand(session, 'keyboard-enter', center)
      if (!result.accepted || !result.inputLease) throw new Error(result.message ?? 'The Runtime did not grant Player Control.')
      session.token = result.inputLease
      if (session.leaving) return
      const map = canvas()
      if (!map || document.hidden || !document.hasFocus() || isStudioModalOpen(document) || useWorld.getState().observerDraft || useWorld.getState().playerAOIDraft) {
        close(session)
        return
      }
      map.focus()
      useWorld.setState({ playerControl: true, follow: false })
      schedule(session, renewAfter)
    } catch (failure) {
      if (!session.leaving) {
        setError(failure instanceof Error ? failure.message : 'Could not enter Player Control.')
        close(session)
      }
    } finally {
      session.sending = false
      if (session.leaving) release(session)
      else setTransition(null)
    }
  }

  useEffect(() => {
    if (editing && current.current) close(current.current)
  }, [editing])
  useEffect(() => () => {
    if (current.current) close(current.current)
  }, [instance, live?.player])

  useActionGroup({
    focused: (element) => active && canvas() === element,
    handlers: {
      'game.control.enter': { unavailable: () => canEnter ? undefined : translate(getLocale(), 'availability.gameEnter'), run: () => void enter() },
      'game.control.exit': { unavailable: () => current.current ? undefined : translate(getLocale(), 'availability.gameExit'),
        run: () => { if (current.current) close(current.current) } },
      ...Object.fromEntries((Object.keys(gameDirections) as GameDirection[]).map((id) => [id, {
        run: () => undefined,
        hold(pressed: boolean) {
          const session = current.current
          if (!session?.token || session.leaving) return
          if (pressed) session.held.add(id)
          else session.held.delete(id)
          schedule(session, Math.max(0, session.lastSent + changeInterval - performance.now()))
        },
      }])),
    },
  })
  return { canEnter, active, error }
}
