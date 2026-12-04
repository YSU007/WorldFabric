import type { Page, WebSocket } from '@playwright/test'

export function nextSnapshot(page: Page, connection: string, previousInstance?: string) {
  return new Promise<{ url: URL; snapshot: ReturnType<typeof JSON.parse> }>((resolve, reject) => {
    const subscriptions = new Set<() => void>()
    const timer = setTimeout(() => {
      dispose()
      reject(new Error('No live snapshot for ' + connection))
    }, 12_000)

    function dispose() {
      clearTimeout(timer)
      page.off('websocket', opened)
      for (const unsubscribe of subscriptions) unsubscribe()
    }

    function opened(socket: WebSocket) {
      const url = new URL(socket.url())
      const instance = url.searchParams.get('instance')
      if (url.pathname !== '/studio/v1/stream' || url.searchParams.get('connection') !== connection ||
          !instance || instance === previousInstance) return
      function unsubscribe() {
        socket.off('framereceived', received)
        socket.off('close', unsubscribe)
        subscriptions.delete(unsubscribe)
      }
      function received({ payload }: { payload: string | Buffer }) {
        if (typeof payload !== 'string') return
        const frame = JSON.parse(payload)
        if (frame.type !== 'snapshot' || frame.snapshot?.instanceId !== instance) return
        dispose()
        resolve({ url, snapshot: frame.snapshot })
      }
      subscriptions.add(unsubscribe)
      socket.on('framereceived', received)
      socket.once('close', unsubscribe)
    }

    page.on('websocket', opened)
  })
}
