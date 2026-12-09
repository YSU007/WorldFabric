type TimerExtension = { TIME_ELAPSED_EXT: number; GPU_DISJOINT_EXT: number }

const pendingLimit = 8

// Poll completed WebGL2 elapsed-time queries without waiting for the GPU.
export class GPUTiming {
  private pending: WebGLQuery[] = []
  private active: WebGLQuery | null = null

  static start(context: WebGL2RenderingContext | null, onDuration: (ms: number) => void, onDisjoint: () => void) {
    const timer = context?.getExtension('EXT_disjoint_timer_query_webgl2') as TimerExtension | null | undefined
    if (context && timer) return new GPUTiming(context, timer, onDuration, onDisjoint)
  }

  private constructor(
    readonly context: WebGL2RenderingContext,
    private readonly timer: TimerExtension,
    private readonly onDuration: (ms: number) => void,
    private readonly onDisjoint: () => void,
  ) {}

  begin() {
    this.collect()
    if (this.active || this.pending.length >= pendingLimit || this.context.isContextLost() ||
        this.context.getQuery(this.timer.TIME_ELAPSED_EXT, this.context.CURRENT_QUERY)) return
    const query = this.context.createQuery()
    if (!query) return
    this.context.beginQuery(this.timer.TIME_ELAPSED_EXT, query)
    this.active = query
  }

  end() {
    if (!this.active) return
    if (!this.context.isContextLost()) this.context.endQuery(this.timer.TIME_ELAPSED_EXT)
    this.pending.push(this.active)
    this.active = null
  }

  finish() {
    this.end()
    this.collect()
    this.discardPending()
  }

  private collect() {
    const gl = this.context
    if (gl.isContextLost() || gl.getParameter(this.timer.GPU_DISJOINT_EXT)) {
      this.discardPending()
      this.onDisjoint()
      return
    }
    while (this.pending.length) {
      const query = this.pending[0]
      if (!gl.getQueryParameter(query, gl.QUERY_RESULT_AVAILABLE)) return
      const ns = gl.getQueryParameter(query, gl.QUERY_RESULT) as number
      if (Number.isFinite(ns) && ns > 0) this.onDuration(ns / 1e6)
      gl.deleteQuery(query)
      this.pending.shift()
    }
  }

  private discardPending() {
    for (const query of this.pending) this.context.deleteQuery(query)
    this.pending.length = 0
  }
}
