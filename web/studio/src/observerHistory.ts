export type HistoryAction = 'undo' | 'redo'
export type ConfigurationHistory<T> = { revision: string; undo: T[]; redo: T[] }

const historyLimit = 16

export function acceptedConfiguration<T>(history: ConfigurationHistory<T> | undefined, revision: string, previous: T,
  action?: HistoryAction): ConfigurationHistory<T> {
  const undo = history?.undo ?? []
  const redo = history?.redo ?? []
  if (action === 'undo') return { revision, undo: undo.slice(0, -1), redo: [...redo, previous].slice(-historyLimit) }
  if (action === 'redo') return { revision, undo: [...undo, previous].slice(-historyLimit), redo: redo.slice(0, -1) }
  return { revision, undo: [...undo, previous].slice(-historyLimit), redo: [] }
}
