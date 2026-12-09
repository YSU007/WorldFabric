import { execFile } from 'node:child_process'
import { promisify } from 'node:util'
import type { CDPSession } from '@playwright/test'

const execute = promisify(execFile)

export async function browserProcessMemory(cdp: CDPSession) {
  if (!['darwin', 'linux'].includes(process.platform)) return undefined
  const { processInfo } = await cdp.send('SystemInfo.getProcessInfo')
  const processes = processInfo.filter(({ type, id }) => ['browser', 'renderer', 'GPU'].includes(type)
    && Number.isSafeInteger(id) && id > 0)
  if (processes.length === 0 || processes.length > 32) throw new Error('Missing or unbounded Chromium process list.')
  const { stdout } = await execute('ps', ['-p', processes.map(({ id }) => id).join(','), '-o', 'pid=', '-o', 'rss='],
    { timeout: 2000, maxBuffer: 16 * 1024 })
  const rss = new Map(stdout.trim().split('\n').map((line) => {
    const [pid, residentKiB] = line.trim().split(/\s+/).map(Number)
    return [pid, residentKiB * 1024] as const
  }))
  return processes.map(({ type, id }) => ({ type, pid: id, rssBytes: rss.get(id) }))
}
