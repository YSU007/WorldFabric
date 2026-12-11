import { describe, expect, it, vi } from 'vitest'
import { z } from 'zod'
import { actions } from '../actions'
import { APIError, request } from '../protocol'
import { actionLabel, matchingActions } from './actions'
import { errorMessageKey } from './StudioError'
import { countMessage, defaultLocale, elapsedTime, messages, translate } from './index'

describe('Studio language resources', () => {
  it('pairs English and Chinese messages and keeps interpolation variables aligned', () => {
    const variables = (text: string) => [...text.matchAll(/\{([a-zA-Z][a-zA-Z\d]*)\}/g)].map(([, name]) => name).sort()
    for (const [key, [english, chinese]] of Object.entries(messages)) {
      expect(english.trim(), key).not.toBe('')
      expect(chinese, key).toMatch(/\p{Script=Han}/u)
      expect(variables(chinese), key).toEqual(variables(english))
    }
  })

  it('handles locale fallback, counts and duration formatting', () => {
    expect(defaultLocale(['fr-FR', 'zh-TW'])).toBe('zh-CN')
    expect(defaultLocale(['ja-JP'])).toBe('en-US')
    expect(defaultLocale(['en-GB', 'zh-CN'])).toBe('en-US')
    expect(countMessage('en-US', 'home.players', 1)).toBe('1 player')
    expect(countMessage('en-US', 'home.players', 2000)).toBe('2,000 players')
    expect(countMessage('zh-CN', 'home.players', 2000)).toBe('2,000 位玩家')
    expect(elapsedTime('en-US', 3600_000)).toBe('1 hr')
    expect(elapsedTime('zh-CN', 3600_000)).toBe('1小时')
    expect(translate('zh-CN', 'inspector.entityName', { id: '18446744073709551615' })).toBe('实体 #18446744073709551615')
  })

  it('maps known error codes and keeps diagnostics on the original error', () => {
    const original = new APIError('budget_exceeded', 'Worker node-1 · trace 012abc')
    expect(errorMessageKey(original)).toBe('errors.budget')
    expect(original.message).toBe('Worker node-1 · trace 012abc')
    expect(errorMessageKey(new APIError('new_runtime_code', 'Raw detail'))).toBe('common.unknownError')
  })

  it('retains correlation and trace identifiers supplied with a failed response', async () => {
    const response = new Response(JSON.stringify({ code: 'conflict', message: 'original conflict', traceId: 'trace-value' }), {
      status: 409, headers: { 'X-Correlation-ID': 'correlation-value' },
    })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response))
    try {
      await expect(request('/example', z.unknown())).rejects.toMatchObject({
        code: 'conflict', message: 'original conflict', context: { correlationId: 'correlation-value', traceId: 'trace-value' },
      })
    } finally {
      vi.unstubAllGlobals()
    }
  })

  it('localizes each registered action while allowing both languages in search', () => {
    for (const [id, action] of actions) {
      expect(actionLabel('en-US', id)).toBe(action.label)
      expect(actionLabel('zh-CN', id)).toMatch(/\p{Script=Han}/u)
    }
    for (const query of ['AOI', 'Observer', '观察者', '兴趣区域']) {
      expect(matchingActions(query, 'zh-CN').map(([id]) => id)).toContain('observation.playerAOI')
      expect(matchingActions(query, 'en-US').map(([id]) => id)).toContain('observation.playerAOI')
    }
  })
})
