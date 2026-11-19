import { beforeEach, describe, expect, it } from 'vitest'
import { safeNext, sessionStorageState } from '../src/lib/session'

describe('browser session policy', () => {
  beforeEach(() => window.sessionStorage.clear())

  it('rejects indirect and external return paths', () => {
    for (const value of ['//external.test', '/\\external.test', 'https://external.test', '/login?next=/orders']) {
      expect(safeNext(value)).toBe('/')
    }
    expect(safeNext('/orders/123?view=last')).toBe('/orders/123?view=last')
  })

  it('only restores well formed pairs and keeps storage tab scoped', () => {
    window.sessionStorage.setItem('booktrade.session.v1', '{bad')
    expect(sessionStorageState.read()).toBeNull()
    sessionStorageState.write({ access_token: 'access', refresh_token: 'refresh' })
    expect(sessionStorageState.read()?.refresh_token).toBe('refresh')
    sessionStorageState.write(null)
    expect(sessionStorageState.read()).toBeNull()
  })
})
