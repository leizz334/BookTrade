import { beforeEach, describe, expect, it, vi } from 'vitest'
import { createPinia, setActivePinia } from 'pinia'
import { AxiosError, AxiosHeaders } from 'axios'
import { createMemoryHistory } from 'vue-router'
import { describeError } from '../src/api/errors'
import { buildRouter } from '../src/router'
import { useAuth } from '../src/stores/auth'
import { api, publicApi } from '../src/api/http'
import { sessionStorageState } from '../src/lib/session'

vi.mock('../src/api/http', () => ({
  api: { get: vi.fn(), post: vi.fn() },
  publicApi: { post: vi.fn() },
}))

const first = { access_token: 'access', refresh_token: 'refresh' }
const second = { access_token: 'rotated', refresh_token: 'rotated-refresh' }

describe('session lifecycle', () => {
  beforeEach(() => {
    setActivePinia(createPinia())
    sessionStorage.clear()
    vi.resetAllMocks()
    window.scrollTo = vi.fn()
  })

  it('restores the profile and coalesces rotating refresh calls', async () => {
    sessionStorageState.write(first)
    vi.mocked(api.get).mockResolvedValue({ data: { uid: 'buyer' } })
    vi.mocked(publicApi.post).mockResolvedValue({ data: second })
    const auth = useAuth()
    await auth.restore()
    expect(auth.authenticated).toBe(true)
    expect(await Promise.all([auth.refresh(), auth.refresh(), auth.refresh()])).toEqual([true, true, true])
    expect(publicApi.post).toHaveBeenCalledTimes(1)
    expect(sessionStorageState.read()).toEqual(second)
  })

  it('clears local credentials even when remote logout fails', async () => {
    sessionStorageState.write(first)
    const auth = useAuth()
    vi.mocked(api.post).mockRejectedValue(new Error('offline'))
    await expect(auth.signOut()).rejects.toThrow('offline')
    expect(auth.tokens).toBeNull()
    expect(sessionStorageState.read()).toBeNull()
  })

  it('redirects guests before loading a protected route', async () => {
    const router = buildRouter(useAuth(), createMemoryHistory())
    await router.push('/seller')
    expect(router.currentRoute.value.name).toBe('login')
    expect(router.currentRoute.value.query.next).toBe('/seller')
  })

  it('uses Retry-After without exposing the response body', () => {
    const error = new AxiosError('large response', 'ERR_BAD_REQUEST', undefined, undefined, {
      headers: new AxiosHeaders({ 'retry-after': '19' }), data: { error_code: 'auth_rate_limited' },
      status: 429, statusText: 'Too Many Requests', config: { headers: new AxiosHeaders() },
    })
    expect(describeError(error).message).toContain('19 秒')
  })
})
