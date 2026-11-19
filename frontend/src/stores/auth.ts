import { computed, ref, shallowRef } from 'vue'
import { defineStore } from 'pinia'
import { api, publicApi } from '../api/http'
import { describeError } from '../api/errors'
import { isTokenPair, type Credentials, type Profile, type TokenPair } from '../api/types'
import { roleFromToken, sessionStorageState } from '../lib/session'

export const useAuth = defineStore('auth', () => {
  const tokens = shallowRef<TokenPair | null>(sessionStorageState.read())
  const profile = shallowRef<Profile | null>(null)
  const epoch = ref(0)
  const role = computed(() => roleFromToken(tokens.value?.access_token))
  const authenticated = computed(() => !!tokens.value && !!profile.value)
  let restoration: Promise<void> | undefined
  let rotating: { epoch: number; task: Promise<boolean> } | undefined

  function store(pair: TokenPair | null) {
    tokens.value = pair
    sessionStorageState.write(pair)
  }

  function clear() {
    epoch.value++
    profile.value = null
    store(null)
  }

  async function loadProfile() {
    const started = epoch.value
    const { data } = await api.get<Profile>('/auth/me')
    if (started === epoch.value) profile.value = data
  }

  function restore() {
    restoration ??= (async () => {
      if (!tokens.value) return
      try {
        await loadProfile()
      } catch (error) {
        const { status } = describeError(error)
        if (status === 401 || status === 403) clear()
      }
    })()
    return restoration
  }

  function refresh(): Promise<boolean> {
    const refreshToken = tokens.value?.refresh_token
    if (!refreshToken) return Promise.resolve(false)
    if (rotating?.epoch === epoch.value) return rotating.task
    const started = epoch.value
    const task = (async () => {
      try {
        const { data } = await publicApi.post<unknown>('/auth/refresh_token', null, {
          headers: { Authorization: 'Bearer ' + refreshToken },
        })
        if (started !== epoch.value) return false
        if (!isTokenPair(data)) throw new Error('Invalid token response')
        store(data)
        return true
      } catch {
        if (started === epoch.value) clear()
        return false
      } finally {
        if (rotating?.epoch === started) rotating = undefined
      }
    })()
    rotating = { epoch: started, task }
    return task
  }

  async function signIn(credentials: Credentials) {
    const { data } = await publicApi.post<unknown>('/auth/login', credentials)
    if (!isTokenPair(data)) throw new Error('Invalid token response')
    clear()
    store(data)
    try {
      await loadProfile()
    } catch (error) {
      clear()
      throw error
    }
  }

  async function signOut() {
    try {
      if (tokens.value) await api.post('/auth/logout')
    } finally {
      clear()
    }
  }

  return { tokens, profile, epoch, role, authenticated, restore, refresh, signIn, signOut, clear, loadProfile }
})
