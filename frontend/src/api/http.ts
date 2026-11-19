import axios, { AxiosError } from 'axios'

declare module 'axios' {
  interface AxiosRequestConfig {
    sessionEpoch?: number
    sentAccess?: string
    retried?: boolean
  }
}

const options = { baseURL: '/api/v1', timeout: 12_000, headers: { Accept: 'application/json' } }
export const publicApi = axios.create(options)
export const api = axios.create(options)

interface SessionHooks {
  access: () => string | undefined
  epoch: () => number
  refresh: () => Promise<boolean>
}

export function installSession(hooks: SessionHooks) {
  api.interceptors.request.use((request) => {
    request.sessionEpoch = hooks.epoch()
    request.sentAccess = hooks.access()
    if (request.sentAccess) request.headers.set('Authorization', 'Bearer ' + request.sentAccess)
    else request.headers.delete('Authorization')
    return request
  })
  api.interceptors.response.use(undefined, async (error: AxiosError) => {
    const request = error.config
    if (error.response?.status !== 401 || !request?.sentAccess || request.retried
      || request.sessionEpoch !== hooks.epoch()) throw error
    const epoch = hooks.epoch()
    request.retried = true
    if (request.sentAccess === hooks.access() && !await hooks.refresh()) throw error
    if (epoch !== hooks.epoch() || !hooks.access()) throw error
    return api.request(request)
  })
}
