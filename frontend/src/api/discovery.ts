import { api, publicApi } from './http'
import type { Schema } from './types'

export type Activity = Schema<'FlashActivityPublicView'>
export type FlashResult = Schema<'FlashResult'>
export type FlashBody = Schema<'FlashPurchase'>
export type RankWindow = Schema<'PopularBooks'>['window']
const activityPath = (uid: string) => '/flash-sales/' + encodeURIComponent(uid)
const favoritePath = (uid: string) => '/favorites/' + encodeURIComponent(uid)

export const discovery = {
  popular: async (window: RankWindow, signal?: AbortSignal) =>
    (await publicApi.get<Schema<'PopularBooks'>>('/books/popular', { params: { window }, signal })).data,
  favorites: async (page: number, signal?: AbortSignal) =>
    (await api.get<Schema<'FavoritePage'>>('/favorites/', { params: { page, page_size: 12 }, signal })).data,
  add: (uid: string) => api.put(favoritePath(uid)),
  remove: (uid: string) => api.delete(favoritePath(uid)),
}

export const sales = {
  features: async (signal?: AbortSignal) =>
    (await publicApi.get<Schema<'FlashCapabilities'>>('/flash-sales/capabilities', { signal })).data,
  list: async (page: number, signal?: AbortSignal) =>
    (await publicApi.get<Schema<'FlashActivityPage'>>('/flash-sales/', { params: { page, page_size: 12 }, signal })).data,
  detail: async (uid: string, signal?: AbortSignal) =>
    (await publicApi.get<Activity>(activityPath(uid), { signal })).data,
  buy: async (uid: string, key: string, generation: number, body: FlashBody, signal?: AbortSignal) => {
    const reply = await api.post<FlashResult>(activityPath(uid) + '/purchase', body, {
      signal, headers: { 'Idempotency-Key': key, 'X-Flash-Generation': String(generation) },
      validateStatus: (code) => [200, 202, 409, 503].includes(code),
    })
    if (!reply.data?.request_id || !reply.data.status) throw new Error('没有收到可核实的抢购结果，请保留并重试原请求。')
    const pendingStatus = reply.data.status === 'PROCESSING' ? 'PROCESSING' as const : 'QUEUED' as const
    return { ...reply.data, ...(reply.status === 202 ? { status: pendingStatus, order_uid: null } : {}) }
  },
  result: async (request: string, signal?: AbortSignal) =>
    (await api.get<FlashResult>('/flash-sales/requests/' + encodeURIComponent(request), { signal })).data,
  pay: async (order: string) =>
    (await api.post<Schema<'PaymentReceipt'>>('/flash-sales/orders/' + encodeURIComponent(order) + '/simulate-payment')).data,
}
