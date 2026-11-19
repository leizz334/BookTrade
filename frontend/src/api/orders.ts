import { api } from './http'
import type { Schema } from './types'

export type Order = Schema<'OrderModel'>
const path = (uid: string) => '/orders/' + encodeURIComponent(uid)

export const orders = {
  mine: async (page: number, signal?: AbortSignal) =>
    (await api.get<Schema<'OrderPage'>>('/orders/me', { params: { page, page_size: 12 }, signal })).data,
  detail: async (uid: string, signal?: AbortSignal) => (await api.get<Order>(path(uid), { signal })).data,
  create: async (body: Schema<'OrderCreateModel'>, key: string) =>
    (await api.post<Order>('/orders/', body, { headers: { 'Idempotency-Key': key } })).data,
  cancel: async (uid: string) => (await api.post<Order>(path(uid) + '/cancel')).data,
}
