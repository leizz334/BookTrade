import { api } from './http'
import type { Schema } from './types'

export type Listing = Schema<'ListingModel'>
const path = (uid: string) => '/listings/' + encodeURIComponent(uid)

export const market = {
  detail: async (uid: string, signal?: AbortSignal) => (await api.get<Listing>(path(uid), { signal })).data,
  mine: async (page: number, signal?: AbortSignal) =>
    (await api.get<Schema<'ListingPage'>>('/listings/me', { params: { page, page_size: 12 }, signal })).data,
  create: async (body: Schema<'ListingCreateModel'>) => (await api.post<Listing>('/listings/', body)).data,
  price: async (uid: string, body: Schema<'ListingPriceModel'>) => (await api.patch<Listing>(path(uid), body)).data,
  restock: async (uid: string, body: Schema<'StockRestockModel'>) =>
    (await api.post<Listing>(path(uid) + '/stock/restock', body)).data,
  adjust: async (uid: string, body: Schema<'StockAdjustmentModel'>) =>
    (await api.patch<Listing>(path(uid) + '/stock', body)).data,
  deactivate: async (uid: string) => (await api.post<Listing>(path(uid) + '/deactivate')).data,
}


export type ListingOperation = 'create' | 'price' | 'restock' | 'adjust'
