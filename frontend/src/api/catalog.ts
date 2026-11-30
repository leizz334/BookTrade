import type { paths } from './schema'
import type { Book, BookDetail, Schema } from './types'
import { api, publicApi } from './http'

export type BookInput = Schema<'BookCreateModel'>
export type BookQuery = NonNullable<paths['/api/v1/books/']['get']['parameters']['query']>
export type Review = Schema<'ReviewModel'>
export type Tag = Schema<'TagModel'>
const path = (uid: string) => '/books/' + encodeURIComponent(uid)

export const catalog = {
  tags: async (signal?: AbortSignal) => (await publicApi.get<Tag[]>('/books/tags', { signal })).data,
  list: async (params: BookQuery, signal?: AbortSignal) =>
    (await api.get<Schema<'BookPage'>>('/books/', { params, signal })).data,
  mine: async (uid: string, page: number, signal?: AbortSignal) =>
    (await api.get<Schema<'BookPage'>>('/books/user/' + encodeURIComponent(uid), { params: { page, page_size: 12 }, signal })).data,
  detail: async (uid: string, signal?: AbortSignal) => (await api.get<BookDetail>(path(uid), { signal })).data,
  create: async (input: BookInput) => (await api.post<Book>('/books/', input)).data,
  update: async (uid: string, input: Schema<'BookUpdateModel'>) => (await api.patch<Book>(path(uid), input)).data,
  remove: async (uid: string) => { await api.delete(path(uid)) },
}

export const reviews = {
  create: async (uid: string, input: Schema<'ReviewCreateModel'>) =>
    (await api.post<Review>('/reviews/book/' + encodeURIComponent(uid), input)).data,
  update: async (uid: string, input: Schema<'ReviewUpdateModel'>) =>
    (await api.patch<Review>('/reviews/' + encodeURIComponent(uid), input)).data,
  remove: async (uid: string) => { await api.delete('/reviews/' + encodeURIComponent(uid)) },
}

export const tags = {
  list: async (signal?: AbortSignal) => (await api.get<Tag[]>('/tags/', { signal })).data,
  link: async (uid: string, names: string[]) =>
    (await api.post<BookDetail>('/tags/book/' + encodeURIComponent(uid) + '/tags', { tags: names.map((name) => ({ name })) })).data,
  create: async (name: string) => (await api.post<Tag>('/tags/', { name })).data,
  update: async (uid: string, name: string) => (await api.put<Tag>('/tags/' + encodeURIComponent(uid), { name })).data,
  remove: async (uid: string) => { await api.delete('/tags/' + encodeURIComponent(uid)) },
}
