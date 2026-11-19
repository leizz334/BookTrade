import type { components } from './schema'

export type Schema<K extends keyof components['schemas']> = components['schemas'][K]
export type Book = Schema<'Book'>
export type BookDetail = Schema<'BookDetailModel'>
export type Profile = Schema<'UserBooksModel'>
export type Credentials = Schema<'UserLoginModel'>
export interface TokenPair {
  access_token: string
  refresh_token: string
}

export function isTokenPair(data: unknown): data is TokenPair {
  if (!data || typeof data !== 'object') return false
  const candidate = data as Partial<TokenPair>
  return typeof candidate.access_token === 'string' && candidate.access_token.length > 0
    && typeof candidate.refresh_token === 'string' && candidate.refresh_token.length > 0
}
