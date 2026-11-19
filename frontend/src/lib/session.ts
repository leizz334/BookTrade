import { isTokenPair, type TokenPair } from '../api/types'

const storageKey = 'booktrade.session.v1'

export const sessionStorageState = {
  read(): TokenPair | null {
    try {
      const raw = window.sessionStorage.getItem(storageKey)
      if (!raw) return null
      const data: unknown = JSON.parse(raw)
      return isTokenPair(data) ? data : null
    } catch { return null }
  },
  write(pair: TokenPair | null): void {
    try {
      if (pair) window.sessionStorage.setItem(storageKey, JSON.stringify(pair))
      else window.sessionStorage.removeItem(storageKey)
    } catch {
      // Private browsing or policy can disable storage. The in-memory session still works.
    }
  },
}

export function safeNext(value: unknown): string {
  if (typeof value !== 'string' || !value.startsWith('/')) return '/'
  try {
    const decoded = decodeURIComponent(value)
    if (decoded.startsWith('//') || decoded.includes('\\') || Array.from(value).some((char) => char.charCodeAt(0) < 32)) return '/'
    const path = new URL(value, 'https://booktrade.invalid').pathname
    if (/^\/(?:login|signup|logout|verify|forgot|resend|password-reset-confirm)(?:\/|$)/.test(path)) return '/'
    return value
  } catch { return '/' }
}

export function roleFromToken(token: string | undefined): 'user' | 'admin' | undefined {
  try {
    const payload = token?.split('.')[1]
    if (!payload) return undefined
    const claims = JSON.parse(atob(payload.replaceAll('-', '+').replaceAll('_', '/')))
    return claims.user?.role === 'admin' ? 'admin' : claims.user?.role === 'user' ? 'user' : undefined
  } catch { return undefined }
}
