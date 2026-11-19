export const MAX_UNITS = 2_147_483_647
export const uuidPattern = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i

export function listingReference(value: string): string {
  const clean = value.trim()
  if (uuidPattern.test(clean)) return clean
  try {
    const parsed = new URL(clean, 'http://booktrade.invalid')
    const uid = parsed.pathname.match(/^\/listings\/([^/]+)\/?$/)?.[1] ?? ''
    return uuidPattern.test(uid) ? uid : ''
  } catch { return '' }
}

export function parsePrice(value: string): number | null {
  const match = value.trim().match(/^(\d{1,8})(?:\.(\d{1,2}))?$/)
  if (!match) return null
  const cents = Number(match[1]) * 100 + Number((match[2] ?? '').padEnd(2, '0'))
  return cents >= 1 && cents <= MAX_UNITS ? cents : null
}

export function formatCents(value: number | bigint) {
  const cents = BigInt(value)
  return '¥' + new Intl.NumberFormat('zh-CN').format(cents / 100n) + '.' + String(cents % 100n).padStart(2, '0')
}

export function featuredIds() {
  const entries = String(import.meta.env.VITE_FEATURED_LISTINGS ?? '').split(',').map((value) => value.trim())
  return Array.from(new Set(entries.filter((uid) => uuidPattern.test(uid)))).slice(0, 8)
}
