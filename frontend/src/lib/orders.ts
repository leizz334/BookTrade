import type { Schema } from '../api/types'

export const orderStatus: Record<Schema<'OrderStatus'>, string> = {
  PENDING_PAYMENT: '待支付',
  PAID: '已支付',
  CANCELLED: '已取消',
}

export const totalCents = (unitPrice: number, quantity: number) => BigInt(unitPrice) * BigInt(quantity)

export function countdown(expiresAt: string, now: number) {
  const seconds = Math.ceil((Date.parse(expiresAt) - now) / 1000)
  if (!(seconds > 0)) return ''
  return [Math.floor(seconds / 60), seconds % 60].map((part) => String(part).padStart(2, '0')).join(':')
}

const keyName = (buyer: string, listing: string, quantity: number) => 'booktrade.checkout:' + [buyer, listing, quantity].join(':')
const keys = new Map<string, string>()

export function orderKey(buyer: string, listing: string, quantity: number) {
  const name = keyName(buyer, listing, quantity)
  try {
    const saved = sessionStorage.getItem(name)
    if (saved) return saved
  } catch { /* Keep retries working when storage is unavailable. */ }
  const key = keys.get(name) ?? crypto.randomUUID()
  keys.set(name, key)
  try { sessionStorage.setItem(name, key) } catch { /* The in-memory key remains available. */ }
  return key
}

export function releaseOrderKey(buyer: string, listing: string, quantity: number) {
  const name = keyName(buyer, listing, quantity)
  keys.delete(name)
  try { sessionStorage.removeItem(name) } catch { /* Storage can be unavailable. */ }
}
