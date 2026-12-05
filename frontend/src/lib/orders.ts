import type { Schema } from '../api/types'

export const orderStatus: Record<Schema<'OrderStatus'>, string> = {
  PROCESSING: '库存确认中',
  PENDING_PAYMENT: '待支付',
  PAID: '已支付',
  CANCELLED: '已取消',
  FAILED: '下单失败',
}

const FAILURE_MESSAGES: Record<string, string> = {
  INSUFFICIENT_STOCK: '商品库存不足，未能完成预留。',
  LISTING_INACTIVE: '该商品已下架，无法下单。',
  LISTING_NOT_FOUND: '商品不存在或已失效。',
  SELF_PURCHASE: '不能购买自己发布的商品。',
  RESERVATION_CANCELLED: '库存预留已取消，请重新确认后再下单。',
}

export function orderFailureMessage(code: string | null | undefined): string {
  if (!code) return '库存预留未能完成，请返回商品页重试。'
  return FAILURE_MESSAGES[code] ?? `下单未能完成（${code}）。`
}

export const MAX_PROCESSING_POLLS = 20

export function nextProcessingPollMs(attempt: number): number {
  const safeAttempt = Math.max(0, Math.floor(attempt))
  return Math.min(5000, Math.round(1000 * 1.5 ** safeAttempt))
}

export const totalCents = (unitPrice: number, quantity: number) => BigInt(unitPrice) * BigInt(quantity)

export function countdown(expiresAt: string | null | undefined, now: number) {
  if (!expiresAt) return ''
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
