import { beforeEach, describe, expect, it } from 'vitest'
import {
  countdown,
  MAX_PROCESSING_POLLS,
  nextProcessingPollMs,
  orderFailureMessage,
  orderKey,
  orderStatus,
  releaseOrderKey,
  totalCents,
} from '../src/lib/orders'

describe('checkout', () => {
  beforeEach(() => {
    sessionStorage.clear()
    releaseOrderKey('buyer', 'listing', 2)
  })

  it('preserves an idempotency key for the same buyer, listing and quantity after retry', () => {
    const key = orderKey('buyer', 'listing', 2)
    expect(orderKey('buyer', 'listing', 2)).toBe(key)
    expect(orderKey('other', 'listing', 2)).not.toBe(key)
    expect(orderKey('buyer', 'listing', 3)).not.toBe(key)
    releaseOrderKey('buyer', 'listing', 2)
    expect(orderKey('buyer', 'listing', 2)).not.toBe(key)
  })

  it('keeps large integer prices exact and clamps elapsed or nullable countdowns', () => {
    expect(totalCents(2_147_483_647, 2_147_483_647)).toBe(4_611_686_014_132_420_609n)
    expect(countdown('2026-01-01T00:01:32Z', Date.parse('2026-01-01T00:00:00Z'))).toBe('01:32')
    expect(countdown('2026-01-01T00:00:00Z', Date.parse('2026-01-01T00:00:01Z'))).toBe('')
    expect(countdown(null, Date.parse('2026-01-01T00:00:00Z'))).toBe('')
    expect(countdown(undefined, Date.parse('2026-01-01T00:00:00Z'))).toBe('')
  })

  it('supports 202 PROCESSING & FAILED Saga status labels, failure explanations and bounded backoff', () => {
    expect(orderStatus.PROCESSING).toBe('库存确认中')
    expect(orderStatus.FAILED).toBe('下单失败')
    expect(orderFailureMessage('INSUFFICIENT_STOCK')).toContain('库存不足')
    expect(orderFailureMessage('LISTING_INACTIVE')).toContain('下架')
    expect(orderFailureMessage('UNKNOWN_CODE')).toContain('UNKNOWN_CODE')
    expect(orderFailureMessage(null)).toContain('重试')

    expect(MAX_PROCESSING_POLLS).toBe(20)
    expect(nextProcessingPollMs(0)).toBe(1000)
    expect(nextProcessingPollMs(1)).toBe(1500)
    expect(nextProcessingPollMs(2)).toBe(2250)
    expect(nextProcessingPollMs(10)).toBe(5000)
  })
})
