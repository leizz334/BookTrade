import { beforeEach, describe, expect, it } from 'vitest'
import { countdown, orderKey, releaseOrderKey, totalCents } from '../src/lib/orders'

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

  it('keeps large integer prices exact and clamps elapsed countdowns', () => {
    expect(totalCents(2_147_483_647, 2_147_483_647)).toBe(4_611_686_014_132_420_609n)
    expect(countdown('2026-01-01T00:01:32Z', Date.parse('2026-01-01T00:00:00Z'))).toBe('01:32')
    expect(countdown('2026-01-01T00:00:00Z', Date.parse('2026-01-01T00:00:01Z'))).toBe('')
  })
})
