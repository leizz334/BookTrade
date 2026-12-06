import { describe, expect, it } from 'vitest'
import type { Activity } from '../src/api/discovery'
import { saleState, saleTiming, savings } from '../src/lib/flashDisplay'
import { confirmed, isTerminal } from '../src/lib/flash'
const now = Date.parse('2026-11-30T12:00:00Z')
const activity = {
  status: 'ACTIVE', admission_mode: 'REDIS', available: 2, quota: 2,
  starts_at: '2026-11-30T11:00:00Z', ends_at: '2026-11-30T13:00:00Z',
  price_cents: 500, listing: { status: 'ACTIVE', price_cents: 1000 },
} as Activity

describe('flash display uses server time and authoritative lifecycle', () => {
  it.each([
    [{}, '抢购中', true],
    [{ status: 'READY' }, '待开放', false],
    [{ status: 'PAUSED' }, '活动暂停', false],
    [{ status: 'CLOSING' }, '结束处理中', false],
    [{ status: 'CLOSED' }, '已结束', false],
    [{ available: 0 }, '已售罄', false],
    [{ starts_at: '2026-11-30T12:00:01Z' }, '即将开始', false],
    [{ ends_at: '2026-11-30T12:00:00Z' }, '已结束', false],
    [{ admission_mode: 'PG_TEST' }, '待开放', false],
    [{ listing: { status: 'INACTIVE', price_cents: 1000 } }, '商品已下架', false],
  ])('maps %j accurately', (change, label, open) => {
    expect(saleState({ ...activity, ...change } as Activity, now)).toEqual({ label, open })
  })
  it('counts down across the exact boundary and displays real price savings', () => {
    const future = { ...activity, starts_at: '2026-11-30T12:00:01Z' }
    expect(saleTiming(future, now)).toBe('距离开始 00:01')
    expect(saleState(future, now + 1000).open).toBe(true)
    expect(saleTiming(activity, now)).toBe('距离结束 01:00:00')
    expect(saleTiming({ ...activity, ends_at: '2026-12-02T13:00:00Z' }, now)).toBe('距离结束 2天 01:00:00')
    expect(savings(activity)).toBe('优惠 50%')
    expect(savings({ ...activity, price_cents: 1000 })).toBe('活动专享价')
  })
  it('never treats queue acceptance, preparing, processing, or an unlinked success as a real order', () => {
    expect(confirmed({ request_id: 'a', status: 'PREPARING', order_uid: 'a' })).toBe(false)
    expect(confirmed({ request_id: 'a', status: 'QUEUED', order_uid: 'a' })).toBe(false)
    expect(confirmed({ request_id: 'a', status: 'PROCESSING', order_uid: 'a' })).toBe(false)
    expect(confirmed({ request_id: 'a', status: 'SUCCEEDED', order_uid: null })).toBe(false)
    expect(confirmed({ request_id: 'a', status: 'SUCCEEDED', order_uid: 'a' })).toBe(true)
    expect(isTerminal({ request_id: 'a', status: 'PREPARING' })).toBe(false)
    expect(isTerminal({ request_id: 'a', status: 'QUEUED' })).toBe(false)
    expect(isTerminal({ request_id: 'a', status: 'PROCESSING' })).toBe(false)
    expect(isTerminal({ request_id: 'a', status: 'FAILED', failure_code: 'buyer_limit' })).toBe(true)
    expect(isTerminal({ request_id: 'a', status: 'SUCCEEDED', order_uid: 'a' })).toBe(true)
  })
})
