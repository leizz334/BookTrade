import { describe, expect, it } from 'vitest'
import { formatCents, listingReference, parsePrice } from '../src/lib/market'
describe('seller inputs', () => {
  it('converts decimal text to integer cents without rounding', () => {
    expect(parsePrice('0.29')).toBe(29)
    expect(parsePrice(' 19.9 ')).toBe(1990)
    expect(parsePrice('21474836.47')).toBe(2147483647)
    for (const input of ['0', '19.999', '21474836.48', '-1', '1e2']) expect(parsePrice(input)).toBeNull()
    expect(formatCents(1234)).toBe('¥12.34')
  })
  it('only extracts a listing identifier from share links', () => {
    const uid = '11111111-1111-1111-1111-111111111111'
    expect(listingReference(uid)).toBe(uid)
    expect(listingReference('https://example.test/listings/' + uid + '?copy=true')).toBe(uid)
    expect(listingReference('https://example.test/other/' + uid)).toBe('')
  })
})
