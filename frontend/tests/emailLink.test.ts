import { describe, expect, it } from 'vitest'
import { emailPage } from '../src/lib/emailLink'

describe('browser email links', () => {
  it('opens Vue forms from emailed links and preserves the JSON API', () => {
    const path = '/api/v1/auth/verify/abc.def-123'
    expect(emailPage('GET', path, 'text/html,application/xhtml+xml')).toBe('/verify/abc.def-123')
    expect(emailPage('GET', path, 'application/json, text/plain, */*')).toBeUndefined()
    expect(emailPage('POST', '/api/v1/auth/password-reset-confirm/abc.def-123', 'text/html')).toBeUndefined()
    expect(emailPage('GET', '/api/v1/auth/password-reset-confirm/abc.def-123', 'text/html')).toBe('/password-reset-confirm/abc.def-123')
    expect(emailPage('GET', '/api/v1/auth/verify/%2f%2fexample.com', 'text/html')).toBeUndefined()
  })
})
