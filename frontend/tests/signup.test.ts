import { AxiosError, AxiosHeaders } from 'axios'
import { flushPromises, mount } from '@vue/test-utils'
import { createPinia } from 'pinia'
import PrimeVue from 'primevue/config'
import ToastService from 'primevue/toastservice'
import { createMemoryHistory, createRouter } from 'vue-router'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import AuthView from '../src/views/AuthView.vue'
import { accounts } from '../src/api/accounts'

vi.mock('../src/api/accounts', () => ({ accounts: { signUp: vi.fn() } }))

async function form(username = ' reader ') {
  const router = createRouter({
    history: createMemoryHistory(),
    routes: [
      { path: '/signup', name: 'signup', component: AuthView },
      ...['/', '/login', '/resend'].map((path) => ({ path, component: { template: '<div />' } })),
    ],
  })
  await router.push('/signup')
  const wrapper = mount(AuthView, { global: { plugins: [router, createPinia(), PrimeVue, ToastService] } })
  const inputs = wrapper.findAll('input')
  for (const [index, value] of [' Jane ', ' Tan ', username, 'reader@example.com', 'VerySafePassword123'].entries()) {
    await inputs[index]!.setValue(value)
  }
  return wrapper
}

const failure = (status?: number, data: unknown = {}, headers = new AxiosHeaders()) => new AxiosError(
  'untrusted payload', 'test error', undefined, undefined,
  status ? { status, data, statusText: '', headers, config: { headers: new AxiosHeaders() } } : undefined,
)

describe('registration feedback', () => {
  beforeEach(() => vi.resetAllMocks())

  it('reports username validation inline with no request and associates the error with its field', async () => {
    const wrapper = await form('读者')
    const signup = wrapper.get('form')
    expect(signup.attributes()).toHaveProperty('novalidate')
    await signup.trigger('submit')
    expect(accounts.signUp).not.toHaveBeenCalled()
    expect(wrapper.get('[role="alert"]').text()).toContain('用户名')
    expect(wrapper.get('#signup-username').attributes('aria-invalid')).toBe('true')
  })

  it('normalizes the input, sends once while busy, and offers resend after creation', async () => {
    let resolve!: () => void
    vi.mocked(accounts.signUp).mockReturnValue(new Promise<void>((done) => { resolve = done }))
    const wrapper = await form()
    const signup = wrapper.get('form')
    await signup.trigger('submit')
    await signup.trigger('submit')
    expect(accounts.signUp).toHaveBeenCalledExactlyOnceWith({
      first_name: 'Jane', last_name: 'Tan', username: 'reader', email: 'reader@example.com', password: 'VerySafePassword123',
    })
    expect(signup.get('button[type="submit"]').attributes()).toHaveProperty('disabled')
    resolve()
    await flushPromises()
    expect(wrapper.get('[role="status"]').text()).toContain('账号已创建')
    expect(wrapper.get('a[href="/resend"]').text()).toContain('重发验证')
  })

  it.each([
    [400, {}, {}, '请检查注册资料'],
    [422, { detail: [{ loc: ['body', 'email'], input: 'sensitive value' }] }, {}, '请检查邮箱'],
    [409, { error_code: 'user_exists' }, {}, '已经注册'],
    [429, {}, { 'retry-after': '13' }, '13 秒'],
    [503, { error_code: 'verification_unavailable' }, {}, '重发验证邮件'],
    [undefined, {}, {}, '连接失败'],
  ])('presents safe feedback for HTTP %s and keeps inputs available for retry', async (status, data, headers, message) => {
    vi.mocked(accounts.signUp).mockRejectedValueOnce(failure(status, data, new AxiosHeaders(headers)))
    const wrapper = await form()
    await wrapper.get('form').trigger('submit')
    await flushPromises()
    expect(wrapper.get('[role="alert"]').text()).toContain(message)
    expect(wrapper.text()).not.toContain('sensitive value')
    expect(wrapper.get('button[type="submit"]').attributes()).not.toHaveProperty('disabled')
  })
})
