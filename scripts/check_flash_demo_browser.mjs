// Real Chromium + real demo API. No Mock payloads, resets, credentials or tokens in evidence.
// Newly created acceptance orders remain as paid/cancelled records; original data is retained.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdirSync, writeFileSync, readFileSync, existsSync } from 'node:fs'
import { resolve } from 'node:path'
import { chromium, expect, request } from '../frontend/node_modules/@playwright/test/index.mjs'

const baseURL = 'http://127.0.0.1:5181'
const output = resolve('docs/demo-catalog')
const shots = resolve(output, 'screenshots')
mkdirSync(shots, { recursive: true })
const reportPath = resolve(output, 'flash-browser-acceptance.json')
const previous = existsSync(reportPath) ? JSON.parse(readFileSync(reportPath, 'utf8')) : {}
const report = { recorded_at: new Date().toISOString(), baseURL, browser: 'Chromium headless', checks: [], screenshots: [], operations: previous.operations ?? {}, passed: false }
const api = await request.newContext({ baseURL })
const browser = await chromium.launch({ headless: true })
const context = await browser.newContext({ baseURL, viewport: { width: 1440, height: 1000 }, locale: 'zh-CN', serviceWorkers: 'block' })
const page = await context.newPage()
const errors = []
page.on('pageerror', error => errors.push(error.message))
const password = execFileSync('wsl.exe', ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'python3', '-I', '-c',
  "from pathlib import Path;d=dict(x.split('=',1) for x in Path('/home/panda/.booktrade-demo.env').read_text().splitlines() if x and not x.startswith('#') and '=' in x);print(d['BOOKTRADE_DEMO_PASSWORD'])"],
{ encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim()
const prepared = JSON.parse(readFileSync(resolve(output, 'flash-prepared.json'), 'utf8'))
const ids = prepared.activities.map(row => row.uid)
let headers
async function json(path, options) {
  const response = await api.get(path, options)
  assert.equal(response.status(), 200, path)
  return response.json()
}
async function login(email) {
  const response = await api.post('/api/v1/auth/login', { data: { email, password } })
  assert.equal(response.status(), 200, 'real demo authentication')
  return { Authorization: 'Bearer ' + (await response.json()).access_token }
}
async function shot(name) {
  await page.evaluate(() => document.fonts.ready)
  await expect(page.locator('.p-toast-message')).toHaveCount(0, { timeout: 8000 })
  await page.screenshot({ path: resolve(shots, name + '.jpg'), type: 'jpeg', quality: 85, fullPage: true, animations: 'disabled' })
  report.screenshots.push('screenshots/' + name + '.jpg')
}
async function check(name, action) {
  await action()
  report.checks.push({ name, passed: true })
  console.log('PASS ' + name)
}
async function noOverflow() {
  assert.equal(await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth), false, 'horizontal overflow')
}
async function result(id, auth) {
  for (let i = 0; i < 80; i++) {
    const value = await json('/api/v1/flash-sales/requests/' + id, { headers: auth })
    if (value.status === 'SUCCEEDED' && value.order_uid || value.status === 'FAILED') return value
    await new Promise(resolve => setTimeout(resolve, 250))
  }
  throw new Error('Real Stream result timed out')
}
try {
  await check('exact live product context matches real listing and book endpoints for all ten activities', async () => {
    assert.equal((await json('/api/v1/flash-sales/capabilities')).test_purchases, true)
    const rows = (await json('/api/v1/flash-sales/?page_size=100')).items
    assert.equal(rows.length, 10)
    for (const activity of rows) {
      const listing = await json('/api/v1/listings/' + activity.listing_uid + '?include_context=true')
      assert.deepEqual(activity.listing, listing)
      const book = await json('/api/v1/books/' + listing.book_uid)
      for (const key of ['uid', 'title', 'author', 'isbn', 'cover_url', 'publisher']) assert.deepEqual(listing.book[key], book[key])
      assert.ok(Date.parse(activity.server_time))
      assert.ok(activity.price_cents > 0 && activity.price_cents <= listing.price_cents)
    }
  })
  await check('desktop list shows covers, title, author, prices, inventory and Chinese states', async () => {
    await page.goto('/flash-sales')
    await expect(page.locator('.flash-card')).toHaveCount(10)
    for (const text of ['抢购中', '即将开始', '已售罄', '已结束']) await expect(page.locator('.flash-card').filter({ hasText: text }).first()).toBeVisible()
    assert.equal(await page.locator('.flash-card .cover-plinth').count(), 10)
    assert.equal(await page.locator('.flash-card h2').count(), 10)
    await expect(page.getByText(/READY|ACTIVE|CLOSED/)).toHaveCount(0)
    const timer = page.locator(`[data-activity="${ids[4]}"] .flash-timer`)
    const initial = await timer.textContent()
    await expect(timer).not.toHaveText(initial, { timeout: 3000 })
    await noOverflow()
    await shot('flash-01-desktop-list')
  })
  await check('guest detail has full product context and login guidance', async () => {
    await page.goto('/flash-sales/' + ids[0])
    await expect(page.locator('.detail-cover .cover-plinth')).toBeVisible()
    await expect(page.getByRole('link', { name: '登录后抢购' })).toBeVisible()
    await expect(page.getByText('距离结束', { exact: false })).toBeVisible()
    await shot('flash-02-guest-detail')
  })
  await check('390px mobile list and detail have no overflow and readable product controls', async () => {
    await page.setViewportSize({ width: 390, height: 844 })
    await page.goto('/flash-sales')
    await expect(page.locator('.flash-card')).toHaveCount(10)
    await noOverflow()
    assert.equal(await page.locator('.flash-grid').evaluate(el => getComputedStyle(el).gridTemplateColumns.split(' ').length), 1)
    await shot('flash-03-mobile-list')
    await page.goto('/flash-sales/' + ids[4])
    await expect(page.getByText(/限时抢购 · 即将开始/)).toBeVisible()
    const before = await page.getByText(/距离开始/).textContent()
    await expect(page.getByText(/距离开始/)).not.toHaveText(before, { timeout: 3000 })
    await noOverflow()
    await shot('flash-04-mobile-upcoming')
    await page.setViewportSize({ width: 1440, height: 1000 })
  })
  headers = await login('buyer@demo.booktrade.example.com')
  const profile = await json('/api/v1/auth/me', { headers })
  // Restore only previously saved acceptance operations if this driver is resumed.
  await context.addInitScript(({ operations, buyer }) => {
    for (const [activity, operation] of Object.entries(operations)) localStorage.setItem(`booktrade.flash:v1:${buyer}:${activity}`, JSON.stringify(operation))
  }, { operations: report.operations, buyer: profile.uid })
  await check('real browser login redirects to requested sale detail', async () => {
    await page.goto('/login?next=/flash-sales/' + ids[0])
    await page.getByLabel('邮箱', { exact: true }).fill('buyer@demo.booktrade.example.com')
    await page.getByLabel('密码', { exact: true }).fill(password)
    await page.getByRole('button', { name: '登录', exact: true }).click()
    await expect(page).toHaveURL(baseURL + '/flash-sales/' + ids[0])
    await expect(page.getByRole('link', { name: '登录后抢购' })).toHaveCount(0)
  })
  await check('upcoming, sold-out and ended sales cannot submit a new purchase', async () => {
    for (const [index, label] of [[4, '即将开始'], [8, '已售罄'], [7, '已结束']]) {
      await page.goto('/flash-sales/' + ids[index])
      await expect(page.getByRole('button', { name: label, exact: true })).toBeDisabled()
      await shot('flash-state-' + index)
    }
  })
  async function purchase(index, action) {
    const activity = ids[index]
    await page.goto('/flash-sales/' + activity)
    if (!report.operations[activity]?.request) {
      let release
      const gate = new Promise(resolve => { release = resolve })
      const pattern = '**/api/v1/flash-sales/requests/*'
      await page.route(pattern, async route => { await gate; await route.continue().catch(() => {}) })
      const replyPromise = page.waitForResponse(response => response.url().endsWith('/flash-sales/' + activity + '/purchase'))
      await page.getByRole('button', { name: report.operations[activity] ? '重试原操作' : '参与抢购', exact: true }).click()
      const reply = await replyPromise
      const payload = await reply.json()
      const saved = JSON.parse(await page.evaluate(name => localStorage.getItem(name), `booktrade.flash:v1:${profile.uid}:${activity}`))
      report.operations[activity] = { ...saved, request: payload.request_id }
      if (reply.status() === 202) {
        await expect(page.getByText(/尚未确认落单/)).toBeVisible()
        await expect(page.getByText('抢购成功，订单已生成')).toHaveCount(0)
        await shot('flash-05-accepted-not-success-' + index)
      } else assert.equal(payload.status, 'SUCCEEDED', JSON.stringify(payload))
      release()
      await page.unroute(pattern)
    }
    await expect(page.getByText('抢购成功，订单已生成')).toBeVisible({ timeout: 30000 })
    await shot('flash-06-confirmed-' + index)
    await page.getByRole('link', { name: '查看抢购订单' }).click()
    await expect(page.locator('.order-detail .status-pill')).toBeVisible()
    const terminal = page.getByRole('status').filter({ hasText: action === 'pay' ? '已支付' : '已取消' })
    if (!(await terminal.count())) {
      if (action === 'pay') await page.getByRole('button', { name: '模拟支付（测试）' }).click()
      else {
        await page.getByRole('button', { name: '取消订单', exact: true }).click()
        await page.getByRole('button', { name: '确认取消' }).click()
      }
    }
    await expect(terminal).toBeVisible()
    await shot('flash-07-' + action)
    const requestId = report.operations[activity].request
    const done = await result(requestId, headers)
    const order = await json('/api/v1/orders/' + done.order_uid, { headers })
    assert.equal(order.status, action === 'pay' ? 'PAID' : 'CANCELLED')
    const replay = await api.post('/api/v1/flash-sales/' + activity + '/purchase', { headers: { ...headers,
      'Idempotency-Key': report.operations[activity].key, 'X-Flash-Generation': String(report.operations[activity].generation) }, data: report.operations[activity].body })
    assert.equal((await replay.json()).order_uid, done.order_uid)
    report.operations[activity].order_uid = done.order_uid
    report.operations[activity].terminal = order.status
  }
  await check('real Stream acceptance, async confirmation, simulated payment and same-key replay', () => purchase(0, 'pay'))
  await check('second real Stream purchase cancels correctly and preserves the original operation', () => purchase(1, 'cancel'))
  await check('eight buyers and repeated concurrent keys cannot oversell two units or duplicate orders', async () => {
    const activity = await json('/api/v1/flash-sales/' + ids[3])
    const actors = await Promise.all(Array.from({ length: 8 }, (_, i) => login(`reader${String(i + 20).padStart(2, '0')}@demo.booktrade.example.com`)))
    const prior = new Set((await Promise.all(actors.map(auth => json('/api/v1/orders/me?page_size=100', { headers: auth })))).flatMap(page => page.items.filter(order => order.flash_activity_uid === activity.uid).map(order => order.uid)))
    const replies = await Promise.all(actors.flatMap((auth, buyer) => Array.from({ length: 3 }, async () => {
      const response = await api.post('/api/v1/flash-sales/' + activity.uid + '/purchase', { headers: { ...auth,
        'Idempotency-Key': 'demo-browser-concurrency-v1-' + buyer, 'X-Flash-Generation': String(activity.generation) }, data: { quantity: 1, expected_price_cents: activity.price_cents } })
      assert.ok([200, 202, 409].includes(response.status()), String(response.status()))
      return { buyer, payload: await response.json() }
    })))
    const winners = new Map()
    for (const { buyer, payload } of replies) {
      if (payload.status === 'QUEUED' || payload.status === 'SUCCEEDED') winners.set(buyer, payload.request_id)
      else assert.equal(payload.status, 'FAILED')
    }
    const admitted = await json('/api/v1/flash-sales/' + activity.uid)
    assert.ok(admitted.available >= 0 && admitted.reserved + admitted.sold <= admitted.quota, 'concurrent stock cannot exceed quota')
    const orders = []
    for (const [buyer, id] of winners) {
      const done = await result(id, actors[buyer])
      assert.equal(done.status, 'SUCCEEDED')
      orders.push(done.order_uid)
      const order = await json('/api/v1/orders/' + done.order_uid, { headers: actors[buyer] })
      if (order.status === 'PENDING_PAYMENT') {
        const cancelled = await api.post('/api/v1/orders/' + done.order_uid + '/cancel', { headers: actors[buyer] })
        assert.equal(cancelled.status(), 200)
      } else assert.equal(order.status, 'CANCELLED')
    }
    assert.equal(new Set(orders).size, orders.length, 'one distinct order for each winning buyer')
    const created = orders.filter(uid => !prior.has(uid)).length
    assert.ok(created <= activity.available, 'new reservations cannot exceed the units available at wave start')
    if (!prior.size) assert.equal(created, activity.available, 'fresh wave must create exactly the available units')
    report.concurrency = { activity_uid: activity.uid, buyers: 8, repetitions: 3, requests: replies.length, quota: 2, available_at_wave_start: activity.available, reserved_at_wave_start: activity.reserved, reserved_after_admission: admitted.reserved, lifetime_replayed_orders: orders.length - created, newly_created_orders: created, distinct_orders: orders.length, orders_cancelled: true, note: 'Cancelled orders return stock, so total lifetime orders may exceed quota without overselling.' }
  })
  report.prior_202_evidence = ['screenshots/flash-05-accepted-not-success-0.jpg', 'screenshots/flash-05-accepted-not-success-1.jpg'].filter(name => existsSync(resolve(output, name)))
  assert.deepEqual(errors, [])
  report.passed = true
} catch (error) {
  report.failure = { message: error.message, stack: error.stack }
  throw error
} finally {
  writeFileSync(reportPath, JSON.stringify(report, null, 2) + '\n')
  await context.close()
  await browser.close()
  await api.dispose()
}
