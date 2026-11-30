// Actual Chromium acceptance against the running demo; no stored credentials.
// Only mutation: add/remove one previously absent favorite. Historical rows are never deleted.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdirSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { chromium, expect, request } from '../frontend/node_modules/@playwright/test/index.mjs'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const baseURL = process.env.BOOKTRADE_DEMO_URL ?? 'http://127.0.0.1:5181'
assert.equal(baseURL, 'http://127.0.0.1:5181', 'This acceptance script is limited to the local demo')
const output = resolve(root, 'docs/demo-catalog')
const screenshots = resolve(output, 'screenshots')
mkdirSync(screenshots, { recursive: true })
const report = { recorded_at: new Date().toISOString(), baseURL, browser: 'Chromium headless', checks: [], screenshots: [], passed: false }
const api = await request.newContext({ baseURL })
const browser = await chromium.launch({ headless: true })
const context = await browser.newContext({ baseURL, viewport: { width: 1440, height: 1000 }, locale: 'zh-CN', serviceWorkers: 'block' })
const page = await context.newPage()
const errors = []
page.on('pageerror', error => errors.push(error.message))
let headers
let temporaryFavorite
async function json(path, options) {
  const response = await api.get(path, options)
  assert.equal(response.status(), 200, path)
  return response.json()
}
async function allPages(path, options) {
  const items = []
  for (let page = 1; page <= 100; page++) {
    const result = await json(`${path}${path.includes('?') ? '&' : '?'}page_size=100&page=${page}`, options)
    items.push(...result.items)
    if (!result.has_next) return items
  }
  throw new Error('Unexpected unbounded pagination')
}
async function shot(name) {
  await expect(page.locator('.p-toast-message')).toHaveCount(0, { timeout: 7000 })
  await page.evaluate(() => document.fonts.ready)
  await page.screenshot({ path: resolve(screenshots, `${name}.jpg`), type: 'jpeg', quality: 84, fullPage: true, animations: 'disabled' })
  report.screenshots.push(`screenshots/${name}.jpg`)
}
async function check(name, action) {
  await action()
  report.checks.push({ name, passed: true })
  console.log(`PASS ${name}`)
}
try {
  await check('live health, exact 300-book/600-listing catalog, 26 categories, and closed flash capability', async () => {
    assert.equal((await json('/health/ready')).status, 'ready')
    const books = await allPages('/api/v1/books/')
    const listings = await allPages('/api/v1/listings/')
    assert.equal(books.length, 300)
    assert.equal(listings.length, 600)
    assert.equal((await json('/api/v1/books/tags')).length, 26)
    assert.equal((await json('/api/v1/flash-sales/capabilities')).test_purchases, false)
    report.catalog = { books: books.length, listings: listings.length, tags: 26 }
  })
  const books = await allPages('/api/v1/books/')
  await check('existing home design, separate new/featured shelves, natural paper covers', async () => {
    await page.goto('/')
    await expect(page.locator('.hero-title')).toContainText('下一位读者')
    await expect(page.locator('.hero-picture img')).toBeVisible()
    await expect(page.locator('.featured-home .book-card')).toHaveCount(4)
    assert(await page.locator('.paper-cover').count() >= 8)
    await shot('01-home')
  })
  await check('catalog pagination and next-page URL', async () => {
    await page.goto('/books')
    await expect(page.locator('.book-card')).toHaveCount(12)
    await expect(page.getByLabel('分类')).toHaveValue('')
    await shot('02-catalog')
    const first = await page.locator('.book-card').first().getAttribute('href')
    await page.getByRole('button', { name: '下一页' }).click()
    await expect(page).toHaveURL(/page=2/)
    await expect(page.locator('.book-card')).toHaveCount(12)
    await expect(page.locator('.book-card').first()).not.toHaveAttribute('href', first)
  })
  await check('ISBN search resolves the exact retained edition', async () => {
    await page.goto('/books')
    await page.getByLabel('书名、作者或 ISBN').fill(books[0].isbn)
    await page.getByRole('button', { name: '搜索', exact: true }).click()
    await expect(page.locator('.book-card')).toHaveCount(1)
    await expect(page.locator('.book-card')).toContainText(books[0].title)
    await shot('03-isbn-search')
  })
  await check('category filter is server-backed, preserves URL, and returns matching books', async () => {
    const detail = await json(`/api/v1/books/${books.find(book => book.isbn).uid}`)
    const tag = detail.tags.find(tag => tag.name !== '中文图书')?.name ?? '中文图书'
    const expected = await json('/api/v1/books/?' + new URLSearchParams({ tag, page_size: '12' }))
    assert(expected.items.length > 0)
    await page.goto('/books')
    await page.getByLabel('分类').selectOption({ label: tag })
    await page.getByRole('button', { name: '搜索', exact: true }).click()
    await expect(page).toHaveURL(/tag=/)
    await expect(page.locator('.book-card')).toHaveCount(expected.items.length)
    await shot('04-category')
  })
  await check('unknown page counts and month/year publication precision render honestly', async () => {
    const month = books.find(book => book.published_date_precision === 'month')
    await page.goto(`/books/${month.uid}`)
    await expect(page.locator('.detail-specs')).toContainText(month.published_date.slice(0, 4) + '年' + Number(month.published_date.slice(5, 7)) + '月')
    const year = books.find(book => book.page_count == null && book.published_date_precision === 'year')
    await page.goto(`/books/${year.uid}`)
    await expect(page.locator('.detail-specs')).toContainText(year.published_date.slice(0, 4) + '年')
    await expect(page.locator('.detail-specs')).toContainText('未知（来源未提供）')
    await expect(page.locator('.detail-specs')).toContainText(year.isbn)
    await expect(page.locator('.detail-cover .paper-cover')).toBeVisible()
    await expect(page.locator('.review-card').first()).toContainText('演示读后感')
    await shot('05-book-metadata')
  })
  await check('real image decode failure returns to the original paper cover (response-only fixture)', async () => {
    const book = books[0]
    const path = `**/api/v1/books/${book.uid}`
    await page.route(path, async route => {
      const response = await route.fetch()
      const body = await response.json()
      await route.fulfill({ response, json: { ...body, cover_url: '/covers/__demo_missing__.jpg' } })
    })
    await page.goto(`/books/${book.uid}`)
    await expect(page.locator('.detail-cover .paper-cover')).toBeVisible()
    await expect(page.locator('.detail-cover img')).toHaveCount(0)
    await page.unroute(path)
  })
  await check('market, seller offers and condition labels use real listings', async () => {
    await page.goto('/market')
    await expect(page.locator('.listing-card').first()).toBeVisible()
    await page.locator('.listing-card').first().click()
    await expect(page.locator('.offer-price')).toBeVisible()
    await expect(page.locator('.detail-summary')).toContainText('品相：')
    await expect(page.getByRole('link', { name: '登录后购买' })).toBeVisible()
    await shot('06-listing')
  })
  await check('day/week ranking switches use seeded current UTC windows', async () => {
    await page.goto('/popular')
    await expect(page.locator('ol .book-card')).toHaveCount(20)
    await expect(page.locator('ol')).toContainText('热度')
    await page.getByRole('button', { name: '周榜', exact: true }).click()
    await expect(page.getByRole('button', { name: '周榜', exact: true })).toHaveAttribute('aria-pressed', 'true')
    await expect(page.locator('ol .book-card')).toHaveCount(20)
    await shot('07-week-ranking')
  })
  const rawPassword = execFileSync('wsl.exe', ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'python3', '-I', '-c',
    "from pathlib import Path;d=dict(x.split('=',1) for x in Path('/home/panda/.booktrade-demo.env').read_text().splitlines() if x and not x.startswith('#') and '=' in x);print(d['BOOKTRADE_DEMO_PASSWORD'])"],
  { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim()
  const email = 'buyer@demo.booktrade.example.com'
  const login = await api.post('/api/v1/auth/login', { data: { email, password: rawPassword } })
  assert.equal(login.status(), 200, 'Demo login failed')
  headers = { Authorization: 'Bearer ' + (await login.json()).access_token }
  const originalFavorites = await allPages('/api/v1/favorites/', { headers })
  const existing = new Set(originalFavorites.map(item => item.book.uid))
  const target = books.find(book => !existing.has(book.uid))
  await check('real browser login restores the seeded buyer session', async () => {
    await page.goto('/login?next=/favorites')
    await page.getByLabel('邮箱', { exact: true }).fill(email)
    await page.getByLabel('密码', { exact: true }).fill(rawPassword)
    await page.getByRole('button', { name: '登录', exact: true }).click()
    await expect(page.getByRole('heading', { name: '我的收藏' })).toBeVisible()
    await expect(page.locator('ul.book-grid .book-card')).toHaveCount(originalFavorites.length)
    await shot('08-favorites')
  })
  await check('favorite add/remove round trip preserves every original favorite', async () => {
    await page.goto(`/books/${target.uid}`)
    temporaryFavorite = target.uid
    await page.getByRole('button', { name: '收藏此书', exact: true }).click()
    await expect(page.getByRole('button', { name: '已加入收藏', exact: true })).toBeVisible()
    await page.goto('/favorites')
    const row = page.locator('ul.book-grid > li').filter({ has: page.locator(`a[href="/books/${target.uid}"]`) })
    await expect(row).toBeVisible()
    await row.getByRole('button', { name: '取消收藏', exact: true }).click()
    await expect(row).toHaveCount(0)
    const actual = await allPages('/api/v1/favorites/', { headers })
    assert.deepEqual(actual.map(item => item.book.uid).sort(), [...existing].sort())
    temporaryFavorite = undefined
  })
  await check('seeded paid orders and immutable order detail are visible', async () => {
    await page.goto('/orders')
    await expect(page.locator('.order-row')).toHaveCount(6)
    assert(await page.locator('.status-pill[data-state="PAID"]').count() > 0)
    await expect(page.locator('.status-pill[data-state="CANCELLED"]')).toHaveCount(0)
    await shot('09-orders')
    await page.locator('.order-row a').first().click()
    await expect(page.locator('.order-id')).toContainText('订单编号')
    await expect(page.locator('.order-breakdown')).toContainText('订单总额')
  })
  await check('second seeded account shows cancelled orders without modifying historical transactions', async () => {
    await page.goto('/login?next=/orders')
    await page.getByLabel('邮箱', { exact: true }).fill('shop2@demo.booktrade.example.com')
    await page.getByLabel('密码', { exact: true }).fill(rawPassword)
    await page.getByRole('button', { name: '登录', exact: true }).click()
    await expect(page).toHaveURL(/\/orders$/)
    await expect(page.locator('.order-row')).toHaveCount(6)
    await expect(page.locator('.status-pill[data-state="CANCELLED"]')).toHaveCount(6)
    await shot('09b-cancelled-orders')
  })
  await check('all 10 activities are viewable but purchases stay unavailable', async () => {
    await page.goto('/flash-sales')
    await expect(page.getByText('当前环境未开放抢购。')).toBeVisible()
    await expect(page.getByRole('link', { name: '查看活动详情' })).toHaveCount(10)
    await page.getByRole('link', { name: '查看活动详情' }).first().click()
    await expect(page.getByText('此环境未开放抢购，仅可查看活动。')).toBeVisible()
    await expect(page.getByRole('button', { name: '参与抢购' })).toHaveCount(0)
    await shot('10-activity-closed')
  })
  await check('phone catalog keeps covers/filters readable without horizontal overflow', async () => {
    await page.setViewportSize({ width: 390, height: 844 })
    await page.goto('/books')
    await expect(page.locator('.book-card')).toHaveCount(12)
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1))
    await shot('11-mobile-catalog')
  })
  assert.deepEqual(errors, [], 'Browser JavaScript errors')
  report.passed = true
} catch (error) {
  report.error = String(error)
  await shot('99-failure').catch(() => {})
  process.exitCode = 1
  console.error(String(error))
} finally {
  if (temporaryFavorite && headers) {
    const response = await api.delete(`/api/v1/favorites/${temporaryFavorite}`, { headers })
    assert.equal(response.status(), 204, 'Temporary favorite cleanup failed')
  }
  report.javascript_errors = errors
  writeFileSync(resolve(output, 'browser-acceptance.json'), JSON.stringify(report, null, 2) + '\n')
  await browser.close()
  await api.dispose()
}
console.log(`Demo browser acceptance: ${report.checks.length} completed checks; passed=${report.passed}`)
