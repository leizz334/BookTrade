// Full-chain real Chromium acceptance against the isolated 4-service BT3 Demo (http://127.0.0.1:5182).
// Verifies: Auth (signup/verify-redirect/login/me/reset/logout + migrated demo accounts),
// Catalog (300 books, ISBN/category search, metadata precision, cover fallback, ZSet rankings, favorites),
// Inventory & Projections (seller book+listing creation, RabbitMQ projection sync, market search),
// Order & Saga (fast-path 201, 409 stock check, cancel, signed Payment Pivot, AND real inventory-api outage 202 polling recovery),
// Flash Sales (default fail-closed gate -> explicit flash-on -> lost-202 reload -> 202 polling -> cross-service order -> simulate-payment & cancel -> flash-off).
// Zero credentials or private secrets are written to report outputs.

import assert from 'node:assert/strict'
import { createHmac, randomUUID } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { mkdirSync, writeFileSync } from 'node:fs'
import { dirname, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { chromium, expect, request } from '../frontend/node_modules/@playwright/test/index.mjs'

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const baseURL = process.env.BT3_DEMO_URL ?? 'http://127.0.0.1:5182'
assert.equal(baseURL, 'http://127.0.0.1:5182', 'BT3 demo acceptance must target isolated local port 5182')

const outDir = resolve(root, 'docs/evidence')
const shotDir = resolve(root, 'docs/screenshots')
mkdirSync(outDir, { recursive: true })
mkdirSync(shotDir, { recursive: true })

const report = {
  recorded_at: new Date().toISOString(),
  baseURL,
  browser: 'Chromium headless',
  checks: [],
  screenshots: [],
  passed: false,
}

function wslPython(code, args = []) {
  return execFileSync(
    'wsl.exe',
    ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'python3', '-I', '-c', code, ...args],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] },
  ).trim()
}

function bt3DemoCmd(action) {
  const out = execFileSync('conda', ['run', '-n', 'booktrade', 'python', 'scripts/bt3_demo.py', action], {
    cwd: root,
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
  }).trim()
  const lines = out.split(/\r?\n/).filter(Boolean)
  return JSON.parse(lines.at(-1))
}

const demoSecrets = JSON.parse(
  wslPython(`
import json
from pathlib import Path
kv = dict(
    line.split("=", 1)
    for line in Path("/home/panda/.booktrade-bt3-demo.env").read_text(encoding="utf-8").splitlines()
    if line and not line.startswith("#") and "=" in line
)
print(json.dumps({
    "demo_password": kv["BOOKTRADE_DEMO_PASSWORD"],
    "payment_secret": kv["SIMULATED_PAYMENT_SECRET"],
}))
`),
)

function generateAuthEmailLink(email, kind) {
  const code = `
import asyncio, re
from sqlalchemy import select
from services.auth.db import get_session_factory
from services.auth.models import AuthUser
from services.auth.mail import email_link
from services.auth.security import create_email_token, create_password_reset_token

async def _main(addr, mode):
    sessions = get_session_factory()
    async with sessions() as s:
        user = (await s.execute(select(AuthUser).where(AuthUser.email == addr))).scalar_one()
        if mode == "verify":
            tok = create_email_token(user.uid, "verify")
            print(email_link("verify", tok))
        else:
            tok = create_password_reset_token(user)
            print(email_link("password-reset-confirm", tok))

import sys
asyncio.run(_main(sys.argv[1], sys.argv[2]))
`
  return execFileSync(
    'wsl.exe',
    [
      '-d',
      'Ubuntu-24.04',
      '-u',
      'root',
      '--exec',
      'docker',
      'exec',
      '-i',
      'booktrade-bt3-demo-auth-api-1',
      'python',
      '-c',
      code,
      email,
      kind,
    ],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] },
  ).trim()
}

const api = await request.newContext({ baseURL })
const browser = await chromium.launch({ headless: true })
const context = await browser.newContext({
  baseURL,
  viewport: { width: 1440, height: 1000 },
  locale: 'zh-CN',
  serviceWorkers: 'block',
})
const page = await context.newPage()
const jsErrors = []
page.on('pageerror', (err) => jsErrors.push(err.message))

let tempFavoriteUid
let buyerAuthHeaders

async function getJson(path, options) {
  const resp = await api.get(path, options)
  assert.equal(resp.status(), 200, `Expected 200 for ${path}, got ${resp.status()}`)
  return resp.json()
}

async function allPages(path, options) {
  const items = []
  for (let p = 1; p <= 100; p++) {
    const sep = path.includes('?') ? '&' : '?'
    const body = await getJson(`${path}${sep}page_size=100&page=${p}`, options)
    items.push(...body.items)
    if (!body.has_next) return items
  }
  throw new Error(`Pagination overflow on ${path}`)
}

async function shot(name, targetPage = page) {
  await targetPage.evaluate(() => document.fonts.ready)
  await expect(targetPage.locator('.p-toast-message')).toHaveCount(0, { timeout: 8000 })
  const rel = `screenshots/${name}.jpg`
  await targetPage.screenshot({
    path: resolve(shotDir, `${name}.jpg`),
    type: 'jpeg',
    quality: 85,
    fullPage: true,
    animations: 'disabled',
  })
  report.screenshots.push(rel)
}

async function signIn(targetPage, email, password, next = '/') {
  await targetPage.goto('/login?' + new URLSearchParams({ next }))
  await targetPage.getByLabel('邮箱', { exact: true }).fill(email)
  await targetPage.getByLabel('密码', { exact: true }).fill(password)
  await targetPage.getByRole('button', { name: '登录', exact: true }).click()
}

async function check(name, fn) {
  const t0 = Date.now()
  await fn()
  const ms = Date.now() - t0
  report.checks.push({ name, duration_ms: ms, passed: true })
  console.log(`PASS [${ms}ms] ${name}`)
}

try {
  // Ensure flash mode starts strictly disabled
  bt3DemoCmd('flash-off')

  await check('1. Gateway readiness, 4-service probes, internal/metrics 404, 300-book/600-listing parity & default closed flash gate', async () => {
    assert.equal((await getJson('/health/ready')).status, 'ready')
    for (const svc of ['auth', 'catalog', 'inventory', 'order']) {
      assert.equal((await getJson(`/health/services/${svc}/ready`)).status, 'ready')
    }
    assert.equal((await api.get('/metrics')).status(), 404)
    assert.equal((await api.get('/internal/v1/reservations')).status(), 404)

    const books = await allPages('/api/v1/books/')
    const listings = await allPages('/api/v1/listings/')
    const tags = await getJson('/api/v1/books/tags')
    const caps = await getJson('/api/v1/flash-sales/capabilities')
    assert.equal(books.filter((b) => b.isbn?.startsWith('9787')).length, 300)
    assert.equal(listings.length, 600)
    assert.equal(tags.length, 26)
    assert.equal(caps.test_purchases, false)
    const gateLogin = await api.post('/api/v1/auth/login', {
      data: { email: 'buyer@demo.booktrade.example.com', password: demoSecrets.demo_password },
    })
    assert.equal(gateLogin.status(), 200)
    const gateHeaders = {
      Authorization: 'Bearer ' + (await gateLogin.json()).access_token,
      'Idempotency-Key': 'gate-check-1',
      'X-Flash-Generation': '1',
    }
    assert.equal(
      (await api.post('/api/v1/flash-sales/00000000-0000-0000-0000-000000000001/purchase', { headers: gateHeaders, data: {} })).status(),
      404,
    )
    assert.equal(
      (await api.post('/api/v1/flash-sales/orders/00000000-0000-0000-0000-000000000001/simulate-payment', { headers: gateHeaders })).status(),
      404,
    )

    await page.goto('/flash-sales')
    await expect(page.getByText('当前环境未开放抢购，仅可浏览活动。')).toBeVisible()
    await expect(page.getByRole('link', { name: '查看活动详情' })).toHaveCount(10)
    await page.getByRole('link', { name: '查看活动详情' }).first().click()
    await expect(page.getByText('此环境未开放抢购，仅可查看活动。')).toBeVisible()
    await expect(page.getByRole('button', { name: '参与抢购' })).toHaveCount(0)
    await shot('bt3-demo-01-flash-gate-closed')
  })

  const allBooks = (await allPages('/api/v1/books/')).filter((b) => b.isbn?.startsWith('9787'))

  await check('2. Storefront home, pagination, ISBN search, category filter, metadata precision, cover fallback, ZSet rankings & 390px mobile', async () => {
    await page.goto('/')
    await expect(page.locator('.hero-title')).toContainText('下一位读者')
    await expect(page.locator('.featured-home .book-card')).toHaveCount(4)
    await shot('bt3-demo-02-home-desktop')

    await page.goto('/books')
    await expect(page.locator('.book-card')).toHaveCount(12)
    const firstHref = await page.locator('.book-card').first().getAttribute('href')
    await page.getByRole('button', { name: '下一页' }).click()
    await expect(page).toHaveURL(/page=2/)
    await expect(page.locator('.book-card').first()).not.toHaveAttribute('href', firstHref)

    await page.goto('/books')
    await page.getByLabel('书名、作者或 ISBN').fill(allBooks[0].isbn)
    await page.getByRole('button', { name: '搜索', exact: true }).click()
    await expect(page.locator('.book-card')).toHaveCount(1)
    await expect(page.locator('.book-card')).toContainText(allBooks[0].title)

    const sampleDetail = await getJson(`/api/v1/books/${allBooks[0].uid}`)
    const tag = sampleDetail.tags.find((t) => t.name !== '中文图书')?.name ?? '中文图书'
    await page.goto('/books')
    await page.getByLabel('分类').selectOption({ label: tag })
    await page.getByRole('button', { name: '搜索', exact: true }).click()
    await expect(page).toHaveURL(/tag=/)
    await expect(page.locator('.book-card').first()).toBeVisible()

    const yearBook = allBooks.find((b) => b.page_count == null && b.published_date_precision === 'year')
    await page.goto(`/books/${yearBook.uid}`)
    await expect(page.locator('.detail-specs')).toContainText(yearBook.published_date.slice(0, 4) + '年')
    await expect(page.locator('.detail-specs')).toContainText('未知（来源未提供）')

    const brokenPattern = `**/api/v1/books/${allBooks[0].uid}`
    await page.route(brokenPattern, async (route) => {
      const resp = await route.fetch()
      const body = await resp.json()
      await route.fulfill({ response: resp, json: { ...body, cover_url: '/covers/__bt3_missing__.jpg' } })
    })
    await page.goto(`/books/${allBooks[0].uid}`)
    await expect(page.locator('.detail-cover .paper-cover')).toBeVisible()
    await expect(page.locator('.detail-cover img')).toHaveCount(0)
    await page.unroute(brokenPattern)

    await page.goto('/popular')
    await expect(page.locator('ol .book-card')).toHaveCount(20)
    await page.getByRole('button', { name: '周榜', exact: true }).click()
    await expect(page.locator('ol .book-card')).toHaveCount(20)
    await shot('bt3-demo-03-popular-rankings')

    await page.setViewportSize({ width: 390, height: 844 })
    await page.goto('/books')
    await expect(page.locator('.book-card')).toHaveCount(12)
    assert.equal(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1), true)
    await shot('bt3-demo-04-catalog-mobile')
    await page.setViewportSize({ width: 1440, height: 1000 })
  })

  await check('3. Migrated demo account Ed25519 login, favorites add/remove round-trip & historical order snapshot view', async () => {
    const buyerEmail = 'buyer@demo.booktrade.example.com'
    const loginResp = await api.post('/api/v1/auth/login', {
      data: { email: buyerEmail, password: demoSecrets.demo_password },
    })
    assert.equal(loginResp.status(), 200)
    buyerAuthHeaders = { Authorization: 'Bearer ' + (await loginResp.json()).access_token }

    const origFavs = await allPages('/api/v1/favorites/', { headers: buyerAuthHeaders })
    const favSet = new Set(origFavs.map((f) => f.book.uid))
    const candidate = allBooks.find((b) => !favSet.has(b.uid))

    await signIn(page, buyerEmail, demoSecrets.demo_password, '/favorites')
    await expect(page.getByRole('heading', { name: '我的收藏' })).toBeVisible()
    await expect(page.locator('ul.book-grid .book-card')).toHaveCount(origFavs.length)

    await page.goto(`/books/${candidate.uid}`)
    tempFavoriteUid = candidate.uid
    await page.getByRole('button', { name: '收藏此书', exact: true }).click()
    await expect(page.getByRole('button', { name: '已加入收藏', exact: true })).toBeVisible()
    await page.goto('/favorites')
    const addedRow = page.locator('ul.book-grid > li').filter({ has: page.locator(`a[href="/books/${candidate.uid}"]`) })
    await expect(addedRow).toBeVisible()
    await addedRow.getByRole('button', { name: '取消收藏', exact: true }).click()
    await expect(addedRow).toHaveCount(0)
    tempFavoriteUid = undefined

    const afterFavs = await allPages('/api/v1/favorites/', { headers: buyerAuthHeaders })
    assert.deepEqual(afterFavs.map((f) => f.book.uid).sort(), [...favSet].sort())

    await page.goto('/orders')
    await expect(page.locator('.order-row').first()).toBeVisible()
    assert((await page.locator('.order-row').count()) >= 6)
    await shot('bt3-demo-05-migrated-orders')
    await page.locator('.order-row a').first().click()
    await expect(page.locator('.order-id')).toContainText('订单编号')
    await expect(page.locator('.order-breakdown')).toContainText('订单总额')
  })

  const runSuffix = randomUUID().slice(0, 6)
  const sellerAccount = {
    username: `s${runSuffix}`,
    email: `seller-${runSuffix}@demo.booktrade.example.com`,
    password: `Bt3DemoPass!${runSuffix}`,
  }

  await check('4. Full Auth lifecycle: signup, unverified gate, Nginx 302 email verify redirect, password reset & /auth/me aggregation', async () => {
    await page.goto('/logout')
    await expect(page.getByRole('button', { name: '确认退出' })).toBeVisible()
    await page.getByRole('button', { name: '确认退出' }).click()
    await expect(page).toHaveURL(/\/$/)
    await page.goto('/signup')
    await page.getByLabel('名', { exact: true }).fill('远山')
    await page.getByLabel('姓', { exact: true }).fill('林')
    await page.getByLabel('用户名', { exact: true }).fill(sellerAccount.username)
    await page.getByLabel('邮箱', { exact: true }).fill(sellerAccount.email)
    await page.getByLabel('新密码', { exact: true }).fill(sellerAccount.password)
    await page.getByRole('button', { name: '注册账号' }).click()
    await expect(page.getByRole('status').filter({ hasText: '账号已创建' })).toBeVisible()

    await signIn(page, sellerAccount.email, sellerAccount.password)
    await expect(page.getByRole('alert').filter({ hasText: '请先验证邮箱' })).toBeVisible()

    const verifyUrl = generateAuthEmailLink(sellerAccount.email, 'verify')
    await page.goto(verifyUrl)
    await expect(page).toHaveURL(/\/verify$/)
    await expect(page.getByRole('status').filter({ hasText: '邮箱验证成功' })).toBeVisible()

    await page.goto('/forgot')
    await page.getByLabel('邮箱').fill(sellerAccount.email)
    await page.getByRole('button', { name: '发送重置链接' }).click()
    await expect(page.getByRole('status').filter({ hasText: '请检查邮箱' })).toBeVisible()

    const resetUrl = generateAuthEmailLink(sellerAccount.email, 'reset')
    const nextPassword = sellerAccount.password + '-R1'
    await page.goto(resetUrl)
    await expect(page).toHaveURL(/\/password-reset-confirm\//)
    await page.getByLabel('新密码', { exact: true }).fill(nextPassword)
    await page.getByLabel('确认新密码', { exact: true }).fill(nextPassword)
    await page.getByRole('button', { name: '更新密码' }).click()
    await expect(page).toHaveURL(/\/login$/)
    sellerAccount.password = nextPassword

    await signIn(page, sellerAccount.email, sellerAccount.password, '/seller/books')
    await expect(page.getByRole('heading', { name: '我的书目' })).toBeVisible()
  })

  let createdListingUid = ''
  const createdBookTitle = `微服务实证藏书 ${runSuffix}`

  await check('5. Seller book+listing creation, RabbitMQ read projection sync, ordinary order fast-path, cancel & signed Payment Pivot', async () => {
    await page.getByRole('button', { name: '添加书目' }).click()
    const dialog = page.getByRole('dialog')
    await dialog.getByLabel('书名', { exact: true }).fill(createdBookTitle)
    await dialog.getByLabel('作者', { exact: true }).fill('陈北辰')
    await dialog.getByLabel('出版社', { exact: true }).fill('星海出版社')
    await dialog.getByLabel('语言', { exact: true }).fill('zh')
    await dialog.getByLabel('出版日期', { exact: true }).fill('2025-05-20')
    const bookRespPromise = page.waitForResponse(
      (r) => r.url().endsWith('/api/v1/books/') && r.request().method() === 'POST',
    )
    await dialog.getByRole('button', { name: '保存书目' }).click()
    const createdBook = await (await bookRespPromise).json()

    await page.goto('/seller')
    await expect(page.getByRole('heading', { name: '我的商品' })).toBeVisible()
    await page.getByRole('button', { name: '发布商品' }).click()
    await dialog.getByLabel('书目编号').fill(createdBook.uid)
    await dialog.getByLabel('价格（元）').fill('36.50')
    await dialog.getByLabel('初始库存').fill('4')
    const listRespPromise = page.waitForResponse(
      (r) => r.url().endsWith('/api/v1/listings/') && r.request().method() === 'POST',
    )
    await dialog.getByRole('button', { name: '确认上架' }).click()
    const listResp = await listRespPromise
    assert.equal(listResp.status(), 201)
    createdListingUid = (await listResp.json()).uid
    await expect(page.getByRole('row', { name: new RegExp(createdBookTitle) })).toBeVisible()
    await shot('bt3-demo-06-seller-listing')

    const buyerCtx = await browser.newContext({ baseURL, viewport: { width: 1440, height: 1000 }, locale: 'zh-CN' })
    try {
      const buyerPage = await buyerCtx.newPage()
      await signIn(buyerPage, 'buyer@demo.booktrade.example.com', demoSecrets.demo_password, '/market')
      await expect(buyerPage).toHaveURL(/\/market$/)

      // Search market by book title -> hits Inventory local book_catalog_projection!
      await buyerPage.getByLabel('书名或作者').fill(createdBookTitle)
      await buyerPage.getByRole('button', { name: '搜索', exact: true }).click()
      await expect(buyerPage.locator('.listing-card').filter({ hasText: createdBookTitle })).toHaveCount(1)
      await buyerPage.locator('.listing-card').filter({ hasText: createdBookTitle }).click()

      await buyerPage.getByLabel('购买数量').fill('5')
      await buyerPage.getByRole('button', { name: '提交订单' }).click()
      await expect(buyerPage.getByRole('alert').filter({ hasText: '库存不足' })).toBeVisible()

      await buyerPage.getByLabel('购买数量').fill('1')
      const ord1RespP = buyerPage.waitForResponse(
        (r) => r.url().endsWith('/api/v1/orders/') && r.request().method() === 'POST',
      )
      await buyerPage.getByRole('button', { name: '提交订单' }).click()
      const ord1Resp = await ord1RespP
      assert.equal(ord1Resp.status(), 201)
      await expect(buyerPage.getByRole('status').filter({ hasText: '待支付' })).toBeVisible()

      // Cancel first order -> RabbitMQ ReleaseReservation returns stock 3 -> 4
      await buyerPage.getByRole('button', { name: '取消订单' }).click()
      await buyerPage.getByRole('dialog').getByRole('button', { name: '确认取消' }).click()
      await expect(buyerPage.getByRole('status').filter({ hasText: '已取消' })).toBeVisible()

      // Wait briefly for async RabbitMQ stock release to settle on Inventory
      for (let i = 0; i < 20; i++) {
        const l = await getJson(`/api/v1/listings/${createdListingUid}`)
        if (l.stock === 4) break
        await new Promise((r) => setTimeout(r, 200))
      }
      assert.equal((await getJson(`/api/v1/listings/${createdListingUid}`)).stock, 4)

      // Place second order -> signed Payment Pivot -> PAID + async COMMITTED
      await buyerPage.goto(`/listings/${createdListingUid}`)
      const ord2RespP = buyerPage.waitForResponse(
        (r) => r.url().endsWith('/api/v1/orders/') && r.request().method() === 'POST',
      )
      await buyerPage.getByRole('button', { name: '提交订单' }).click()
      const ord2 = await (await ord2RespP).json()
      const payBody = { order_uid: String(ord2.uid), txn_id: `bt3-demo-pay-${ord2.uid}`, amount_cents: 3650 }
      const sig = createHmac('sha256', demoSecrets.payment_secret)
        .update(`${payBody.order_uid}:${payBody.txn_id}:${payBody.amount_cents}`)
        .digest('hex')
      const payResp = await buyerPage.request.post('/api/v1/orders/payments/simulated', {
        data: payBody,
        headers: { 'X-Simulated-Payment-Signature': sig },
      })
      assert.equal(payResp.status(), 200)
      await buyerPage.getByRole('button', { name: '刷新订单状态' }).click()
      await expect(buyerPage.getByRole('status').filter({ hasText: '已支付' })).toBeVisible()
      await shot('bt3-demo-07-ordinary-order-paid', buyerPage)
    } finally {
      await buyerCtx.close()
    }
  })

  await check('6. Real Saga 202 PROCESSING fallback during inventory-api timeout & live browser polling auto-recovery', async () => {
    const buyerCtx = await browser.newContext({ baseURL, viewport: { width: 1440, height: 1000 }, locale: 'zh-CN' })
    let invPaused = false
    try {
      const buyerPage = await buyerCtx.newPage()
      await signIn(buyerPage, 'buyer@demo.booktrade.example.com', demoSecrets.demo_password, `/listings/${createdListingUid}`)
      await expect(buyerPage.getByRole('heading', { name: createdBookTitle, level: 1 })).toBeVisible()

      // Pause inventory-api AFTER listing page loaded so POST /api/v1/orders/ hits real 1.8s read timeout -> 202 PROCESSING!
      execFileSync('wsl.exe', ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'docker', 'pause', 'booktrade-bt3-demo-inventory-api-1'], {
        stdio: 'ignore',
      })
      invPaused = true

      const ord202P = buyerPage.waitForResponse(
        (r) => r.url().endsWith('/api/v1/orders/') && r.request().method() === 'POST',
      )
      await buyerPage.getByRole('button', { name: '提交订单' }).click()
      const ord202Resp = await ord202P
      assert.equal(ord202Resp.status(), 202, 'Expected real 202 PROCESSING when inventory-api times out')
      await expect(buyerPage.getByRole('status').filter({ hasText: '库存确认中' })).toBeVisible()
      await expect(buyerPage.getByText('订单正在确认库存')).toBeVisible()
      await shot('bt3-demo-08-saga-202-processing', buyerPage)

      // Unpause inventory-api immediately: order-worker recovers Saga to PENDING_PAYMENT and OrderDetailView auto-polls to 待支付!
      execFileSync('wsl.exe', ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'docker', 'unpause', 'booktrade-bt3-demo-inventory-api-1'], {
        stdio: 'ignore',
      })
      invPaused = false

      await expect(buyerPage.getByRole('status').filter({ hasText: '待支付' })).toBeVisible({ timeout: 25000 })
      await buyerPage.getByRole('button', { name: '取消订单' }).click()
      await buyerPage.getByRole('dialog').getByRole('button', { name: '确认取消' }).click()
      await expect(buyerPage.getByRole('status').filter({ hasText: '已取消' })).toBeVisible()
    } finally {
      if (invPaused) {
        execFileSync('wsl.exe', ['-d', 'Ubuntu-24.04', '-u', 'root', '--exec', 'docker', 'unpause', 'booktrade-bt3-demo-inventory-api-1'], {
          stdio: 'ignore',
        })
      }
      await buyerCtx.close()
    }

    // Seller deactivates the temporary test listing so active market count returns to 600
    for (let i = 0; i < 20; i++) {
      try {
        if ((await api.get('/health/services/inventory/ready')).status() === 200) break
      } catch {}
      await new Promise((r) => setTimeout(r, 300))
    }
    await page.goto('/seller')
    const row = page.getByRole('row', { name: new RegExp(createdBookTitle) })
    await row.getByRole('button', { name: '下架' }).click()
    await page.getByRole('dialog').getByRole('button', { name: '确认下架' }).click()
    await expect(row.getByText('已下架')).toBeVisible()
  })

  await check('7. Isolated Flash Sale Demo Mode: flash-on -> lost-202 reload retry -> 202 polling -> cross-service order -> simulate-payment & cancel -> flash-off', async () => {
    const flashOn = bt3DemoCmd('flash-on')
    assert.equal(flashOn.flash_capabilities.test_purchases, true)

    try {
      const activities = (await getJson('/api/v1/flash-sales/?page_size=100')).items
      const openTwo = activities.filter((a) => a.status === 'ACTIVE' && a.available >= 1).slice(0, 2)
      assert.equal(openTwo.length, 2, 'Expected at least 2 open demo flash activities with available quota')

      // Use a dedicated fresh migrated demo reader who has not bought these activities yet
      const flashBuyerEmail = 'reader35@demo.booktrade.example.com'
      const flashCtx = await browser.newContext({ baseURL, viewport: { width: 1440, height: 1000 }, locale: 'zh-CN' })
      try {
        const fPage = await flashCtx.newPage()
        await fPage.goto('/flash-sales')
        await expect(fPage.locator('.flash-card')).toHaveCount(10)
        await shot('bt3-demo-09-flash-list-enabled', fPage)

        // Activity 1: lost 202 reply -> reload -> retry same key -> hold poll briefly -> confirm -> simulate-payment
        const act1 = openTwo[0].uid
        await signIn(fPage, flashBuyerEmail, demoSecrets.demo_password, `/flash-sales/${act1}`)
        await expect(fPage.getByText(/距离结束/)).toBeVisible()

        const seenKeys = []
        await fPage.route(`**/api/v1/flash-sales/${act1}/purchase`, async (route) => {
          seenKeys.push((await route.request().allHeaders())['idempotency-key'])
          const accepted = await route.fetch()
          assert.ok([200, 202].includes(accepted.status()), `Unexpected flash purchase status ${accepted.status()}`)
          if (seenKeys.length === 1) {
            await route.abort('connectionreset')
          } else {
            await route.fulfill({ response: accepted })
          }
        })

        let releasePoll
        const pollGate = new Promise((r) => {
          releasePoll = r
        })
        await fPage.route('**/api/v1/flash-sales/requests/*', async (route) => {
          await pollGate
          await route.continue().catch(() => {})
        })

        await fPage.getByRole('button', { name: '参与抢购' }).click()
        await expect(fPage.getByRole('alert').filter({ hasText: '重试原操作' })).toBeVisible()
        await fPage.reload()
        const retryRespP = fPage.waitForResponse((r) => r.url().endsWith(`/api/v1/flash-sales/${act1}/purchase`))
        await fPage.getByRole('button', { name: '重试原操作' }).click()
        const retryResp = await retryRespP
        assert.equal(seenKeys.length, 2)
        assert.equal(seenKeys[0], seenKeys[1], 'Reload retry must reuse exact persisted Idempotency-Key')
        if (retryResp.status() === 202) {
          await expect(fPage.getByText(/尚未确认落单/)).toBeVisible()
          await shot('bt3-demo-10-flash-202-polling', fPage)
        }
        releasePoll()
        await fPage.unroute('**/api/v1/flash-sales/requests/*')
        await fPage.unroute(`**/api/v1/flash-sales/${act1}/purchase`)

        await expect(fPage.getByText('抢购成功，订单已生成')).toBeVisible({ timeout: 30000 })
        await shot('bt3-demo-11-flash-succeeded', fPage)
        await fPage.getByRole('link', { name: '查看抢购订单' }).click()
        await fPage.getByRole('button', { name: '模拟支付（测试）' }).click()
        await expect(fPage.getByRole('status').filter({ hasText: '已支付' })).toBeVisible()
        await shot('bt3-demo-12-flash-paid', fPage)

        // Activity 2: purchase -> polling -> cancel -> stock returned via Order->Inventory RabbitMQ + LOCAL_CELERY Redis Lua
        const act2 = openTwo[1].uid
        const beforeAvail = openTwo[1].available
        await fPage.goto(`/flash-sales/${act2}`)
        await fPage.getByRole('button', { name: '参与抢购' }).click()
        await expect(fPage.getByText('抢购成功，订单已生成')).toBeVisible({ timeout: 30000 })
        await fPage.getByRole('link', { name: '查看抢购订单' }).click()
        await fPage.getByRole('button', { name: '取消订单', exact: true }).click()
        await fPage.getByRole('dialog').getByRole('button', { name: '确认取消' }).click()
        await expect(fPage.getByRole('status').filter({ hasText: '已取消' })).toBeVisible()

        for (let i = 0; i < 25; i++) {
          const cur = await getJson(`/api/v1/flash-sales/${act2}`)
          if (cur.available === beforeAvail && cur.reserved === 0) break
          await new Promise((r) => setTimeout(r, 250))
        }
        const afterAct2 = await getJson(`/api/v1/flash-sales/${act2}`)
        assert.equal(afterAct2.available, beforeAvail)
        assert.equal(afterAct2.reserved, 0)
      } finally {
        await flashCtx.close()
      }
    } finally {
      const flashOff = bt3DemoCmd('flash-off')
      assert.equal(flashOff.flash_capabilities.test_purchases, false)
    }
  })

  // Wait briefly for async CommitReservation / ReleaseReservation settlements to converge, then run full reconciliation!
  await new Promise((r) => setTimeout(r, 1500))
  const finalRec = bt3DemoCmd('reconcile')
  assert.equal(finalRec.ok, true, `Snapshot reconciliation failed: ${JSON.stringify(finalRec.errors)}`)
  assert.equal(finalRec.projections_reconcile.ok, true, 'Projections reconcile failed')
  assert.equal(finalRec.order_saga_reconcile.ok, true, 'Order/Saga reconcile failed')
  report.final_reconciliation = {
    ok: finalRec.ok,
    projections_reconcile: finalRec.projections_reconcile,
    order_saga_reconcile: finalRec.order_saga_reconcile,
    conservation: finalRec.conservation,
    relations: finalRec.relations,
  }

  assert.deepEqual(jsErrors, [], `Unexpected browser JS errors: ${jsErrors.join('; ')}`)
  report.passed = true
} catch (err) {
  report.error = String(err?.stack ?? err)
  await shot('99-bt3-demo-failure').catch(() => {})
  process.exitCode = 1
  console.error(report.error)
} finally {
  if (tempFavoriteUid && buyerAuthHeaders) {
    await api.delete(`/api/v1/favorites/${tempFavoriteUid}`, { headers: buyerAuthHeaders }).catch(() => {})
  }
  bt3DemoCmd('flash-off')
  report.javascript_errors = jsErrors
  writeFileSync(resolve(outDir, 'bt3-browser-acceptance.json'), JSON.stringify(report, null, 2) + '\n')
  await context.close()
  await browser.close()
  await api.dispose()
}

console.log(`BT3 Demo Browser Acceptance finished: checks=${report.checks.length}, passed=${report.passed}`)
