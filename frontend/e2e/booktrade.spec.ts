import { createHmac, randomUUID } from 'node:crypto'
import { execFileSync } from 'node:child_process'
import { mkdirSync, readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { expect, test, type Page } from '@playwright/test'

interface Actor { email: string; password: string; uid: string }
interface Fixture {
  prefix: string
  signup: { email: string; username: string }
  seller: Actor
  buyer: Actor
  admin: Actor
  tag: string
  books: { uid: string; title: string }[]
  featured: string[]
}

function fixture() {
  return JSON.parse(readFileSync('.e2e-fixture.json', 'utf8')) as Fixture
}

test.beforeEach(async ({ request }) => {
  const seed = fixture().books[0]
  const response = await request.get('/api/v1/books/' + seed!.uid)
  expect(response.ok(), 'The browser suite requires the matching isolated booktrade_test fixture.').toBe(true)
})

function queuedLink(data: Fixture, kind: 'verify' | 'password-reset-confirm') {
  const python = process.env.BOOKTRADE_FIXTURE_PYTHON
  if (!python) throw new Error('Set BOOKTRADE_FIXTURE_PYTHON to the existing BookTrade Conda Python.')
  return execFileSync(python, [
    '-s', '-m', 'dotenv', '-f', '.env.test', 'run', '--no-override', '--',
    python, '-s', '-m', 'frontend.e2e.fixtures', 'email-link', '--kind', kind,
  ], { cwd: '..', env: { ...process.env, REDIS_KEY_PREFIX: data.prefix }, encoding: 'utf8' }).trim()
}

async function signIn(page: Page, actor: Pick<Actor, 'email' | 'password'>, next = '/') {
  await page.goto('/login?' + new URLSearchParams({ next }))
  await page.getByLabel('邮箱', { exact: true }).fill(actor.email)
  await page.getByLabel('密码', { exact: true }).fill(actor.password)
  await page.getByRole('button', { name: '登录', exact: true }).click()
}

async function proof(page: Page, name: string) {
  const dir = process.env.BOOKTRADE_SCREENSHOTS
  if (!dir) return
  mkdirSync(dir, { recursive: true })
  await expect(page.locator('.p-toast-message')).toHaveCount(0, { timeout: 6000 })
  await page.screenshot({ path: resolve(dir, name + '.jpg'), type: 'jpeg', quality: 86, fullPage: true, animations: 'disabled' })
}

test('registration, queued email navigation, logout and password reset', async ({ page }) => {
  const data = fixture()
  const password = data.buyer.password
  await page.goto('/signup')
  await page.getByLabel('名', { exact: true }).fill('小溪')
  await page.getByLabel('姓', { exact: true }).fill('林')
  await page.getByLabel('用户名', { exact: true }).fill(data.signup.username)
  await page.getByLabel('邮箱', { exact: true }).fill(data.signup.email)
  await page.getByLabel('新密码', { exact: true }).fill(password)
  await page.getByRole('button', { name: '注册账号' }).click()
  await expect(page.getByRole('status').filter({ hasText: '账号已创建' })).toBeVisible()
  await signIn(page, { email: data.signup.email, password })
  await expect(page.getByRole('alert').filter({ hasText: '请先验证邮箱' })).toBeVisible()

  const verifyUrl = queuedLink(data, 'verify')
  expect(new URL(verifyUrl).origin).toBe(new URL(page.url()).origin)
  await page.goto(verifyUrl)
  await expect(page.getByRole('status').filter({ hasText: '邮箱验证成功' })).toBeVisible()
  await expect(page).toHaveURL(/\/verify$/)
  await signIn(page, { email: data.signup.email, password }, '/orders')
  await expect(page.getByRole('heading', { name: '我的订单' })).toBeVisible()
  await page.reload()
  await expect(page.getByRole('heading', { name: '我的订单' })).toBeVisible()
  await page.goto('/logout')
  await page.getByRole('button', { name: '确认退出' }).click()
  await expect(page).toHaveURL(/\/$/)

  await page.goto('/forgot')
  await page.getByLabel('邮箱').fill(data.signup.email)
  await page.getByRole('button', { name: '发送重置链接' }).click()
  await expect(page.getByRole('status').filter({ hasText: '请检查邮箱' })).toBeVisible()
  await page.goto(queuedLink(data, 'password-reset-confirm'))
  const nextPassword = password + '-new'
  await page.getByLabel('新密码', { exact: true }).fill(nextPassword)
  await page.getByLabel('确认新密码', { exact: true }).fill(nextPassword)
  await page.getByRole('button', { name: '更新密码' }).click()
  await expect(page).toHaveURL(/\/login$/)
  await signIn(page, { email: data.signup.email, password: nextPassword }, '/seller')
  await expect(page.getByRole('heading', { name: '我的商品' })).toBeVisible()
  await page.goto('/seller/tags')
  await expect(page).toHaveURL(/\/seller$/)
})

test('real catalog, mobile navigation, connection failure and login throttling', async ({ page }) => {
  const data = fixture()
  const featured = data.books.at(-1)!
  await page.goto('/')
  await expect(page.getByRole('heading', { level: 1 })).toContainText('下一位读者')
  await expect(page.locator('.book-grid').getByText(featured.title, { exact: true }).first()).toBeVisible()
  await expect(page.locator('.market-home .listing-card').first()).toBeVisible()
  await expect(page.getByRole('img', { name: /暖阳/ })).toBeVisible()
  await proof(page, '01-home-desktop')

  await page.setViewportSize({ width: 390, height: 844 })
  await page.getByRole('button', { name: '打开导航' }).click()
  await expect(page.getByRole('navigation', { name: '主导航' }).getByRole('link', { name: '探寻书目' })).toBeVisible()
  await page.getByRole('button', { name: '关闭导航' }).click()
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(390)
  await proof(page, '02-home-mobile')
  for (const width of [320, 768, 1024]) {
    await page.setViewportSize({ width, height: 844 })
    const layout = await page.locator('.hero-title').evaluate((heading) => {
      const bounds = heading.getBoundingClientRect()
      const lines = [...heading.querySelectorAll('.hero-line')].map((line) => ({
        left: line.clientWidth, right: line.scrollWidth,
      }))
      return { width: document.documentElement.scrollWidth, headingWidth: bounds.width, lines }
    })
    expect(layout.width).toBe(width)
    expect(layout.headingWidth).toBeGreaterThan(0)
    expect(layout.lines).toHaveLength(2)
    for (const line of layout.lines) expect(line.right).toBeLessThanOrEqual(line.left)
  }
  await page.setViewportSize({ width: 390, height: 844 })

  await page.getByLabel('搜索书名或作者').fill(featured.title)
  await page.getByRole('button', { name: '搜索书目' }).click()
  await expect(page).toHaveURL(/\/books\?q=/)
  await page.getByRole('link', { name: new RegExp(featured.title) }).click()
  await expect(page.getByRole('heading', { name: featured.title, level: 1 })).toBeVisible()

  await page.route('**/api/v1/books/**', async (route) => route.abort('internetdisconnected'))
  await page.reload()
  await expect(page.getByText('连接失败或请求超时', { exact: false })).toBeVisible()
  await page.unroute('**/api/v1/books/**')
  await page.getByRole('button', { name: /重试/ }).click()
  await expect(page.getByRole('heading', { name: featured.title, level: 1 })).toBeVisible()
  await page.getByRole('link', { name: '登录', exact: true }).first().click()
  const email = 'limit-' + data.signup.email
  await page.getByLabel('邮箱', { exact: true }).fill(email)
  for (let attempt = 0; attempt < 9; attempt++) {
    await page.getByLabel('密码', { exact: true }).fill(data.buyer.password)
    const response = page.waitForResponse((res) => res.url().endsWith('/api/v1/auth/login'))
    await page.getByRole('button', { name: '登录', exact: true }).click()
    const actual = await response
    expect(actual.status()).toBe(attempt < 8 ? 401 : 429)
    if (attempt === 8) expect(Number(actual.headers()['retry-after'])).toBeGreaterThan(0)
  }
  await expect(page.getByRole('alert').filter({ hasText: '操作太频繁' })).toBeVisible()
})

test('seller inventory, buyer rejection, checkout, cancel and signed payment', async ({ page, browser }) => {
  const data = fixture()
  const book = data.books[0]!
  await signIn(page, data.seller, '/seller')
  await expect(page.getByRole('heading', { name: '我的商品' })).toBeVisible()
  await page.getByRole('button', { name: '发布商品' }).click()
  const editor = page.getByRole('dialog')
  await editor.getByLabel('书目编号').fill(book.uid)
  await editor.getByLabel('价格（元）').fill('37.60')
  await editor.getByLabel('初始库存').fill('3')
  const adding = page.waitForResponse((response) => response.url().endsWith('/api/v1/listings/') && response.request().method() === 'POST')
  await editor.getByRole('button', { name: '确认上架' }).click()
  const created = await adding
  expect(created.status()).toBe(201)
  const listing = (await created.json()).uid as string
  const row = page.getByRole('row', { name: new RegExp(book.title) })
  await expect(row.getByText('¥37.60')).toBeVisible()
  await row.getByRole('button', { name: '改价' }).click()
  await editor.getByLabel('价格（元）').fill('39.60')
  await editor.getByRole('button', { name: '确认提交' }).click()
  await expect(row.getByText('¥39.60')).toBeVisible()
  await row.getByRole('button', { name: '补货' }).click()
  await editor.getByLabel('补货数量').fill('2')
  await editor.getByRole('button', { name: '确认提交' }).click()
  await expect(row.getByRole('cell', { name: '5', exact: true })).toBeVisible()
  await row.getByRole('button', { name: '调整' }).click()
  await editor.getByLabel('库存变动（有符号整数）').fill('-1')
  await editor.getByRole('button', { name: '确认提交' }).click()
  await expect(row.getByRole('cell', { name: '4', exact: true })).toBeVisible()
  await row.getByRole('button', { name: '补货' }).click()
  await editor.getByLabel('补货数量').fill('1')
  await editor.getByRole('button', { name: '确认提交' }).click()
  await expect(row.getByRole('cell', { name: '5', exact: true })).toBeVisible()
  await proof(page, '03-seller-dashboard')

  const buyerContext = await browser.newContext({ baseURL: new URL(page.url()).origin, locale: 'zh-CN' })
  try {
    const buyer = await buyerContext.newPage()
    await signIn(buyer, data.buyer, '/market')
    await buyer.getByLabel('商品编号或链接').fill(listing)
    await buyer.getByRole('button', { name: '查看商品' }).click()
    await expect(buyer.getByRole('heading', { name: book.title, level: 1 })).toBeVisible()
    await expect(buyer.getByRole('button', { name: '下架' })).toHaveCount(0)
    await buyer.getByLabel('购买数量').fill('6')
    await buyer.getByRole('button', { name: '提交订单' }).click()
    await expect(buyer.getByRole('alert').filter({ hasText: '库存不足' })).toBeVisible()
    await buyer.getByLabel('购买数量').fill('2')
    const onOrder = buyer.waitForResponse((response) => response.url().endsWith('/api/v1/orders/') && response.request().method() === 'POST')
    await buyer.getByRole('button', { name: '提交订单' }).click()
    const pending = await onOrder
    expect(pending.status()).toBe(201)
    expect(pending.request().headers()['idempotency-key']).toMatch(/^[0-9a-f-]{36}$/)
    const pendingData = await pending.json()
    expect(pendingData.item.total_cents).toBe(7920)
    await expect(buyer.getByRole('status').filter({ hasText: '待支付' })).toBeVisible()
    await expect(buyer.getByText('¥79.20')).toBeVisible()
    await proof(buyer, '04-order-pending')

    const stock = async () => {
      const result = await buyer.request.get('/api/v1/listings/' + listing)
      expect(result.ok()).toBe(true)
      return (await result.json()).stock
    }
    expect(await stock()).toBe(3)
    await page.goto('/orders/' + pendingData.uid)
    await expect(page.getByRole('alert').filter({ hasText: '你没有执行此操作的权限' })).toBeVisible()
    await buyer.getByRole('button', { name: '取消订单' }).click()
    await buyer.getByRole('dialog').getByRole('button', { name: '确认取消' }).click()
    await expect(buyer.getByRole('status').filter({ hasText: '已取消' })).toBeVisible()
    expect(await stock()).toBe(5)

    await buyer.goto('/listings/' + listing)
    const paying = buyer.waitForResponse((response) => response.url().endsWith('/api/v1/orders/') && response.request().method() === 'POST')
    await buyer.getByRole('button', { name: '提交订单' }).click()
    const payable = await (await paying).json()
    const dataToSign = { order_uid: String(payable.uid), txn_id: randomUUID(), amount_cents: 3960 }
    const callback = '/api/v1/orders/payments/simulated'
    const token = await buyer.evaluate(() => JSON.parse(sessionStorage.getItem('booktrade.session.v1') ?? '{}').access_token as string)
    expect(token).toBeTruthy()
    const rejected = await buyer.request.post(callback, {
      data: dataToSign, headers: { Authorization: 'Bearer ' + token },
    })
    expect(rejected.status()).toBe(401)
    expect((await rejected.json()).error_code).toBe('invalid_payment_signature')
    const serverSecret = process.env.SIMULATED_PAYMENT_SECRET
    if (!serverSecret) throw new Error('Set the temporary payment signing secret in the API and test runner only.')
    const signature = createHmac('sha256', serverSecret)
      .update(Object.values(dataToSign).join(':')).digest('hex')
    const result = await buyer.request.post(callback, { data: dataToSign, headers: { 'X-Simulated-Payment-Signature': signature } })
    expect(result.ok()).toBe(true)
    await buyer.getByRole('button', { name: '刷新订单状态' }).click()
    await expect(buyer.getByRole('status').filter({ hasText: '已支付' })).toBeVisible()
    await expect(buyer.getByRole('button', { name: '取消订单' })).toHaveCount(0)
    expect(await stock()).toBe(4)
    await buyer.goto('/orders')
    await expect(buyer.getByRole('heading', { name: '我的订单' })).toBeVisible()
    await expect(buyer.getByText('已取消', { exact: true })).toBeVisible()
    await expect(buyer.getByText('已支付', { exact: true })).toBeVisible()
    await page.goto('/seller')
    await row.getByRole('button', { name: '下架' }).click()
    await page.getByRole('dialog').getByRole('button', { name: '确认下架' }).click()
    await expect(row.getByText('已下架')).toBeVisible()
    expect((await buyer.request.get('/api/v1/listings/' + listing)).status()).toBe(404)
  } finally { await buyerContext.close() }
})


test('book creation, review edits and administrator tag lifecycle', async ({ page }) => {
  const data = fixture()
  const title = '前端验证书目 ' + data.signup.username
  await signIn(page, data.admin, '/seller/books')
  await expect(page.getByRole('heading', { name: '我的书目' })).toBeVisible()
  await page.getByRole('button', { name: '添加书目' }).click()
  const editor = page.getByRole('dialog')
  for (const [label, value] of [
    ['书名', title], ['作者', '测试作者'], ['出版社', '测试出版社'], ['语言', 'zh'], ['出版日期', '2024-06-12'],
  ]) await editor.getByLabel(label, { exact: true }).fill(value)
  await editor.getByRole('button', { name: '保存书目' }).click()
  await page.getByRole('link', { name: title }).click()
  await expect(page.getByRole('heading', { name: title })).toBeVisible()
  const detail = page.url()
  await page.getByRole('button', { name: '编辑书目' }).click()
  await editor.getByLabel('总页数').fill('181')
  await editor.getByRole('button', { name: '保存书目' }).click()
  await expect(page.getByText('181 页')).toBeVisible()

  const review = '隔离浏览器测试书评'
  await page.getByRole('button', { name: '写书评' }).click()
  await editor.getByLabel('我的读后感').fill(review)
  await editor.getByRole('button', { name: '保存书评' }).click()
  let card = page.locator('article').filter({ hasText: review })
  await expect(card).toBeVisible()
  await card.getByRole('button', { name: '编辑' }).click()
  await editor.getByLabel('我的读后感').fill(review + '已更新')
  await editor.getByLabel('评分').selectOption('4')
  await editor.getByRole('button', { name: '保存书评' }).click()
  card = page.locator('article').filter({ hasText: review + '已更新' })
  await expect(card.getByText('4 / 5')).toBeVisible()
  await card.getByRole('button', { name: '删除' }).click()
  await editor.getByRole('button', { name: '删除书评' }).click()
  await expect(page.getByText('还没有人写下读后感')).toBeVisible()

  await page.goto('/seller/tags')
  await page.getByRole('button', { name: '添加标签' }).click()
  await editor.getByLabel('标签名称').fill(data.tag)
  await editor.getByRole('button', { name: '保存标签' }).click()
  await expect(page.getByText(data.tag, { exact: true })).toBeVisible()
  await page.goto(detail)
  await page.getByRole('button', { name: '关联标签' }).click()
  await editor.getByLabel('可选标签').selectOption(data.tag)
  await editor.getByRole('button', { name: '关联标签' }).click()
  await expect(page.locator('.detail-summary').getByText(data.tag, { exact: true })).toBeVisible()
  await page.goto('/seller/tags')
  const tagRow = page.locator('li').filter({ hasText: data.tag })
  await tagRow.getByRole('button', { name: '编辑' }).click()
  await editor.getByLabel('标签名称').fill(data.tag + '-更新')
  await editor.getByRole('button', { name: '保存标签' }).click()
  await expect(tagRow.getByText(data.tag + '-更新')).toBeVisible()
  await tagRow.getByRole('button', { name: '删除' }).click()
  await editor.getByRole('button', { name: '删除标签' }).click()
  await expect(tagRow).toHaveCount(0)

  await page.goto(detail)
  await expect(page.getByRole('heading', { name: title })).toBeVisible()
  await expect(page.getByText(data.tag, { exact: false })).toHaveCount(0)
  await page.getByRole('button', { name: '删除', exact: true }).click()
  await editor.getByRole('button', { name: '删除书目' }).click()
  await expect(page).toHaveURL(/\/books$/)
  await page.goto(detail)
  await expect(page.getByRole('alert').filter({ hasText: '这本书已不存在' })).toBeVisible()
})


test('public book and listing pages link to each other and filter by real stock', async ({ page }) => {
  const data = fixture()
  const book = data.books.at(-1)!
  await page.goto('/books/' + book.uid)
  await expect(page.getByRole('heading', { level: 1, name: book.title })).toBeVisible()
  const related = page.locator('#book-offers .listing-card')
  await expect(related).toHaveCount(1)
  await expect(related.first()).toContainText('可售 5 件')
  await page.getByRole('link', { name: '全部报价' }).click()
  await expect(page).toHaveURL(new RegExp('book_uid=' + book.uid))
  await page.getByLabel('库存', { exact: true }).selectOption('sold_out')
  await page.getByRole('button', { name: '搜索', exact: true }).click()
  await expect(page.getByText('没有找到符合条件的在售商品。')).toBeVisible()
  await page.getByRole('button', { name: '重置' }).click()
  await page.locator('.listing-card').click()
  await expect(page.getByRole('heading', { level: 1, name: book.title })).toBeVisible()
  await expect(page.getByRole('link', { name: '登录后购买' })).toBeVisible()
  await expect(page.getByRole('button', { name: '下架' })).toHaveCount(0)
  await page.getByRole('link', { name: '查看书目和书评' }).click()
  await expect(page).toHaveURL(new RegExp('/books/' + book.uid + '$'))
})

test('flash lost reply, reload, real results, payment, cancellation and discovery', async ({ page, browser }) => {
  const data = fixture() as Fixture & { activities: [string, string] }
  const [first, second] = data.activities
  const python = process.env.BOOKTRADE_FIXTURE_PYTHON!
  const drain = (activity: string) => execFileSync(python, [
    '-m', 'dotenv', '-f', '.env.test', 'run', '--no-override', '--', python,
    '-m', 'frontend.e2e.fixtures', 'drain', '--activity', activity,
  ], { cwd: '..', env: { ...process.env, REDIS_KEY_PREFIX: data.prefix }, encoding: 'utf8' })
  await page.goto('/flash-sales')
  await expect(page.getByRole('link', { name: '查看活动详情' }).first()).toBeVisible()
  await signIn(page, data.buyer, '/flash-sales/' + first)
  await expect(page.getByText(/距离结束/)).toBeVisible()
  const keys: string[] = []
  await page.route('**/api/v1/flash-sales/' + first + '/purchase', async (route) => {
    keys.push((await route.request().allHeaders())['idempotency-key']!)
    const accepted = await route.fetch()
    expect(accepted.status()).toBe(202)
    if (keys.length === 1) await route.abort('connectionreset')
    else await route.fulfill({ response: accepted })
  })
  await page.getByRole('button', { name: '参与抢购' }).click()
  await expect(page.getByRole('alert').filter({ hasText: '重试原操作' })).toBeVisible()
  await page.reload()
  await page.getByRole('button', { name: '重试原操作' }).click()
  await expect(page.getByText(/尚未确认落单/)).toBeVisible()
  expect(keys).toEqual([keys[0], keys[0]])
  await expect(page.getByText('抢购成功，订单已生成')).toHaveCount(0)
  await page.reload()
  await expect(page.getByText(/尚未确认落单/)).toBeVisible()
  await page.getByRole('link', { name: '打开结果页' }).click()
  await expect(page.getByRole('heading', { name: '抢购结果' })).toBeVisible()
  const resultUrl = page.url()
  drain(first)
  await page.getByRole('link', { name: '查看抢购订单' }).click()
  await page.getByRole('button', { name: '模拟支付（测试）' }).click()
  await expect(page.getByRole('status').filter({ hasText: '已支付' })).toBeVisible()
  const other = await browser.newContext()
  try {
    const notBuyer = await other.newPage()
    await signIn(notBuyer, data.seller, new URL(resultUrl).pathname)
    await expect(notBuyer.getByText(/结果待核实/)).toBeVisible()
    await expect(notBuyer.getByRole('link', { name: '查看抢购订单' })).toHaveCount(0)
  } finally { await other.close() }
  await page.goto('/flash-sales/' + second)
  await page.getByRole('button', { name: '参与抢购' }).click()
  await expect(page.getByText(/尚未确认落单/)).toBeVisible()
  drain(second)
  await page.getByRole('link', { name: '查看抢购订单' }).click()
  await page.getByRole('button', { name: '取消订单', exact: true }).click()
  await page.getByRole('button', { name: '确认取消' }).click()
  await expect(page.getByRole('status').filter({ hasText: '已取消' })).toBeVisible()
  await page.goto('/books/' + data.books[0]!.uid)
  await page.getByRole('button', { name: '收藏此书' }).click()
  await expect(page.getByRole('button', { name: '已加入收藏' })).toBeDisabled()
  await page.goto('/favorites')
  await expect(page.getByRole('link', { name: new RegExp(data.books[0]!.title) })).toBeVisible()
  await page.getByRole('button', { name: '取消收藏' }).click()
  await expect(page.getByText('还没有收藏。')).toBeVisible()
  await page.goto('/popular')
  await expect(page.getByRole('heading', { name: '热门图书榜' })).toBeVisible()
  await page.getByRole('button', { name: '周榜' }).click()
  await expect(page.getByRole('link', { name: new RegExp(data.books[0]!.title) })).toBeVisible()
})
