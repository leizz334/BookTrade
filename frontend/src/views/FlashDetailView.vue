<script setup lang="ts">
import { computed, onScopeDispose, ref, shallowRef, watch } from 'vue'
import { useRoute } from 'vue-router'
import { sales, type FlashResult } from '../api/discovery'
import { market } from '../api/market'
import { formatCents } from '../lib/market'
import { countdown } from '../lib/orders'
import { useResource } from '../lib/resource'
import { readOperation, storageName, useFlashResult, type FlashOperation } from '../lib/flash'
import { useAuth } from '../stores/auth'
import ResourceState from '../components/ResourceState.vue'
import FlashResultPanel from '../components/FlashResultPanel.vue'

const route = useRoute()
const auth = useAuth()
const uid = computed(() => String(route.params.uid))
const name = computed(() => auth.profile ? storageName(auth.profile.uid, uid.value) : undefined)
const { data, issue, busy, reload } = useResource(async (signal) => {
  const [activity, features] = await Promise.all([sales.detail(uid.value, signal), sales.features(signal)])
  const listing = await market.detail(activity.listing_uid, signal).catch(() => undefined)
  return { activity, features, listing }
})
const op = shallowRef<FlashOperation>()
const first = shallowRef<FlashResult>()
const submitIssue = ref('')
const storageIssue = ref('')
const sending = ref(false)
const target = computed(() => first.value?.status === 'FAILED' ? undefined : op.value?.request)
const { result: polled, issue: pollIssue, checking, start } = useFlashResult(target)
const result = computed(() => polled.value ?? first.value)
const now = ref(Date.now())
const timer = window.setInterval(() => { now.value = Date.now() }, 1000)
const timing = computed(() => {
  const activity = data.value?.activity
  if (!activity) return ''
  if (Date.parse(activity.starts_at) > now.value) return '距离开始 ' + countdown(activity.starts_at, now.value)
  const left = countdown(activity.ends_at, now.value)
  return left ? '距离结束 ' + left : '活动时间已结束'
})
const enabled = computed(() => data.value?.features.test_purchases && data.value.activity.admission_mode === 'REDIS')
const open = computed(() => !!data.value && data.value.activity.uid === uid.value && data.value.activity.status === 'ACTIVE'
  && Date.parse(data.value.activity.starts_at) <= now.value && Date.parse(data.value.activity.ends_at) > now.value)
let submission: AbortController | undefined
onScopeDispose(() => { clearInterval(timer); submission?.abort() })
watch(uid, () => { void reload() }, { immediate: true })
watch(name, (key) => {
  submission?.abort()
  sending.value = false
  first.value = undefined
  op.value = undefined
  submitIssue.value = storageIssue.value = ''
  try { if (key) op.value = readOperation(localStorage, key) }
  catch { storageIssue.value = '无法读取浏览器中的原操作。请先通过原结果链接或订单核实。' }
}, { immediate: true })

async function purchase(reset = false) {
  const activity = data.value?.activity
  const key = name.value
  if (!activity || !key || !enabled.value || sending.value || storageIssue.value) return
  if (reset && result.value?.status !== 'FAILED') return
  if ((!op.value || reset) && !open.value) return
  const controller = new AbortController()
  submission = controller
  sending.value = true
  submitIssue.value = ''
  try {
    let operation = reset ? undefined : (op.value ?? readOperation(localStorage, key))
    operation ??= { key: crypto.randomUUID(), generation: activity.generation,
      body: { quantity: 1, expected_price_cents: activity.price_cents } }
    // Persist the operation before sending; a response can be lost after acceptance.
    localStorage.setItem(key, JSON.stringify(operation))
    op.value = operation
    first.value = undefined
    const reply = await sales.buy(activity.uid, operation.key, operation.generation, operation.body, controller.signal)
    if (controller.signal.aborted || key !== name.value) return
    const saved = { ...operation, request: reply.request_id }
    localStorage.setItem(key, JSON.stringify(saved))
    first.value = reply
    op.value = saved
  } catch {
    if (!controller.signal.aborted) submitIssue.value = '未能核实提交结果，请保留并重试原操作。'
  } finally { if (submission === controller) sending.value = false }
}
</script>

<template>
  <section class="shell page-space">
    <RouterLink class="text-action mb-6" to="/flash-sales">返回限时抢购</RouterLink>
    <ResourceState :busy="busy" :issue="issue" @retry="reload">
      <template v-if="data">
        <header class="page-heading"><p class="eyebrow mb-3">限时抢购 · {{ data.activity.status }}</p><h1>{{ data.listing?.book.title || '活动详情' }}</h1></header>
        <div class="checkout-box grid gap-3">
          <strong class="offer-price">{{ formatCents(data.activity.price_cents) }}</strong>
          <p>{{ timing }} · 每个账号限购一件</p>
          <p class="muted">活动库存 {{ data.activity.available }} / {{ data.activity.quota }}（结果以服务端确认为准）</p>
          <RouterLink class="text-action" :to="{ name: 'listing', params: { uid: data.activity.listing_uid } }">查看原商品</RouterLink>
          <p v-if="!enabled" role="status">此环境未开放抢购，仅可查看活动。</p>
          <RouterLink v-else-if="!auth.authenticated" class="button" :to="{ name: 'login', query: { next: route.fullPath } }">登录后抢购</RouterLink>
          <p v-else-if="storageIssue" class="error-line" role="alert">{{ storageIssue }}</p>
          <button v-else-if="!op" class="button" type="button" :disabled="!open || sending" @click="purchase()">参与抢购</button>
          <button v-else-if="!op.request" class="button button-outline" type="button" :disabled="sending" @click="purchase()">重试原操作</button>
          <button v-else-if="result?.status === 'FAILED' && open" class="button button-outline" type="button" :disabled="sending" @click="purchase(true)">开始新的尝试</button>
          <p v-if="submitIssue" class="error-line" role="alert">{{ submitIssue }}</p>
        </div>
        <FlashResultPanel v-if="op?.request" :result="result" :issue="pollIssue" :checking="checking" link @refresh="start" />
      </template>
    </ResourceState>
  </section>
</template>
