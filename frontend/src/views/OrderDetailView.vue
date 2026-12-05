<script setup lang="ts">
import { computed, onMounted, onScopeDispose, ref, watch } from 'vue'
import { ArrowLeft, RefreshCw } from 'lucide-vue-next'
import { useRoute } from 'vue-router'
import { sales } from '../api/discovery'
import { orders } from '../api/orders'
import { describeError } from '../api/errors'
import { formatCents } from '../lib/market'
import {
  countdown,
  MAX_PROCESSING_POLLS,
  nextProcessingPollMs,
  orderFailureMessage,
  orderStatus,
  releaseOrderKey,
  totalCents,
} from '../lib/orders'
import { useAction, useResource } from '../lib/resource'
import { useAuth } from '../stores/auth'
import ConfirmBox from '../components/ConfirmBox.vue'
import ResourceState from '../components/ResourceState.vue'

const route = useRoute()
const auth = useAuth()
const uid = computed(() => String(route.params.uid ?? ''))
const { data, busy, issue, reload } = useResource((signal) => orders.detail(uid.value, signal))
const { actionBusy, perform } = useAction()
const showCancel = ref(false)
const refreshing = ref(false)
const refreshIssue = ref('')
const pollExhausted = ref(false)
const now = ref(Date.now())
const left = computed(() => data.value ? countdown(data.value.expires_at, now.value) : '')
const isProcessing = computed(() => data.value?.status === 'PROCESSING')
const isFailed = computed(() => data.value?.status === 'FAILED')
const isPending = computed(() => data.value?.status === 'PENDING_PAYMENT')
const canCancel = computed(() => (isPending.value || isProcessing.value) && data.value?.buyer_uid === auth.profile?.uid)
const demoPay = ref(false)
onMounted(async () => { demoPay.value = (await sales.features().catch(() => undefined))?.test_purchases ?? false })
async function pay() {
  const result = await perform(() => sales.pay(uid.value), '测试支付已确认')
  if (result.ok) await refresh()
}
let clock: number | undefined
let poll: number | undefined
let processingTimer: number | undefined
let processingAttempts = 0
let revision = 0

function clearProcessingTimer() {
  if (processingTimer !== undefined) {
    window.clearTimeout(processingTimer)
    processingTimer = undefined
  }
}

function releasePendingCheckoutKeyIfSettled() {
  const buyer = auth.profile?.uid
  const listing = typeof route.query.pending_listing === 'string' ? route.query.pending_listing : ''
  const units = Number(route.query.pending_units)
  if (!buyer || !listing || !Number.isInteger(units) || units < 1) return
  if (data.value && data.value.status !== 'PROCESSING') {
    releaseOrderKey(buyer, listing, units)
  }
}

function scheduleProcessingPoll() {
  clearProcessingTimer()
  if (!isProcessing.value) return
  if (processingAttempts >= MAX_PROCESSING_POLLS) {
    pollExhausted.value = true
    return
  }
  const waitMs = nextProcessingPollMs(processingAttempts)
  processingAttempts += 1
  processingTimer = window.setTimeout(async () => {
    if (document.visibilityState === 'visible') {
      await refresh(true)
    }
    if (isProcessing.value) scheduleProcessingPoll()
  }, waitMs)
}

watch(uid, () => {
  revision++
  processingAttempts = 0
  pollExhausted.value = false
  clearProcessingTimer()
  showCancel.value = false
  refreshIssue.value = ''
  void reload()
}, { immediate: true })

watch(() => data.value?.status, (status) => {
  releasePendingCheckoutKeyIfSettled()
  if (status === 'PROCESSING') {
    scheduleProcessingPoll()
  } else {
    clearProcessingTimer()
    pollExhausted.value = false
  }
})

async function refresh(silent = false) {
  if (refreshing.value || busy.value || actionBusy.value) return
  const expected = revision
  refreshing.value = true
  if (!silent) {
    refreshIssue.value = ''
    pollExhausted.value = false
  }
  try {
    const order = await orders.detail(uid.value)
    if (revision === expected) {
      data.value = order
      refreshIssue.value = ''
      releasePendingCheckoutKeyIfSettled()
    }
  } catch (error) {
    if (!silent && revision === expected) refreshIssue.value = describeError(error).message
  } finally { refreshing.value = false }
}
onMounted(() => {
  clock = window.setInterval(() => { now.value = Date.now() }, 1000)
  poll = window.setInterval(() => {
    if (isPending.value && document.visibilityState === 'visible') void refresh(true)
  }, 8000)
})
onScopeDispose(() => { clearInterval(clock); clearInterval(poll); clearProcessingTimer(); revision++ })

async function cancel() {
  const expected = ++revision
  const result = await perform(() => orders.cancel(uid.value), '订单已取消')
  if (expected !== revision) return
  showCancel.value = false
  if (result.ok) data.value = result.result
  else void refresh()
}
</script>

<template>
  <section class="shell page-space">
    <RouterLink class="text-action mb-6" to="/orders"><ArrowLeft :size="16" /> 我的订单</RouterLink>
    <ResourceState :busy="busy" :issue="issue" @retry="reload">
      <div v-if="data" class="order-detail">
        <header class="section-heading">
          <div>
            <p class="eyebrow mb-2">订单详情</p>
            <h1>{{ data.item?.book_title ?? (isProcessing ? '正在确认库存…' : isFailed ? '下单未能完成' : '订单详情') }}</h1>
          </div>
          <span class="status-pill" :data-state="data.status" role="status">{{ orderStatus[data.status] }}</span>
        </header>
        <RouterLink v-if="data.flash_activity_uid" class="text-action" :to="{ name: 'flash-detail', params: { uid: data.flash_activity_uid } }">查看限时抢购活动</RouterLink>
        <p class="muted order-id">订单编号 {{ data.uid }}</p>
        <dl v-if="data.item" class="order-breakdown">
          <div><dt>下单单价</dt><dd>{{ formatCents(data.item.unit_price_cents) }}</dd></div>
          <div><dt>购买数量</dt><dd>{{ data.item.quantity }} 件</dd></div>
          <div><dt>订单总额</dt><dd class="offer-price">{{ formatCents(totalCents(data.item.unit_price_cents, data.item.quantity)) }}</dd></div>
          <div v-if="data.expires_at"><dt>支付截止</dt><dd>{{ new Date(data.expires_at).toLocaleString('zh-CN') }}</dd></div>
        </dl>
        <p v-if="isProcessing" class="checkout-box order-pending" role="status">
          <strong>订单正在确认库存</strong>
          <span class="muted">
            {{ pollExhausted ? '仍在等待服务端最终确认，请点击下方刷新订单状态。' : '请勿重复提交新订单，页面会自动刷新确认结果。' }}
          </span>
        </p>
        <p v-else-if="isFailed" class="error-line" role="alert">
          {{ orderFailureMessage(data.failure_code) }}
        </p>
        <p v-else-if="isPending" class="checkout-box order-pending">
          <strong>{{ left ? '剩余 ' + left : '已到支付截止时间' }}</strong>
          <span class="muted">{{ left ? '支付结果由服务端确认，页面会自动更新订单状态。' : '正在等待服务端更新订单状态。' }}</span>
        </p>
        <p v-if="refreshIssue" class="error-line" role="alert">{{ refreshIssue }}</p>
        <div class="flex gap-3 mt-5 flex-wrap">
          <button class="button button-outline" type="button" :disabled="refreshing || actionBusy" @click="refresh()"><RefreshCw :size="16" /> {{ refreshing ? '正在刷新…' : '刷新订单状态' }}</button>
          <button v-if="demoPay && isPending && canCancel && data.flash_activity_uid && left" class="button" type="button" :disabled="actionBusy" @click="pay">模拟支付（测试）</button>
          <button v-if="canCancel" class="button button-danger" type="button" :disabled="actionBusy" @click="showCancel = true">取消订单</button>
        </div>
      </div>
    </ResourceState>
    <ConfirmBox v-model="showCancel" title="取消这笔订单？" message="取消成功后，已占用的库存将返还给卖家。" action="确认取消" :busy="actionBusy" @confirm="cancel" />
  </section>
</template>
