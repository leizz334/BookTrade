<script setup lang="ts">
import { computed, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { ShoppingBag } from 'lucide-vue-next'
import type { Listing } from '../api/market'
import { orders } from '../api/orders'
import { useAuth } from '../stores/auth'
import { useAction } from '../lib/resource'
import { formatCents, MAX_UNITS } from '../lib/market'
import { orderKey, releaseOrderKey, totalCents } from '../lib/orders'

const props = defineProps<{ listing: Listing }>()
const auth = useAuth()
const route = useRoute()
const router = useRouter()
const quantity = ref<number | ''>(1)
const valid = computed(() => typeof quantity.value === 'number' && Number.isInteger(quantity.value) && quantity.value >= 1 && quantity.value <= MAX_UNITS)
const amount = computed(() => valid.value ? formatCents(totalCents(props.listing.price_cents, Number(quantity.value))) : '—')
const { perform, actionBusy, actionIssue } = useAction({ inlineError: true })
async function purchase() {
  const buyer = auth.profile?.uid
  if (!valid.value || !buyer || buyer === props.listing.seller_uid) return
  const listing = props.listing.uid
  const units = Number(quantity.value)
  const key = orderKey(buyer, listing, units)
  const result = await perform(() => orders.create({ listing_uid: listing, quantity: units }, key), '订单已提交')
  if (!result.ok) return
  if (result.result.status === 'PROCESSING') {
    // Keep the local idempotency key until OrderDetailView observes confirmation or terminal failure.
    await router.push({
      name: 'order',
      params: { uid: result.result.uid },
      query: { pending_listing: listing, pending_units: String(units) },
    })
    return
  }
  await router.push({ name: 'order', params: { uid: result.result.uid } })
  if (router.currentRoute.value.params.uid === result.result.uid) releaseOrderKey(buyer, listing, units)
}
</script>

<template>
  <div class="checkout-box">
    <p v-if="auth.profile?.uid === listing.seller_uid" class="muted">这是你发布的商品，可在卖家中心管理。</p>
    <RouterLink v-else-if="!auth.authenticated" class="button" :to="{ name: 'login', query: { next: route.fullPath } }">登录后购买</RouterLink>
    <form v-else class="checkout-form" @submit.prevent="purchase">
      <div>
        <label for="purchase-quantity">购买数量</label>
        <input id="purchase-quantity" v-model.number="quantity" class="input" type="number" min="1" :max="MAX_UNITS" step="1" required :disabled="actionBusy" />
      </div>
      <div class="checkout-estimate"><span class="muted">预计金额</span><strong>{{ amount }}</strong></div>
      <button class="button" type="submit" :disabled="!valid || actionBusy"><ShoppingBag :size="18" /> {{ actionBusy ? '正在提交…' : '提交订单' }}</button>
      <p v-if="actionIssue" class="error-line checkout-feedback" role="alert">{{ actionIssue }}</p>
    </form>
  </div>
</template>
