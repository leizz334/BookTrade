<script setup lang="ts">
import { computed, watch } from 'vue'
import { ArrowUpRight, ShoppingBag } from 'lucide-vue-next'
import { useRoute, useRouter } from 'vue-router'
import { orders } from '../api/orders'
import { formatCents } from '../lib/market'
import { orderStatus, totalCents } from '../lib/orders'
import { useResource } from '../lib/resource'
import PagerNav from '../components/PagerNav.vue'
import ResourceState from '../components/ResourceState.vue'

const route = useRoute()
const router = useRouter()
// Matches MAX_ORDER_PAGE in the OpenAPI parameter contract.
const page = computed(() => {
  const value = Number(route.query.page)
  return Number.isSafeInteger(value) && value > 0 ? Math.min(value, 10_000) : 1
})
const { data, busy, issue, reload } = useResource((signal) => orders.mine(page.value, signal))
watch(page, () => { void reload() }, { immediate: true })
function goto(value: number) { void router.push({ name: 'orders', query: value > 1 ? { page: value } : {} }) }
</script>

<template>
  <section class="shell page-space">
    <header class="page-heading"><p class="eyebrow mb-3">交易记录</p><h1>我的订单</h1></header>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="这一页没有订单。" @retry="reload">
      <ul class="orders-list">
        <li v-for="order in data?.items" :key="order.uid" class="order-row">
          <span class="order-icon" aria-hidden="true"><ShoppingBag :size="22" /></span>
          <div>
            <strong>{{ order.item?.book_title ?? '库存确认中…' }}</strong>
            <span v-if="order.flash_activity_uid" class="book-language ml-2">抢购订单</span>
            <p class="muted">
              {{ order.item ? `共 ${order.item.quantity} 件 · ` : '' }}{{ new Date(order.created_at).toLocaleString('zh-CN') }}
            </p>
          </div>
          <span class="status-pill" :data-state="order.status">{{ orderStatus[order.status] }}</span>
          <strong>{{ order.item ? formatCents(totalCents(order.item.unit_price_cents, order.item.quantity)) : '—' }}</strong>
          <RouterLink :to="{ name: 'order', params: { uid: order.uid } }" class="text-action" :aria-label="'查看《' + (order.item?.book_title ?? '处理中') + '》订单'">查看详情 <ArrowUpRight :size="16" /></RouterLink>
        </li>
      </ul>
      <template #empty><RouterLink class="button" to="/market">去二手书市</RouterLink></template>
    </ResourceState>
    <PagerNav v-if="data && (page > 1 || data.has_next)" :page="page" :next="data.has_next" :busy="busy" @change="goto" />
  </section>
</template>
