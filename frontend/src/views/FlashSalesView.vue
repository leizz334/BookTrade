<script setup lang="ts">
import { computed, onScopeDispose, ref, watch } from 'vue'
import { sales } from '../api/discovery'
import { useSaleClock } from '../lib/flashDisplay'
import { useResource } from '../lib/resource'
import FlashSaleCard from '../components/FlashSaleCard.vue'
import PagerNav from '../components/PagerNav.vue'
import ResourceState from '../components/ResourceState.vue'
const page = ref(1)
const { data, issue, busy, reload } = useResource(async (signal) => {
  const [activities, features] = await Promise.all([sales.list(page.value, signal), sales.features(signal)])
  return { activities, features }
})
const now = useSaleClock(computed(() => data.value?.activities.items[0]?.server_time))
watch(page, () => void reload(), { immediate: true })
const refresh = window.setInterval(() => { if (!document.hidden && !busy.value) void reload() }, 15000)
onScopeDispose(() => clearInterval(refresh))
</script>

<template>
  <section class="shell page-space">
    <header class="page-heading"><p class="eyebrow mb-3">活动书单</p><h1>限时抢购</h1><p class="muted mt-3">好书限时好价，每个账号每场限购一件。</p></header>
    <p v-if="data && !data.features.test_purchases" class="checkout-box mb-5" role="status">当前环境未开放抢购，仅可浏览活动。活动时间以服务端为准。</p>
    <ResourceState :busy="busy && !data" :issue="issue" :empty="!data?.activities.items.length" empty-text="暂无活动。" @retry="reload">
      <ul class="flash-grid"><FlashSaleCard v-for="activity in data?.activities.items" :key="activity.uid" :activity="activity" :now="now" :enabled="!!data?.features.test_purchases" /></ul>
    </ResourceState>
    <p v-if="data" class="muted mt-5 text-sm">库存每 15 秒刷新；已受理不代表落单，最终结果以服务端订单确认为准。</p>
    <PagerNav v-if="data && (page > 1 || data.activities.has_next)" :page="page" :next="data.activities.has_next" :busy="busy" @change="page = $event" />
  </section>
</template>
