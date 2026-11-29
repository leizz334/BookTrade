<script setup lang="ts">
import { ref, watch } from 'vue'
import { sales } from '../api/discovery'
import { formatCents } from '../lib/market'
import { useResource } from '../lib/resource'
import PagerNav from '../components/PagerNav.vue'
import ResourceState from '../components/ResourceState.vue'
const page = ref(1)
const { data, issue, busy, reload } = useResource(async (signal) => {
  const [activities, features] = await Promise.all([sales.list(page.value, signal), sales.features(signal)])
  return { activities, features }
})
watch(page, () => void reload(), { immediate: true })
</script>

<template>
  <section class="shell page-space">
    <header class="page-heading"><p class="eyebrow mb-3">活动书单</p><h1>限时抢购</h1></header>
    <p v-if="data && !data.features.test_purchases" class="muted mb-5">当前环境未开放抢购。</p>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.activities.items.length" empty-text="暂无活动。" @retry="reload">
      <ul class="orders-list">
        <li v-for="activity in data?.activities.items" :key="activity.uid" class="checkout-box grid gap-2">
          <strong>限时价 {{ formatCents(activity.price_cents) }}</strong>
          <span class="muted">{{ new Date(activity.starts_at).toLocaleString('zh-CN') }} 至 {{ new Date(activity.ends_at).toLocaleString('zh-CN') }} · {{ activity.status }}</span>
          <RouterLink class="text-action" :to="{ name: 'flash-detail', params: { uid: activity.uid } }">查看活动详情</RouterLink>
        </li>
      </ul>
    </ResourceState>
    <PagerNav v-if="data && (page > 1 || data.activities.has_next)" :page="page" :next="data.activities.has_next" :busy="busy" @change="page = $event" />
  </section>
</template>
