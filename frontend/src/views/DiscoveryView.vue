<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { discovery, type RankWindow } from '../api/discovery'
import { useAction, useResource } from '../lib/resource'
import BookCard from '../components/BookCard.vue'
import PagerNav from '../components/PagerNav.vue'
import ResourceState from '../components/ResourceState.vue'
const route = useRoute()
const favorites = computed(() => route.name === 'favorites')
const period = ref<RankWindow>('day')
const page = ref(1)
const { data, issue, busy, reload } = useResource(async (signal) => favorites.value
  ? { favorites: await discovery.favorites(page.value, signal) }
  : { rank: await discovery.popular(period.value, signal) })
watch([favorites, period, page], () => void reload(), { immediate: true })
const { actionBusy, perform } = useAction()
async function remove(uid: string) {
  const result = await perform(() => discovery.remove(uid), '已取消收藏')
  if (result.ok) await reload()
}
</script>

<template>
  <section class="shell page-space">
    <header class="page-heading"><p class="eyebrow mb-3">阅读发现</p><h1>{{ favorites ? '我的收藏' : '热门图书榜' }}</h1></header>
    <div v-if="!favorites" class="flex gap-3 mb-5">
      <button class="button button-outline" type="button" :aria-pressed="period === 'day'" @click="period = 'day'">日榜</button>
      <button class="button button-outline" type="button" :aria-pressed="period === 'week'" @click="period = 'week'">周榜</button>
    </div>
    <ResourceState :busy="busy" :issue="issue || (data?.rank?.available === false ? '排行榜暂不可用，请稍后重试。' : '')"
      :empty="!(data?.rank?.items.length || data?.favorites?.items.length)" :empty-text="favorites ? '还没有收藏。' : '本周期暂无排行数据。'" @retry="reload">
      <ol v-if="data?.rank" class="book-grid discovery-grid">
        <li v-for="(item, index) in data.rank.items" :key="item.book.uid">
          <BookCard :book="item.book" /><p class="muted mt-2">第 {{ index + 1 }} 名 · 热度 {{ item.score }}</p>
        </li>
      </ol>
      <ul v-if="data?.favorites" class="book-grid discovery-grid">
        <li v-for="item in data.favorites.items" :key="item.book.uid">
          <BookCard :book="item.book" />
          <button class="button button-outline mt-2" type="button" :disabled="actionBusy" @click="remove(item.book.uid)">取消收藏</button>
        </li>
      </ul>
    </ResourceState>
    <PagerNav v-if="data?.favorites && (page > 1 || data.favorites.has_next)" :page="page" :next="data.favorites.has_next" :busy="busy" @change="page = $event" />
  </section>
</template>

<style scoped>
.discovery-grid > li { display: flex; flex-direction: column; min-width: 0; }
.discovery-grid :deep(.book-card) { height: auto; flex: 1; }
.discovery-grid > li > button { align-self: flex-start; }
</style>
