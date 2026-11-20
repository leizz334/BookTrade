<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ArrowLeft, Search, SlidersHorizontal } from 'lucide-vue-next'
import { useRoute, useRouter } from 'vue-router'
import { market, type ListingQuery } from '../api/market'
import { boundedPage, filterText } from '../lib/catalog'
import { listingReference, parsePrice, uuidPattern } from '../lib/market'
import { useResource } from '../lib/resource'
import ListingCard from '../components/ListingCard.vue'
import ResourceState from '../components/ResourceState.vue'
import PagerNav from '../components/PagerNav.vue'

const route = useRoute()
const router = useRouter()
const uid = computed(() => typeof route.query.book_uid === 'string' && uuidPattern.test(route.query.book_uid) ? route.query.book_uid : undefined)
const page = computed(() => boundedPage(route.query.page))
const keyword = ref('')
const stock = ref('')
const sort = ref<ListingQuery['sort']>('latest')
const maxPrice = ref('')
const filterIssue = ref('')
const reference = ref('')
const linkIssue = ref('')
const { data, busy, issue, reload } = useResource((signal) => market.browse({
  book_uid: uid.value, q: filterText(route.query.q) || undefined,
  max_price_cents: parsePrice(filterText(route.query.price, 12)) ?? undefined,
  in_stock: route.query.stock === 'available' ? true : route.query.stock === 'sold_out' ? false : undefined,
  sort: route.query.sort === 'price_asc' || route.query.sort === 'price_desc' ? route.query.sort : 'latest',
  page: page.value, page_size: 12,
}, signal))

watch(() => route.query, () => {
  keyword.value = filterText(route.query.q)
  stock.value = route.query.stock === 'available' || route.query.stock === 'sold_out' ? route.query.stock : ''
  sort.value = route.query.sort === 'price_asc' || route.query.sort === 'price_desc' ? route.query.sort : 'latest'
  maxPrice.value = filterText(route.query.price, 12)
  filterIssue.value = ''
  void reload()
}, { immediate: true })

function search() {
  const price = maxPrice.value.trim()
  if (price && parsePrice(price) === null) {
    filterIssue.value = '请输入大于 0 且最多两位小数的价格。'
    return
  }
  filterIssue.value = ''
  void router.push({ name: 'market', query: {
    book_uid: uid.value, q: filterText(keyword.value) || undefined, stock: stock.value || undefined,
    price: price || undefined, sort: sort.value === 'latest' ? undefined : sort.value,
  } })
}

function changePage(next: number) {
  void router.push({ name: 'market', query: { ...route.query, page: next > 1 ? String(next) : undefined } })
}

function clear() {
  keyword.value = stock.value = maxPrice.value = ''
  sort.value = 'latest'
  search()
}

function open() {
  const listing = listingReference(reference.value)
  if (!listing) { linkIssue.value = '请输入有效的商品编号或商品详情链接。'; return }
  linkIssue.value = ''
  void router.push({ name: 'listing', params: { uid: listing } })
}
</script>

<template>
  <section class="shell page-space discovery-page">
    <RouterLink v-if="uid" class="text-action mb-4" :to="{ name: 'book', params: { uid } }"><ArrowLeft :size="16" /> 返回书目资料</RouterLink>
    <p class="eyebrow mb-3">让书继续流转</p><h1>二手书市</h1>
    <p v-if="uid" class="muted mt-3">当前查看同一本书的卖家报价。<RouterLink class="text-action" :to="{ name: 'market' }">浏览全部商品</RouterLink></p>
    <p v-else class="muted mt-3">比较不同卖家的价格和可售库存，找到适合你的版本。</p>
    <form class="panel market-filters my-7" role="search" aria-label="搜索商品" @submit.prevent="search">
      <label class="field">书名或作者<input v-model="keyword" placeholder="输入关键词" maxlength="100" /></label>
      <div class="field"><label for="market-stock">库存</label><select id="market-stock" v-model="stock"><option value="">全部</option><option value="available">仅看有货</option><option value="sold_out">暂时缺货</option></select></div>
      <label class="field">最高价（元）<input v-model="maxPrice" inputmode="decimal" placeholder="不限" maxlength="12" /></label>
      <div class="field"><label for="market-sort">排序</label><select id="market-sort" v-model="sort"><option value="latest">最新上架</option><option value="price_asc">价格从低到高</option><option value="price_desc">价格从高到低</option></select></div>
      <div class="flex gap-2 items-end">
        <button class="button" type="submit"><Search :size="17" /> 搜索</button>
        <button class="button button-outline" type="button" @click="clear"><SlidersHorizontal :size="17" /> 重置</button>
      </div>
      <p v-if="filterIssue" role="alert" class="error-line">{{ filterIssue }}</p>
    </form>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="没有找到符合条件的在售商品。" :tiles="4" @retry="reload">
      <div class="book-grid"><ListingCard v-for="listing in data?.items" :key="listing.uid" :listing="listing" /></div>
    </ResourceState>
    <PagerNav v-if="data && (page > 1 || data.has_next)" :page="page" :next="data.has_next" :busy="busy" @change="changePage" />

    <div class="panel market-lookup mt-10">
      <h2>有卖家分享链接？</h2>
      <form class="lookup-form mt-4" role="search" aria-label="打开分享商品" @submit.prevent="open">
        <label class="field"><span class="sr-only">商品编号或链接</span><input v-model="reference" placeholder="粘贴商品编号或链接" required /></label>
        <button class="button button-outline" type="submit">查看商品</button>
      </form>
      <p v-if="linkIssue" role="alert" class="error-line mt-3">{{ linkIssue }}</p>
    </div>
  </section>
</template>
