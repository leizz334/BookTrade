<script setup lang="ts">
import { ArrowUpRight, Search } from 'lucide-vue-next'
import { onMounted, ref } from 'vue'
import { catalog } from '../api/catalog'
import { useResource } from '../lib/resource'
import { featuredIds } from '../lib/market'
import ListingGallery from '../components/ListingGallery.vue'
import BookCard from '../components/BookCard.vue'
import ResourceState from '../components/ResourceState.vue'
import { useRouter } from 'vue-router'

const query = ref('')
const hasFeatured = featuredIds().length > 0
const router = useRouter()
const { data, busy, issue, reload } = useResource((signal) => catalog.list({ page_size: 4 }, signal))
onMounted(reload)
function search() { void router.push({ path: '/books', query: query.value.trim() ? { q: query.value.trim() } : {} }) }
</script>

<template>
  <section class="hero">
    <div class="shell hero-grid">
      <div class="hero-copy">
        <p class="eyebrow hero-label"><span></span> 图书社区与交易平台</p>
        <h1>让好书，<br />遇见<span>下一位读者</span>。</h1>
        <p class="hero-description">发现值得阅读的书，分享读后感，让闲置好书继续流转。</p>
        <form class="hero-search" role="search" @submit.prevent="search">
          <Search :size="21" /><input v-model="query" aria-label="搜索书名或作者" placeholder="搜索书名或作者" maxlength="100" />
          <button class="button" type="submit">搜索书目</button>
        </form>
        <RouterLink class="text-action" to="/market">前往二手书市 <ArrowUpRight :size="16" /></RouterLink>
      </div>
      <picture class="hero-picture">
        <source media="(max-width: 760px)" srcset="/images/booktrade-hero-768.jpg" />
        <img src="/images/booktrade-hero-1280.jpg" alt="暖阳下以松绿和橘棕色装帧的书籍" width="1280" height="853" fetchpriority="high" />
      </picture>
    </div>
  </section>
  <section class="shell shelf">
    <div class="section-heading">
      <div><p class="eyebrow mb-2">社区书库</p><h2>新入书架</h2></div>
      <RouterLink to="/books" class="button button-outline">浏览全部 <ArrowUpRight :size="16" /></RouterLink>
    </div>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="书库暂时空着，欢迎提交第一条书目。" :tiles="4" @retry="reload">
      <div class="book-grid"><BookCard v-for="book in data?.items" :key="book.uid" :book="book" /></div>
      <template #empty><RouterLink class="button" to="/seller/books">提交书目</RouterLink></template>
    </ResourceState>
  </section>
  <section class="market-home">
    <div class="shell shelf">
      <div class="section-heading">
        <div><p class="eyebrow mb-2">二手书市</p><h2>继续流转的好书</h2></div>
        <RouterLink to="/market" class="button button-outline">前往书市 <ArrowUpRight :size="16" /></RouterLink>
      </div>
      <ListingGallery v-if="hasFeatured" :limit="4" />
      <p v-else class="muted">使用卖家分享的链接查看商品、价格与库存。</p>
    </div>
  </section>
</template>
