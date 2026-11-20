<script setup lang="ts">
import { ArrowUpRight, Search } from 'lucide-vue-next'
import { computed, onMounted, ref } from 'vue'
import { catalog } from '../api/catalog'
import { featuredBooks, filterText } from '../lib/catalog'
import { useResource } from '../lib/resource'
import ListingGallery from '../components/ListingGallery.vue'
import BookCard from '../components/BookCard.vue'
import ResourceState from '../components/ResourceState.vue'
import { useRouter } from 'vue-router'

const query = ref('')
const router = useRouter()
const { data, busy, issue, reload } = useResource((signal) => catalog.list({ page_size: 12 }, signal))
const latest = computed(() => data.value?.items.slice(0, 4) ?? [])
const featured = computed(() => featuredBooks(data.value?.items ?? [], 4, 4))
onMounted(reload)
function search() {
  const q = filterText(query.value)
  void router.push({ name: 'catalog', query: q ? { q } : {} })
}
</script>

<template>
  <section class="hero">
    <div class="shell hero-grid">
      <div class="hero-copy">
        <p class="eyebrow hero-label"><span></span> 图书社区与交易平台</p>
        <h1 class="hero-title"><span class="hero-line">让好书，</span><span class="hero-line">遇见<span class="hero-accent">下一位读者</span>。</span></h1>
        <p class="hero-description">发现值得阅读的书，分享读后感，让闲置好书继续流转。</p>
        <form class="hero-search" role="search" @submit.prevent="search">
          <Search :size="21" aria-hidden="true" /><input v-model="query" type="search" aria-label="搜索书名或作者" placeholder="搜索书名或作者" maxlength="100" />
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
    <ResourceState :busy="busy" :issue="issue" :empty="!latest.length" empty-text="书库暂时空着，欢迎提交第一条书目。" :tiles="4" @retry="reload">
      <div class="book-grid"><BookCard v-for="book in latest" :key="book.uid" :book="book" /></div>
      <template #empty><RouterLink class="button" to="/seller/books">提交书目</RouterLink></template>
    </ResourceState>
  </section>
  <section v-if="featured.length" class="featured-home" aria-labelledby="featured-title">
    <div class="shell shelf">
      <div class="section-heading">
        <div><h2 id="featured-title">精选书目</h2><p class="muted mt-2">从不同作者的作品里，发现下一本想读的书。</p></div>
        <RouterLink to="/books" class="button button-outline">逛书库 <ArrowUpRight :size="16" /></RouterLink>
      </div>
      <div class="book-grid"><BookCard v-for="book in featured" :key="book.uid" :book="book" /></div>
    </div>
  </section>
  <section class="market-home">
    <div class="shell shelf">
      <div class="section-heading">
        <div><p class="eyebrow mb-2">二手书市</p><h2>最新在售商品</h2></div>
        <RouterLink to="/market" class="button button-outline">前往书市 <ArrowUpRight :size="16" /></RouterLink>
      </div>
      <ListingGallery :limit="4" />
    </div>
  </section>
</template>
