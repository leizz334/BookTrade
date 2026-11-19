<script setup lang="ts">
import { ArrowUpRight, Search } from 'lucide-vue-next'
import { ref } from 'vue'
import { useRouter } from 'vue-router'

const query = ref('')
const router = useRouter()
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
</template>
