<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { Search, SlidersHorizontal } from 'lucide-vue-next'
import { useRoute, useRouter } from 'vue-router'
import { catalog } from '../api/catalog'
import { boundedPage, filterText } from '../lib/catalog'
import { useResource } from '../lib/resource'
import BookCard from '../components/BookCard.vue'
import ResourceState from '../components/ResourceState.vue'
import PagerNav from '../components/PagerNav.vue'

const route = useRoute()
const router = useRouter()
const page = computed(() => boundedPage(route.query.page))
const text = ref('')
const author = ref('')
const language = ref('')
const { data, busy, issue, reload } = useResource((signal) => catalog.list({
  q: filterText(route.query.q) || undefined,
  author: filterText(route.query.author) || undefined,
  language: filterText(route.query.language, 35) || undefined,
  page: page.value,
  page_size: 12,
}, signal))
watch(() => route.query, () => {
  text.value = filterText(route.query.q)
  author.value = filterText(route.query.author)
  language.value = filterText(route.query.language, 35)
  void reload()
}, { immediate: true })

function search(next = 1) {
  void router.push({ name: 'catalog', query: {
    q: filterText(text.value) || undefined, author: filterText(author.value) || undefined,
    language: filterText(language.value, 35) || undefined, page: next > 1 ? String(next) : undefined,
  } })
}
function clear() {
  text.value = author.value = language.value = ''
  search()
}
</script>

<template>
  <section class="shell page-space">
    <p class="eyebrow mb-3">公开书库</p><h1>探寻书目</h1>
    <p class="muted mt-3">按书名、作者或语言查找，阅读社区书评。</p>
    <form class="panel catalog-filters my-7" role="search" @submit.prevent="search()">
      <label class="field">书名或作者<input v-model="text" placeholder="输入关键词" maxlength="100" /></label>
      <label class="field">作者<input v-model="author" placeholder="不限作者" maxlength="100" /></label>
      <label class="field">语言<input v-model="language" placeholder="例如 zh、en、中文" maxlength="35" /></label>
      <div class="flex gap-2 items-end">
        <button class="button" type="submit"><Search :size="17" /> 搜索</button>
        <button class="button button-outline" type="button" @click="clear"><SlidersHorizontal :size="17" /> 重置</button>
      </div>
    </form>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="没有找到符合条件的书目。" :tiles="4" @retry="reload">
      <div class="book-grid"><BookCard v-for="book in data?.items" :key="book.uid" :book="book" /></div>
    </ResourceState>
    <PagerNav v-if="data && (data.items.length || page > 1)" :page="page" :next="data.has_next" :busy="busy" @change="search" />
  </section>
</template>
