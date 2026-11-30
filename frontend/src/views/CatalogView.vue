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
const tag = ref('')
const { data: categories, issue: tagIssue, reload: reloadTags } = useResource((signal) => catalog.tags(signal))
void reloadTags()
const { data, busy, issue, reload } = useResource((signal) => catalog.list({
  q: filterText(route.query.q) || undefined,
  author: filterText(route.query.author) || undefined,
  language: filterText(route.query.language, 35) || undefined,
  tag: filterText(route.query.tag) || undefined,
  page: page.value,
  page_size: 12,
}, signal))
watch(() => route.query, () => {
  text.value = filterText(route.query.q)
  author.value = filterText(route.query.author)
  language.value = filterText(route.query.language, 35)
  tag.value = filterText(route.query.tag)
  void reload()
}, { immediate: true })

function search() {
  void router.push({ name: 'catalog', query: {
    q: filterText(text.value) || undefined, author: filterText(author.value) || undefined,
    language: filterText(language.value, 35) || undefined,
    tag: filterText(tag.value) || undefined,
  } })
}
function changePage(next: number) {
  void router.push({ name: 'catalog', query: { ...route.query, page: next > 1 ? String(next) : undefined } })
}
function clear() {
  text.value = author.value = language.value = tag.value = ''
  search()
}
</script>

<template>
  <section class="shell page-space discovery-page">
    <p class="eyebrow mb-3">公开书库</p><h1>探寻书目</h1>
    <p class="muted mt-3">按书名、作者、ISBN 或分类查找，阅读社区书评。</p>
    <p v-if="tagIssue" class="muted mt-2">分类暂时不可用。<button type="button" class="text-action" @click="reloadTags">重试分类</button></p>
    <form class="panel catalog-filters catalog-category-filters my-7" role="search" aria-label="搜索书目" @submit.prevent="search">
      <label class="field">书名、作者或 ISBN<input v-model="text" placeholder="输入关键词" maxlength="100" /></label>
      <label class="field">作者<input v-model="author" placeholder="不限作者" maxlength="100" /></label>
      <label class="field">语言<input v-model="language" list="catalog-languages" placeholder="不限语言" maxlength="35" />
        <datalist id="catalog-languages"><option value="zh">中文</option><option value="en">英文</option><option value="ja">日文</option><option value="fr">法文</option></datalist>
      </label>
      <label class="field">分类<select v-model="tag" aria-label="分类">
        <option value="">全部分类</option>
        <option v-for="item in categories" :key="item.uid" :value="item.name">{{ item.name }}</option>
      </select></label>
      <div class="flex gap-2 items-end">
        <button class="button" type="submit"><Search :size="17" /> 搜索</button>
        <button class="button button-outline" type="button" @click="clear"><SlidersHorizontal :size="17" /> 重置</button>
      </div>
    </form>
    <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="没有找到符合条件的书目。" :tiles="4" @retry="reload">
      <div class="book-grid"><BookCard v-for="book in data?.items" :key="book.uid" :book="book" /></div>
    </ResourceState>
    <PagerNav v-if="data && (data.items.length || page > 1)" :page="page" :next="data.has_next" :busy="busy" @change="changePage" />
  </section>
</template>
