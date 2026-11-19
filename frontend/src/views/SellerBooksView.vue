<script setup lang="ts">
import { ref, watch } from 'vue'
import { Plus, Pencil } from 'lucide-vue-next'
import type { Book } from '../api/types'
import { catalog } from '../api/catalog'
import { useAuth } from '../stores/auth'
import { useResource } from '../lib/resource'
import BookEditor from '../components/BookEditor.vue'
import ResourceState from '../components/ResourceState.vue'
import PagerNav from '../components/PagerNav.vue'
const auth = useAuth()
const page = ref(1)
const editing = ref<Book>()
const editor = ref(false)
const { data, busy, issue, reload } = useResource((signal) => catalog.mine(auth.profile!.uid, page.value, signal))
watch(page, () => { void reload() }, { immediate: true })
function edit(book?: Book) { editing.value = book; editor.value = true }
async function saved() { await auth.loadProfile().catch(() => undefined); await reload() }
</script>

<template>
  <div class="section-heading">
    <div><p class="eyebrow mb-3">书目管理</p><h1>我的书目</h1></div>
    <button type="button" class="button" @click="edit()"><Plus :size="17" /> 添加书目</button>
  </div>
  <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="你还没有提交书目。" @retry="reload">
    <ul class="panel work-list">
      <li v-for="book in data?.items" :key="book.uid">
        <div><RouterLink class="text-action" :to="{ name: 'book', params: { uid: book.uid } }">{{ book.title }}</RouterLink>
          <p class="muted text-sm">{{ book.author }} · {{ book.publisher }}</p></div>
        <button type="button" class="button button-outline" @click="edit(book)"><Pencil :size="16" /> 编辑</button>
      </li>
    </ul>
  </ResourceState>
  <PagerNav v-if="data && (data.items.length || page > 1)" :page="page" :next="data.has_next" :busy="busy" @change="page = $event" />
  <BookEditor v-model="editor" :book="editing" @saved="saved" />
</template>
