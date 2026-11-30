<script setup lang="ts">
import { reactive, watch } from 'vue'
import Dialog from 'primevue/dialog'
import InputText from 'primevue/inputtext'
import type { Book } from '../api/types'
import { catalog, type BookInput } from '../api/catalog'
import { useAction } from '../lib/resource'

const props = defineProps<{ book?: Book }>()
const visible = defineModel<boolean>({ required: true })
const emit = defineEmits<{ saved: [book: Book] }>()
const fresh = (): BookInput => ({ title: '', author: '', publisher: '', published_date: '', language: '', page_count: undefined, published_date_precision: 'day' })
const input = reactive(fresh())
const fields: { name: 'title' | 'author' | 'publisher' | 'language'; label: string; max: number }[] = [
  { name: 'title', label: '书名', max: 255 }, { name: 'author', label: '作者', max: 255 },
  { name: 'publisher', label: '出版社', max: 255 }, { name: 'language', label: '语言', max: 35 },
]
const { perform, actionBusy, actionIssue } = useAction({ inlineError: true })
watch(visible, (open) => {
  if (!open) return
  const book = props.book
  Object.assign(input, fresh(), book ? {
    title: book.title, author: book.author, publisher: book.publisher, published_date: book.published_date,
    language: book.language, page_count: book.page_count ?? undefined, published_date_precision: book.published_date_precision,
  } : {})
  actionIssue.value = ''
}, { immediate: true })
async function save() {
  const normalized = { ...input }
  for (const field of fields) normalized[field.name] = input[field.name].trim()
  if (!fields.every((field) => normalized[field.name])) { actionIssue.value = '请完整填写书目信息。'; return }
  if (typeof normalized.page_count !== 'number') delete normalized.page_count
  const book = props.book
  const patch = book ? Object.fromEntries(Object.entries(normalized).filter(([key, value]) => value !== undefined && book[key as keyof BookInput] !== value)) : undefined
  if (book && !Object.keys(patch ?? {}).length) { visible.value = false; return }
  const saved = await perform(
    () => book ? catalog.update(book.uid, patch ?? {}) : catalog.create(normalized),
    book ? '书目已更新' : '书目已创建',
  )
  if (saved.ok) { visible.value = false; emit('saved', saved.result) }
}
</script>

<template>
  <Dialog v-model:visible="visible" modal :header="book ? '编辑书目' : '添加书目'" class="app-dialog" :closable="!actionBusy">
    <form class="grid gap-4" @submit.prevent="save" :aria-busy="actionBusy">
      <label v-for="field in fields" :key="field.name" class="field">{{ field.label }}
        <InputText v-model="input[field.name]" required :maxlength="field.max" />
      </label>
      <div class="auth-pair">
        <label class="field">出版日期<input v-model="input.published_date" type="date" required /></label>
        <label class="field">总页数<input v-model.number="input.page_count" type="number" min="1" max="2147483647" step="1" placeholder="来源未提供可留空" /></label>
      </div>
      <label class="field">出版日期精度<select v-model="input.published_date_precision">
        <option value="day">精确到日</option><option value="month">精确到月</option><option value="year">精确到年</option>
      </select></label>
      <p class="muted text-sm">页数留空时，新书目标记为未知；编辑时保留原有页数。</p>
      <p v-if="actionIssue" class="error-line" role="alert">{{ actionIssue }}</p>
      <div class="flex gap-2 justify-end">
        <button class="button button-outline" type="button" :disabled="actionBusy" @click="visible = false">返回</button>
        <button class="button" type="submit" :disabled="actionBusy">保存书目</button>
      </div>
    </form>
  </Dialog>
</template>
