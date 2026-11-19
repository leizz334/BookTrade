<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { Plus } from 'lucide-vue-next'
import Dialog from 'primevue/dialog'
import { tags, type Tag } from '../api/catalog'
import { useAction, useResource } from '../lib/resource'
import ConfirmBox from '../components/ConfirmBox.vue'
import ResourceState from '../components/ResourceState.vue'

const { data, issue, busy, reload } = useResource(tags.list)
const { actionBusy, actionIssue, perform } = useAction()
const editor = ref(false)
const confirm = ref(false)
const selected = ref<Tag>()
const name = ref('')
onMounted(reload)
function edit(tag?: Tag) {
  selected.value = tag
  name.value = tag?.name ?? ''
  actionIssue.value = ''
  editor.value = true
}
async function save() {
  const value = name.value.trim()
  if (!value) { actionIssue.value = '请输入标签名称。'; return }
  const tag = selected.value
  const result = await perform(() => tag ? tags.update(tag.uid, value) : tags.create(value), '标签已保存')
  if (result.ok) { editor.value = false; await reload() }
}
function askDelete(tag: Tag) { selected.value = tag; confirm.value = true }
async function remove() {
  const tag = selected.value
  if (!tag) return
  const result = await perform(() => tags.remove(tag.uid), '标签已删除')
  if (result.ok) { confirm.value = false; await reload() }
}
</script>

<template>
  <div class="section-heading">
    <div><p class="eyebrow mb-3">管理员工作台</p><h1>标签管理</h1></div>
    <button class="button" type="button" @click="edit()"><Plus :size="16" /> 添加标签</button>
  </div>
  <ResourceState :busy="busy" :issue="issue" :empty="!data?.length" empty-text="暂无全局标签。" @retry="reload">
    <ul class="panel work-list">
      <li v-for="tag in data" :key="tag.uid">
        <strong>{{ tag.name }}</strong><div class="flex gap-2">
          <button class="button button-outline" type="button" @click="edit(tag)">编辑</button>
          <button class="button button-danger" type="button" @click="askDelete(tag)">删除</button>
        </div>
      </li>
    </ul>
  </ResourceState>
  <Dialog v-model:visible="editor" modal :header="selected ? '编辑标签' : '添加标签'" class="app-dialog">
    <form class="grid gap-4" @submit.prevent="save">
      <label class="field">标签名称<input v-model="name" required maxlength="100" /></label>
      <p v-if="actionIssue" class="error-line" role="alert">{{ actionIssue }}</p>
      <button type="submit" class="button" :disabled="actionBusy">保存标签</button>
    </form>
  </Dialog>
  <ConfirmBox v-model="confirm" title="删除全局标签？" message="该标签会从所有关联书目移除。" action="删除标签" :busy="actionBusy" @confirm="remove" />
</template>
