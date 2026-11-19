<script setup lang="ts">
import Dialog from 'primevue/dialog'
const open = defineModel<boolean>({ required: true })
withDefaults(defineProps<{ title: string; message: string; busy?: boolean; action?: string }>(), { action: '确认' })
defineEmits<{ confirm: [] }>()
</script>

<template>
  <Dialog v-model:visible="open" modal :header="title" class="app-dialog" :closable="!busy" :close-on-escape="!busy">
    <p class="muted">{{ message }}</p>
    <template #footer>
      <button class="button button-outline" type="button" :disabled="busy" @click="open = false">返回</button>
      <button class="button button-danger" type="button" :disabled="busy" @click="$emit('confirm')">{{ busy ? '正在提交…' : action }}</button>
    </template>
  </Dialog>
</template>
