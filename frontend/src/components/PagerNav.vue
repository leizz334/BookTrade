<script setup lang="ts">
import { ChevronLeft, ChevronRight } from 'lucide-vue-next'
defineProps<{ page: number; next: boolean; busy?: boolean }>()
defineEmits<{ change: [page: number] }>()
</script>

<template>
  <nav class="pager" aria-label="分页">
    <button class="button button-outline" :disabled="page <= 1 || busy" type="button" @click="$emit('change', page - 1)"><ChevronLeft :size="16" /> 上一页</button>
    <span aria-live="polite">第 {{ page }} 页</span>
    <button class="button button-outline" :disabled="!next || busy" type="button" @click="$emit('change', page + 1)">下一页 <ChevronRight :size="16" /></button>
  </nav>
</template>
