<script setup lang="ts">
import { BookOpen, CircleAlert, RotateCw } from 'lucide-vue-next'
import Skeleton from 'primevue/skeleton'
withDefaults(defineProps<{ busy: boolean; issue: string; empty?: boolean; emptyText?: string; tiles?: number }>(), {
  empty: false, emptyText: '这里还没有内容。', tiles: 1,
})
defineEmits<{ retry: [] }>()
</script>

<template>
  <div v-if="busy" class="resource-skeleton" :class="{ 'resources-tiles': tiles > 1 }" role="status" aria-label="正在加载">
    <div v-for="n in tiles" :key="n" class="grid gap-3" aria-hidden="true">
      <Skeleton width="100%" :height="tiles > 1 ? '160px' : '112px'" />
      <Skeleton width="65%" height="1rem" />
    </div>
  </div>
  <div v-else-if="issue" class="resource-empty resource-error" role="alert">
    <CircleAlert :size="28" aria-hidden="true" /><p>{{ issue }}</p>
    <button type="button" class="button button-outline" @click="$emit('retry')"><RotateCw :size="16" /> 重试</button>
  </div>
  <div v-else-if="empty" class="resource-empty"><BookOpen :size="30" aria-hidden="true" /><p>{{ emptyText }}</p><slot name="empty" /></div>
  <slot v-else />
</template>
