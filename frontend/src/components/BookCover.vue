<script setup lang="ts">
import { computed, ref, watch } from 'vue'
const props = defineProps<{ uid: string; title: string; author: string; coverUrl?: string | null }>()
const variant = computed(() => [...props.uid].reduce((sum, char) => sum + char.charCodeAt(0), 0) % 6)
const failed = ref(false)
const safeCover = computed(() => {
  const value = props.coverUrl?.trim()
  return value && (/^https?:\/\//.test(value) || value.startsWith('/covers/')) ? value : undefined
})
watch(() => props.coverUrl, () => { failed.value = false })
</script>

<template>
  <div class="cover-plinth" :data-palette="variant" aria-hidden="true">
    <img v-if="safeCover && !failed" :src="safeCover" alt="" class="catalog-cover-image" loading="lazy" decoding="async" referrerpolicy="no-referrer" @error="failed = true" />
    <div v-else class="paper-cover">
      <span class="cover-wordmark">BOOKTRADE</span>
      <strong>{{ title }}</strong>
      <span class="cover-rule"></span>
      <small>{{ author }}</small>
    </div>
  </div>
</template>

<style scoped>
.catalog-cover-image { display: block; max-width: 68%; max-height: 88%; object-fit: contain; box-shadow: 5px 7px 14px #0002; }
</style>
