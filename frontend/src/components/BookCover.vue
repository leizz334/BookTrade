<script setup lang="ts">
import { computed } from 'vue'
const props = defineProps<{ uid: string; title: string; author: string }>()
const variant = computed(() => [...props.uid].reduce((sum, char) => sum + char.charCodeAt(0), 0) % 6)
</script>

<template>
  <div class="cover-plinth" :data-palette="variant" aria-hidden="true">
    <div class="paper-cover">
      <span class="cover-wordmark">BOOKTRADE</span>
      <strong>{{ title }}</strong>
      <span class="cover-rule"></span>
      <small>{{ author }}</small>
    </div>
  </div>
</template>
