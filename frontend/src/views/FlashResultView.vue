<script setup lang="ts">
import { computed } from 'vue'
import { useRoute } from 'vue-router'
import FlashResultPanel from '../components/FlashResultPanel.vue'
import { useFlashResult } from '../lib/flash'
const route = useRoute()
const id = computed(() => String(route.params.id || ''))
const { result, issue, checking, start } = useFlashResult(id)
</script>

<template>
  <section class="shell page-space">
    <header class="page-heading"><p class="eyebrow mb-3">交易进度</p><h1>抢购结果</h1></header>
    <FlashResultPanel :result="result" :issue="issue" :checking="checking" @refresh="start" />
    <RouterLink class="text-action mt-4" to="/flash-sales">返回活动列表</RouterLink>
  </section>
</template>
