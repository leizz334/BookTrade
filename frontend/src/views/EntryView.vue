<script setup lang="ts">
import { useRoute } from 'vue-router'
const route = useRoute()
</script>

<template>
  <section class="shell page-space">
    <h1>{{ route.meta.title }}</h1>
    <RouterLink class="button mt-6" to="/">返回首页</RouterLink>
  </section>
</template>
