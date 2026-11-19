<script setup lang="ts">
import { watch } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import Toast from 'primevue/toast'
import PublicLayout from './layouts/PublicLayout.vue'
import { useAuth } from './stores/auth'

const auth = useAuth()
const route = useRoute()
const router = useRouter()
watch(() => auth.authenticated, (active) => {
  if (!active && route.meta.auth) void router.replace({ name: 'login', query: { next: route.fullPath } })
})
</script>

<template>
  <PublicLayout>
    <RouterView v-slot="{ Component, route: current }">
      <component :is="Component" :key="current.name" />
    </RouterView>
  </PublicLayout>
  <Toast position="bottom-right" />
</template>
