<script setup lang="ts">
import { onMounted } from 'vue'
import { ArrowUpRight } from 'lucide-vue-next'
import { market } from '../api/market'
import { catalog } from '../api/catalog'
import { describeError } from '../api/errors'
import { featuredIds, formatCents } from '../lib/market'
import { useResource } from '../lib/resource'
import BookCover from './BookCover.vue'
import ResourceState from './ResourceState.vue'
const props = defineProps<{ showEmpty?: boolean; limit?: number }>()
const enabled = featuredIds().slice(0, props.limit ?? 8)
const { data, busy, issue, reload } = useResource(async (signal) => {
  const results = await Promise.all(enabled.map(async (uid) => {
    try {
      const listing = await market.detail(uid, signal)
      return { listing, book: await catalog.detail(listing.book_uid, signal) }
    } catch (error) {
      if (describeError(error).status === 404) return null
      throw error
    }
  }))
  return results.filter((item) => item !== null)
})
onMounted(reload)
</script>

<template>
  <ResourceState v-if="enabled.length || showEmpty" :busy="busy" :issue="issue" :empty="!data?.length" :tiles="enabled.length || 1"
    empty-text="暂无精选商品，可使用商品编号查看分享的在售商品。" @retry="reload">
    <div class="book-grid">
      <RouterLink v-for="{ book, listing } in data" :key="listing.uid" class="book-card" :to="{ name: 'listing', params: { uid: listing.uid } }">
        <BookCover :uid="book.uid" :title="book.title" :author="book.author" />
        <div class="book-card-copy">
          <span class="book-language">{{ listing.stock > 0 ? '在售' : '缺货' }}</span>
          <h3>{{ book.title }}</h3><strong class="listing-price">{{ formatCents(listing.price_cents) }}</strong>
          <ArrowUpRight class="book-card-arrow" :size="18" />
        </div>
      </RouterLink>
    </div>
  </ResourceState>
</template>
