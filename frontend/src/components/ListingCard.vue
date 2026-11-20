<script setup lang="ts">
import { ArrowUpRight } from 'lucide-vue-next'
import type { PublicListing } from '../api/market'
import { formatCents } from '../lib/market'
import BookCover from './BookCover.vue'

defineProps<{ listing: PublicListing }>()
</script>

<template>
  <RouterLink class="book-card listing-card" :to="{ name: 'listing', params: { uid: listing.uid } }">
    <BookCover :uid="listing.book_uid" :title="listing.book.title" :author="listing.book.author" />
    <div class="book-card-copy">
      <span class="book-language">{{ listing.stock > 0 ? '可售 ' + listing.stock + ' 件' : '暂时缺货' }}</span>
      <h3>{{ listing.book.title }}</h3>
      <p>{{ listing.book.author }} · 卖家 {{ listing.seller_username }}</p>
      <strong class="listing-price">{{ formatCents(listing.price_cents) }}</strong>
      <ArrowUpRight class="book-card-arrow" :size="18" aria-hidden="true" />
    </div>
  </RouterLink>
</template>
