<script setup lang="ts">
import { ArrowUpRight } from 'lucide-vue-next'
import type { Book } from '../api/types'
import { languageLabel } from '../lib/catalog'
import BookCover from './BookCover.vue'
defineProps<{ book: Book }>()
</script>

<template>
  <RouterLink class="book-card" :to="{ name: 'book', params: { uid: book.uid } }">
    <BookCover :uid="book.uid" :title="book.title" :author="book.author" :cover-url="book.cover_url" />
    <div class="book-card-copy">
      <span class="book-language">{{ languageLabel(book.language) }}</span>
      <h3>{{ book.title }}</h3>
      <p>{{ book.author }}</p>
      <ArrowUpRight class="book-card-arrow" :size="18" aria-hidden="true" />
    </div>
  </RouterLink>
</template>
