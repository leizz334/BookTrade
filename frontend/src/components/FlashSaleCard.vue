<script setup lang="ts">
import { computed } from 'vue'
import type { Activity } from '../api/discovery'
import { conditionLabel, formatCents } from '../lib/market'
import { saleDate, saleState, saleTiming, savings } from '../lib/flashDisplay'
import BookCover from './BookCover.vue'
const props = defineProps<{ activity: Activity; now: number; enabled: boolean }>()
const state = computed(() => saleState(props.activity, props.now))
</script>

<template>
  <li class="flash-card" :data-activity="activity.uid">
    <RouterLink :to="{ name: 'flash-detail', params: { uid: activity.uid } }" :aria-label="activity.listing.book.title + '，查看抢购详情'">
      <BookCover :uid="activity.listing.book.uid" :title="activity.listing.book.title" :author="activity.listing.book.author" :cover-url="activity.listing.book.cover_url" />
    </RouterLink>
    <div class="flash-card-copy">
      <span class="book-language listing-availability" :data-available="state.open">{{ state.label }}</span>
      <h2>{{ activity.listing.book.title }}</h2>
      <p>{{ activity.listing.book.author }}</p>
      <p class="muted text-sm">{{ activity.listing.book.publisher }} · {{ conditionLabel(activity.listing.condition) }}</p>
      <p class="muted text-sm">卖家 {{ activity.listing.seller_username }}</p>
      <div class="flash-prices"><strong class="offer-price">{{ formatCents(activity.price_cents) }}</strong><del>原价 {{ formatCents(activity.listing.price_cents) }}</del><span>{{ savings(activity) }}</span></div>
      <p class="flash-timer">{{ saleTiming(activity, now) }}</p>
      <p class="muted text-sm">{{ saleDate(activity.starts_at) }} 至 {{ saleDate(activity.ends_at) }}</p>
      <p class="muted text-sm">活动可用 {{ activity.available }} / 总配额 {{ activity.quota }} 件</p>
      <p v-if="!enabled" class="muted text-sm">当前环境仅供浏览</p>
      <RouterLink class="button button-outline" :to="{ name: 'flash-detail', params: { uid: activity.uid } }">查看活动详情</RouterLink>
    </div>
  </li>
</template>
