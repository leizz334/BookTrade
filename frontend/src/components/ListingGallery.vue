<script setup lang="ts">
import { watch } from 'vue'
import { market } from '../api/market'
import { useResource } from '../lib/resource'
import ListingCard from './ListingCard.vue'
import ResourceState from './ResourceState.vue'

const props = withDefaults(defineProps<{ limit?: number; bookUid?: string }>(), { limit: 4 })
const { data, busy, issue, reload } = useResource((signal) => market.browse({
  book_uid: props.bookUid,
  page_size: props.limit,
  sort: props.bookUid ? 'price_asc' : 'latest',
}, signal))
watch(() => [props.bookUid, props.limit], () => { void reload() }, { immediate: true })
</script>

<template>
  <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" :tiles="limit"
    :empty-text="bookUid ? '这本书目前没有在售商品。' : '二手书市暂时没有在售商品。'" @retry="reload">
    <div class="book-grid" :class="{ 'related-offers': bookUid }">
      <ListingCard v-for="listing in data?.items" :key="listing.uid" :listing="listing" />
    </div>
  </ResourceState>
</template>
