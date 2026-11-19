<script setup lang="ts">
import { ref } from 'vue'
import { useRouter } from 'vue-router'
import { Search } from 'lucide-vue-next'
import { listingReference } from '../lib/market'
import ListingGallery from '../components/ListingGallery.vue'
const router = useRouter()
const reference = ref('')
const issue = ref('')
function open() {
  const uid = listingReference(reference.value)
  if (!uid) { issue.value = '请输入有效的商品编号或商品详情链接。'; return }
  issue.value = ''
  void router.push({ name: 'listing', params: { uid } })
}
</script>

<template>
  <section class="shell page-space">
    <p class="eyebrow mb-3">让书继续流转</p><h1>二手书市</h1>
    <div class="panel market-lookup my-7">
      <h2>打开商品</h2><p class="muted mt-2">已有卖家分享的商品编号或链接？在这里查看价格与可售库存。</p>
      <form class="lookup-form mt-4" role="search" @submit.prevent="open">
        <label class="field"><span class="sr-only">商品编号或链接</span><input v-model="reference" placeholder="粘贴商品编号或链接" required /></label>
        <button class="button" type="submit"><Search :size="17" /> 查看商品</button>
      </form>
      <p v-if="issue" role="alert" class="error-line mt-3">{{ issue }}</p>
    </div>
    <div class="section-heading"><h2>精选在售</h2><RouterLink to="/seller" class="text-action">前往卖家中心</RouterLink></div>
    <ListingGallery show-empty />
  </section>
</template>
