<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ArrowLeft, PackageCheck } from 'lucide-vue-next'
import { useRoute, useRouter } from 'vue-router'
import { market } from '../api/market'
import { catalog } from '../api/catalog'
import { useAction, useResource } from '../lib/resource'
import { formatCents } from '../lib/market'
import { useAuth } from '../stores/auth'
import BookCover from '../components/BookCover.vue'
import ResourceState from '../components/ResourceState.vue'
import ListingEditor from '../components/ListingEditor.vue'
import type { ListingOperation } from '../api/market'
import CheckoutPanel from '../components/CheckoutPanel.vue'
import ConfirmBox from '../components/ConfirmBox.vue'

const auth = useAuth()
const route = useRoute()
const router = useRouter()
const uid = computed(() => String(route.params.uid ?? ''))
const { data, busy, issue, reload } = useResource(async (signal) => {
  const listing = await market.detail(uid.value, signal)
  return { listing, book: await catalog.detail(listing.book_uid, signal) }
})
const canManage = computed(() => auth.authenticated && (auth.role === 'admin' || auth.profile?.uid === data.value?.listing.seller_uid))
const editor = ref(false)
const confirm = ref(false)
const operation = ref<ListingOperation>('price')
const { perform, actionBusy } = useAction()
watch(uid, () => { void reload() }, { immediate: true })
function edit(mode: ListingOperation) { operation.value = mode; editor.value = true }
async function deactivate() {
  const result = await perform(() => market.deactivate(uid.value), '商品已下架')
  if (result.ok) { confirm.value = false; await router.push('/seller') }
}
</script>

<template>
  <section class="shell page-space">
    <RouterLink to="/market" class="text-action mb-6"><ArrowLeft :size="16" /> 返回书市</RouterLink>
    <ResourceState :busy="busy" :issue="issue" @retry="reload">
      <div v-if="data" class="detail-grid">
        <div class="detail-cover"><BookCover :uid="data.book.uid" :title="data.book.title" :author="data.book.author" /></div>
        <div class="detail-summary">
          <p class="eyebrow mb-3">商品详情</p>
          <h1>{{ data.book.title }}</h1><p class="muted mt-3">{{ data.book.author }} · {{ data.book.publisher }}</p>
          <div class="offer-price mt-5">{{ formatCents(data.listing.price_cents) }}</div>
          <p class="muted mt-3 flex items-center gap-2"><PackageCheck :size="18" /> {{ data.listing.stock > 0 ? '可售 ' + data.listing.stock + ' 件' : '暂时缺货' }}</p>
          <CheckoutPanel :key="data.listing.uid" :listing="data.listing" />
          <div class="flex gap-2 flex-wrap mt-6">
            <RouterLink class="button button-outline" :to="{ name: 'book', params: { uid: data.book.uid } }">查看书目和书评</RouterLink>
            <template v-if="canManage">
              <button class="button button-outline" type="button" @click="edit('price')">改价</button>
              <button class="button button-outline" type="button" @click="edit('restock')">补货</button>
              <button class="button button-outline" type="button" @click="edit('adjust')">调整库存</button>
              <button class="button button-danger" type="button" @click="confirm = true">下架</button>
            </template>
          </div>
        </div>
      </div>
    </ResourceState>
    <ListingEditor v-model="editor" :operation="operation" :listing="data?.listing" @saved="reload" />
    <ConfirmBox v-model="confirm" title="下架该商品？" message="下架后，新买家无法提交订单。" action="确认下架" :busy="actionBusy" @confirm="deactivate" />
  </section>
</template>
