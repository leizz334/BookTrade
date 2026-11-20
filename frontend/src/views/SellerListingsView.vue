<script setup lang="ts">
import { ref, watch } from 'vue'
import { Plus, Copy } from 'lucide-vue-next'
import { useRoute } from 'vue-router'
import { useToast } from 'primevue/usetoast'
import { market, type Listing } from '../api/market'
import { catalog } from '../api/catalog'
import { formatCents, uuidPattern } from '../lib/market'
import { useAction, useResource } from '../lib/resource'
import ListingEditor from '../components/ListingEditor.vue'
import type { ListingOperation } from '../api/market'
import ConfirmBox from '../components/ConfirmBox.vue'
import ResourceState from '../components/ResourceState.vue'
import PagerNav from '../components/PagerNav.vue'

const route = useRoute()
const toast = useToast()
const page = ref(1)
const selected = ref<Listing>()
const initialBook = ref('')
const editor = ref(false)
const confirm = ref(false)
const operation = ref<ListingOperation>('create')
const { actionBusy, perform } = useAction()
const { data, issue, busy, reload } = useResource(async (signal) => {
  const result = await market.mine(page.value, signal)
  const titles = new Map(await Promise.all([...new Set(result.items.map((item) => item.book_uid))].map(async (uid) =>
    [uid, (await catalog.detail(uid, signal).catch(() => undefined))?.title] as const)))
  return { ...result, items: result.items.map((item) => ({ ...item, title: titles.get(item.book_uid) ?? '书目资料暂不可用' })) }
})
function edit(mode: ListingOperation, item?: Listing) { operation.value = mode; selected.value = item; editor.value = true }
watch(page, () => { void reload() }, { immediate: true })
watch(() => route.query.book, (uid) => {
  if (typeof uid === 'string' && uuidPattern.test(uid)) { initialBook.value = uid; edit('create') }
}, { immediate: true })
async function deactivate() {
  const item = selected.value
  if (!item) return
  const result = await perform(() => market.deactivate(item.uid), '商品已下架')
  if (result.ok) { confirm.value = false; await reload() }
}
function askDeactivate(item: Listing) { selected.value = item; confirm.value = true }
async function share(item: Listing) {
  try {
    await navigator.clipboard.writeText(location.origin + '/listings/' + item.uid)
    toast.add({ severity: 'success', summary: '已复制商品链接', life: 2200 })
  } catch { toast.add({ severity: 'warn', summary: '无法访问剪贴板，可打开详情后复制地址', life: 3500 }) }
}
</script>

<template>
  <div class="section-heading">
    <div><p class="eyebrow mb-3">卖家中心</p><h1>我的商品</h1><p class="muted mt-2">查看价格、可售库存和商品状态。</p></div>
    <button class="button" type="button" @click="initialBook = ''; edit('create')"><Plus :size="18" /> 发布商品</button>
  </div>
  <ResourceState :busy="busy" :issue="issue" :empty="!data?.items.length" empty-text="暂无商品。上架时请选择已有书目。" @retry="reload">
    <div class="seller-table-wrap">
      <table class="seller-table" aria-label="我的商品" role="table">
        <thead role="rowgroup">
          <tr role="row">
            <th scope="col">图书</th><th scope="col">价格</th><th scope="col">可售库存</th><th scope="col">状态</th><th scope="col">操作</th>
          </tr>
        </thead>
        <tbody role="rowgroup">
          <tr v-for="row in data?.items" :key="row.uid" role="row">
            <th scope="row" role="rowheader" class="seller-title">
              <RouterLink v-if="row.status === 'ACTIVE'" class="text-action" :to="{ name: 'listing', params: { uid: row.uid } }">{{ row.title }}</RouterLink>
              <span v-else>{{ row.title }}</span>
            </th>
            <td role="cell"><span class="mobile-cell-label" aria-hidden="true">价格</span><strong>{{ formatCents(row.price_cents) }}</strong></td>
            <td role="cell"><span class="mobile-cell-label" aria-hidden="true">库存</span>{{ row.stock }}</td>
            <td role="cell"><span class="state-chip" :data-state="row.status">{{ row.status === 'ACTIVE' ? '在售' : '已下架' }}</span></td>
            <td class="seller-action-cell" role="cell">
              <div class="table-actions">
                <button class="text-action" type="button" @click="edit('price', row)">改价</button>
                <template v-if="row.status === 'ACTIVE'">
                  <button class="text-action" type="button" @click="edit('restock', row)">补货</button>
                  <button class="text-action" type="button" @click="edit('adjust', row)">调整</button>
                  <button class="text-action seller-remove" type="button" @click="askDeactivate(row)">下架</button>
                  <button class="icon-button share-link" type="button" aria-label="复制商品链接" @click="share(row)"><Copy :size="15" /></button>
                </template>
              </div>
            </td>
          </tr>
        </tbody>
      </table>
    </div>
  </ResourceState>
  <PagerNav v-if="data && (data.has_next || page > 1)" :page="page" :next="data.has_next" :busy="busy" @change="page = $event" />
  <ListingEditor v-model="editor" :operation="operation" :listing="selected" :initial-book="initialBook" @saved="reload" />
  <ConfirmBox v-model="confirm" title="下架该商品？" message="下架后买家无法继续下单，已产生的订单仍可查询。" action="确认下架" :busy="actionBusy" @confirm="deactivate" />
</template>
