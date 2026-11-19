<script setup lang="ts">
import { ref, watch } from 'vue'
import Dialog from 'primevue/dialog'
import { market, type Listing } from '../api/market'
import { MAX_UNITS, parsePrice, uuidPattern } from '../lib/market'
import { useAction } from '../lib/resource'
import { useAuth } from '../stores/auth'

import type { ListingOperation } from '../api/market'
const props = defineProps<{ initialBook?: string; listing?: Listing; operation: ListingOperation }>()
const open = defineModel<boolean>({ required: true })
const emit = defineEmits<{ saved: [listing: Listing] }>()
const auth = useAuth()
const title = { create: '发布商品', price: '修改价格', restock: '补货', adjust: '调整可售库存' }
const book = ref('')
const price = ref('')
const quantity = ref<number | string>(0)
const { actionBusy, actionIssue, perform } = useAction({ inlineError: true })

watch(open, (visible) => {
  if (!visible) return
  actionIssue.value = ''
  book.value = props.initialBook?.trim() ?? ''
  price.value = props.listing ? (props.listing.price_cents / 100).toFixed(2) : ''
  quantity.value = props.operation === 'create' ? 0 : 1
}, { immediate: true })

async function save() {
  const op = props.operation
  const uid = props.listing?.uid
  const number = quantity.value === '' ? Number.NaN : Number(quantity.value)
  const cents = parsePrice(price.value)
  if ((op === 'create' || op === 'price') && cents === null) { actionIssue.value = '请输入有效价格，最多两位小数。'; return }
  if (op === 'create' && !uuidPattern.test(book.value.trim())) { actionIssue.value = '请选择或填写有效书目编号。'; return }
  if (op !== 'price' && (!Number.isInteger(number) || Math.abs(number) > MAX_UNITS
      || (op === 'create' && number < 0) || (op === 'restock' && number <= 0) || (op === 'adjust' && number === 0))) {
    actionIssue.value = '请填写允许范围内的整数数量。'
    return
  }
  if (op !== 'create' && !uid) return
  const result = await perform(() => {
    if (op === 'create') return market.create({ book_uid: book.value.trim(), price_cents: cents!, stock: number })
    if (op === 'price') return market.price(uid!, { price_cents: cents! })
    if (op === 'restock') return market.restock(uid!, { quantity: number })
    return market.adjust(uid!, { delta: number })
  }, op === 'create' ? '商品已上架' : '商品已更新')
  if (result.ok) { open.value = false; emit('saved', result.result) }
}
</script>

<template>
  <Dialog v-model:visible="open" modal :header="title[operation]" class="app-dialog" :closable="!actionBusy" :close-on-escape="!actionBusy">
    <form class="grid gap-4" @submit.prevent="save">
      <label v-if="operation === 'create'" class="field">书目编号
        <input v-model="book" list="listing-existing-books" placeholder="选择我的书目或粘贴编号" required />
        <datalist id="listing-existing-books"><option v-for="item in auth.profile?.books" :key="item.uid" :value="item.uid">{{ item.title }}</option></datalist>
      </label>
      <label v-if="operation === 'create' || operation === 'price'" class="field">价格（元）
        <input v-model="price" type="text" inputmode="decimal" placeholder="例如 29.90" required />
      </label>
      <label v-if="operation !== 'price'" class="field">
        {{ operation === 'create' ? '初始库存' : operation === 'restock' ? '补货数量' : '库存变动（有符号整数）' }}
        <input v-model.number="quantity" type="number" :min="operation === 'adjust' ? -MAX_UNITS : operation === 'create' ? 0 : 1"
          :max="MAX_UNITS" step="1" required />
      </label>
      <p v-if="operation === 'adjust'" class="muted text-sm">正数增加可售库存，负数减少可售库存。已被订单占用的库存由服务器保留。</p>
      <p v-if="actionIssue" class="error-line" role="alert">{{ actionIssue }}</p>
      <div class="flex gap-2 justify-end">
        <button type="button" class="button button-outline" :disabled="actionBusy" @click="open = false">返回</button>
        <button type="submit" class="button" :disabled="actionBusy">确认{{ operation === 'create' ? '上架' : '提交' }}</button>
      </div>
    </form>
  </Dialog>
</template>
