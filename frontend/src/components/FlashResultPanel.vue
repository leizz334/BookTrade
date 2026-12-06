<script setup lang="ts">
import type { FlashResult } from '../api/discovery'
import { confirmed } from '../lib/flash'

defineProps<{ result?: FlashResult; issue?: string; checking?: boolean; link?: boolean }>()
defineEmits<{ refresh: [] }>()
const failures: Record<string, string> = {
  sold_out: '活动已售罄', buyer_limit: '该账号已达到活动限购', self_purchase: '不能购买自己的商品',
  not_open: '活动未开放', price_changed: '活动价格与提交时不一致', activity_closed: '活动已关闭',
  generation_reset: '活动已重建，原请求已终止', stale_generation: '活动代次已变更，原请求已终止',
  listing_inactive: '商品已下架', order_rejected: '订单未能创建，已释放预留库存',
}
</script>

<template>
  <div class="checkout-box grid gap-3 mt-4">
    <p v-if="confirmed(result)" role="status"><strong>抢购成功，订单已生成</strong></p>
    <p v-else-if="result?.status === 'FAILED'" role="status">抢购未成功：{{ failures[result.failure_code || ''] || '服务端已终止本次操作' }}。</p>
    <p v-else-if="result?.status === 'PREPARING'" role="status">正在确认入队，请保留原操作并稍后刷新核实。</p>
    <p v-else-if="result?.status === 'QUEUED' || result?.status === 'PROCESSING'" role="status">已受理，正在跨服务确认落单，尚未生成最终订单。</p>
    <p v-else role="status">结果待核实。请保留原操作，不要另发新的抢购请求。</p>
    <p v-if="issue" class="error-line" role="alert">{{ issue }}</p>
    <RouterLink v-if="confirmed(result) && result?.order_uid" class="text-action" :to="{ name: 'order', params: { uid: result.order_uid } }">查看抢购订单</RouterLink>
    <div v-else class="flex flex-wrap gap-3">
      <button class="button button-outline" type="button" :disabled="checking" @click="$emit('refresh')">{{ checking ? '正在查询…' : '刷新抢购结果' }}</button>
      <RouterLink v-if="link && result?.request_id" class="text-action" :to="{ name: 'flash-result', params: { id: result.request_id } }">打开结果页</RouterLink>
    </div>
  </div>
</template>
