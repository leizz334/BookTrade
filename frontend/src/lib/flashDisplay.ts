import { onScopeDispose, ref, watch, type Ref } from 'vue'
import type { Activity } from '../api/discovery'

export function saleState(activity: Activity, now: number) {
  if (activity.status === 'CLOSED' || Date.parse(activity.ends_at) <= now) return { label: '已结束', open: false }
  if (activity.status === 'CLOSING') return { label: '结束处理中', open: false }
  if (activity.status === 'PAUSED') return { label: '活动暂停', open: false }
  if (activity.listing.status !== 'ACTIVE') return { label: '商品已下架', open: false }
  if (activity.available <= 0) return { label: '已售罄', open: false }
  if (Date.parse(activity.starts_at) > now) return { label: '即将开始', open: false }
  if (activity.status !== 'ACTIVE' || activity.admission_mode !== 'REDIS') return { label: '待开放', open: false }
  return { label: '抢购中', open: true }
}

function saleCountdown(target: string, now: number) {
  const seconds = Math.ceil((Date.parse(target) - now) / 1000)
  if (!(seconds > 0)) return ''
  const days = Math.floor(seconds / 86400)
  const hours = Math.floor(seconds / 3600) % 24
  const minutes = Math.floor(seconds / 60) % 60
  const parts = (days || hours ? [hours, minutes, seconds % 60] : [minutes, seconds % 60])
    .map(part => String(part).padStart(2, '0')).join(':')
  return (days ? `${days}天 ` : '') + parts
}

export function saleTiming(activity: Activity, now: number) {
  if (activity.status === 'CLOSED') return '活动已结束'
  if (Date.parse(activity.starts_at) > now) return '距离开始 ' + saleCountdown(activity.starts_at, now)
  const left = saleCountdown(activity.ends_at, now)
  return left ? '距离结束 ' + left : '活动时间已结束'
}

export function savings(activity: Activity) {
  const original = activity.listing.price_cents
  const difference = original - activity.price_cents
  return difference > 0 ? `优惠 ${Math.round(difference / original * 100)}%` : '活动专享价'
}

export const saleDate = (value: string) => new Date(value).toLocaleString('zh-CN', { hour12: false })

// Database clock plus monotonic elapsed time; device wall-clock skew cannot open a sale.
export function useSaleClock(serverTime: Ref<string | undefined>) {
  const now = ref(0)
  let origin = 0
  let started = performance.now()
  watch(serverTime, (value) => {
    origin = value ? Date.parse(value) : 0
    started = performance.now()
    now.value = origin
  }, { immediate: true })
  const timer = window.setInterval(() => { now.value = origin + performance.now() - started }, 250)
  onScopeDispose(() => clearInterval(timer))
  return now
}
