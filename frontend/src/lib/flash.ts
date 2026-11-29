import { onScopeDispose, ref, shallowRef, watch, type Ref } from 'vue'
import { describeError } from '../api/errors'
import { sales, type FlashBody, type FlashResult } from '../api/discovery'

export interface FlashOperation { key: string; generation: number; body: FlashBody; request?: string }
export const storageName = (buyer: string, activity: string) => `booktrade.flash:v1:${buyer}:${activity}`
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i

export function readOperation(storage: Storage, name: string): FlashOperation | undefined {
  const raw = storage.getItem(name)
  if (!raw) return undefined
  const value = JSON.parse(raw) as FlashOperation
  if (!value || !uuid.test(value.key) || !Number.isSafeInteger(value.generation) || value.generation < 1
    || value.body?.quantity !== 1 || !Number.isSafeInteger(value.body.expected_price_cents)
    || (value.body.expected_price_cents ?? 0) < 1
    || (value.request && !value.request.split('.').every((part) => uuid.test(part)))) {
    throw new Error('无法读取原抢购操作，请通过原结果链接或订单核实。')
  }
  return value
}

export const delays = [750, 1500, 3000, 5000, 8000, 8000, 8000] as const
export const confirmed = (result?: FlashResult) => result?.status === 'SUCCEEDED' && !!result.order_uid
export const isTerminal = (result?: FlashResult) => confirmed(result) || result?.status === 'FAILED'

export function useFlashResult(id: Ref<string | undefined>) {
  const result = shallowRef<FlashResult>()
  const issue = ref('')
  const checking = ref(false)
  let timer: number | undefined
  let controller: AbortController | undefined

  function stop() {
    clearTimeout(timer)
    controller?.abort()
    controller = undefined
    checking.value = false
  }

  function start() {
    stop()
    const target = id.value
    if (!target) return
    issue.value = ''
    const current = new AbortController()
    controller = current
    async function check(attempt: number) {
      checking.value = true
      try {
        const value = await sales.result(target!, current.signal)
        if (controller !== current) return
        result.value = value
        issue.value = ''
        if (isTerminal(value)) return
      } catch (error) {
        if (controller !== current) return
        issue.value = describeError(error).message
      } finally { if (controller === current) checking.value = false }
      if (controller !== current) return
      const delay = delays[attempt]
      if (delay !== undefined) timer = window.setTimeout(() => void check(attempt + 1), delay)
      else issue.value ||= '自动查询已暂停。结果未核实时，请保留原操作并手动查询。'
    }
    void check(0)
  }
  watch(id, () => { result.value = undefined; start() }, { immediate: true })
  onScopeDispose(stop)
  return { result, issue, checking, start }
}
