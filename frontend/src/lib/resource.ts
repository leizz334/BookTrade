import { onScopeDispose, ref, shallowRef } from 'vue'
import { useToast } from 'primevue/usetoast'
import { describeError } from '../api/errors'

export function useResource<T>(loader: (signal: AbortSignal) => Promise<T>) {
  const data = shallowRef<T>()
  const busy = ref(true)
  const issue = ref('')
  let current: AbortController | undefined
  async function reload() {
    current?.abort()
    const run = new AbortController()
    current = run
    issue.value = ''
    busy.value = true
    try {
      const value = await loader(run.signal)
      if (current === run) data.value = value
    } catch (error) {
      if (current === run && !run.signal.aborted) {
        data.value = undefined
        issue.value = describeError(error).message
      }
    } finally {
      if (current === run) busy.value = false
    }
  }
  onScopeDispose(() => current?.abort())
  return { data, busy, issue, reload }
}

export function useAction({ inlineError = false } = {}) {
  const toast = useToast()
  const busy = ref(false)
  const issue = ref('')
  async function perform<T>(action: () => Promise<T>, success: string) {
    if (busy.value) return { ok: false as const }
    issue.value = ''
    busy.value = true
    try {
      const result = await action()
      toast.add({ severity: 'success', summary: success, life: 2500 })
      return { ok: true as const, result }
    } catch (error) {
      issue.value = describeError(error).message
      if (!inlineError) toast.add({ severity: 'error', summary: issue.value, life: 4200 })
      return { ok: false as const }
    } finally { busy.value = false }
  }
  return { actionBusy: busy, actionIssue: issue, perform }
}
