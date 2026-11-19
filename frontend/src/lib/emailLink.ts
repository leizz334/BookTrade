export function emailPage(method: string | undefined, url: string | undefined, accept: string | undefined) {
  if (method !== 'GET' || !accept?.includes('text/html')) return undefined
  const path = url?.split('?')[0]
  const match = path?.match(/^\/api\/v1\/auth\/(verify|password-reset-confirm)\/([A-Za-z0-9_.-]+)$/)
  if (match) return '/' + match[1] + '/' + match[2]
}
