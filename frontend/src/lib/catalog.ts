export function boundedPage(value: unknown, max = 10_000): number {
  if (typeof value !== 'string' || !/^\d{1,5}$/.test(value)) return 1
  const page = Number(value)
  return page >= 1 && page <= max ? page : 1
}

export function filterText(value: unknown, max = 100): string {
  return typeof value === 'string' ? value.replaceAll(String.fromCharCode(0), '').trim().slice(0, max) : ''
}

export function languageLabel(language: string) {
  const name: Record<string, string> = { zh: '中文', en: '英文', ja: '日文', fr: '法文', es: '西班牙文', english: '英文' }
  return name[language.toLowerCase()] ?? language
}

export function displayDate(value?: string | null) {
  if (!value) return '—'
  const date = new Date(value)
  return Number.isNaN(date.valueOf()) ? value : new Intl.DateTimeFormat('zh-CN', { dateStyle: 'medium' }).format(date)
}


export function featuredBooks<T extends { author: string }>(books: readonly T[], newCount: number, limit: number): T[] {
  const byAuthor = new Map<string, T>()
  for (const book of books.slice(newCount)) {
    const name = book.author.trim().toLowerCase()
    if (!byAuthor.has(name)) byAuthor.set(name, book)
  }
  return [...byAuthor.values()].slice(0, limit)
}

export function publicationDate(value: string, precision: 'day' | 'month' | 'year' = 'day'): string {
  const parts = value.match(/^(\d{4})-(\d{2})-(\d{2})$/)
  if (!parts) return '—'
  if (precision === 'year') return `${parts[1]}年`
  if (precision === 'month') return `${parts[1]}年${Number(parts[2])}月`
  return `${parts[1]}年${Number(parts[2])}月${Number(parts[3])}日`
}
