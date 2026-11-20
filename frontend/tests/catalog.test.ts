import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'
import { boundedPage, featuredBooks, filterText, languageLabel } from '../src/lib/catalog'
import PagerNav from '../src/components/PagerNav.vue'

describe('catalog controls', () => {
  it('normalises filter length and one based page bounds', () => {
    expect(filterText('  Book  ')).toBe('Book')
    expect(filterText('test', 2)).toBe('te')
    expect(boundedPage('10000')).toBe(10000)
    for (const value of ['-1', '1x', '10001', ['2']]) expect(boundedPage(value)).toBe(1)
    expect(languageLabel('EN')).toBe('英文')
  })

  it('prevents disabled pagination and emits the next page', async () => {
    const pager = mount(PagerNav, { props: { page: 1, next: true } })
    const buttons = pager.findAll('button')
    expect(buttons[0].attributes('disabled')).toBeDefined()
    await buttons[1].trigger('click')
    expect(pager.emitted('change')).toEqual([[2]])
  })
})



it('selects featured books separately from new arrivals and prefers different authors', () => {
  const books = [{ author: 'New' }, { author: 'Lee' }, { author: 'Lee ' }, { author: 'Chen' }]
  expect(featuredBooks(books, 1, 3)).toEqual([books[1], books[3]])
  expect(featuredBooks(books, 4, 3)).toEqual([])
})
