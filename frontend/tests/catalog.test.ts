import { describe, expect, it } from 'vitest'
import { mount } from '@vue/test-utils'
import { boundedPage, featuredBooks, filterText, languageLabel, publicationDate } from '../src/lib/catalog'
import PagerNav from '../src/components/PagerNav.vue'
import BookCover from '../src/components/BookCover.vue'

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

it('retains the reported publication precision instead of inventing a day', () => {
  expect(publicationDate('1999-05-01', 'month')).toBe('1999年5月')
  expect(publicationDate('1999-01-01', 'year')).toBe('1999年')
  expect(publicationDate('1999-05-02', 'day')).toBe('1999年5月2日')
  expect(publicationDate('invalid')).toBe('—')
})

it('falls back to the existing paper cover after an image error and retries a new URL', async () => {
  const cover = mount(BookCover, { props: { uid: 'demo', title: '演示书目', author: '演示作者', coverUrl: '/covers/first.jpg' } })
  expect(cover.find('img').exists()).toBe(true)
  await cover.find('img').trigger('error')
  expect(cover.find('img').exists()).toBe(false)
  expect(cover.find('.paper-cover').text()).toContain('演示书目')
  await cover.setProps({ coverUrl: '/covers/second.jpg' })
  expect(cover.find('img').attributes('src')).toBe('/covers/second.jpg')
})

it('never loads unsupported cover schemes and handles unknown covers', () => {
  for (const coverUrl of [undefined, null, '', 'javascript:alert(1)', 'data:image/svg+xml,unknown']) {
    const cover = mount(BookCover, { props: { uid: 'demo', title: '演示书目', author: '演示作者', coverUrl } })
    expect(cover.find('img').exists()).toBe(false)
    expect(cover.find('.paper-cover').exists()).toBe(true)
    cover.unmount()
  }
})
