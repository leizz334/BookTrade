<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { ArrowLeft, Bookmark, MessageSquarePlus, Pencil, Star, Trash2 } from 'lucide-vue-next'
import { useRoute, useRouter } from 'vue-router'
import Dialog from 'primevue/dialog'
import { catalog, reviews, tags, type Review, type Tag } from '../api/catalog'
import { discovery } from '../api/discovery'
import { displayDate, languageLabel, publicationDate } from '../lib/catalog'
import { useAction, useResource } from '../lib/resource'
import { useAuth } from '../stores/auth'
import BookCover from '../components/BookCover.vue'
import ListingGallery from '../components/ListingGallery.vue'
import BookEditor from '../components/BookEditor.vue'
import ConfirmBox from '../components/ConfirmBox.vue'
import ResourceState from '../components/ResourceState.vue'

const route = useRoute()
const router = useRouter()
const auth = useAuth()
const uid = computed(() => String(route.params.uid ?? ''))
const { data: book, busy, issue, reload } = useResource((signal) => catalog.detail(uid.value, signal))
const { actionBusy, actionIssue, perform } = useAction()
const editable = computed(() => auth.authenticated && (auth.role === 'admin' || auth.profile?.books.some((item) => item.uid === uid.value)))
const editor = ref(false)
const deletingBook = ref(false)
const reviewDialog = ref(false)
const editingReview = ref<Review>()
const deletingReview = ref<Review>()
const confirmReview = ref(false)
const reviewText = ref('')
const rating = ref(5)
const tagDialog = ref(false)
const tagChoices = ref<Tag[]>([])
const tagBusy = ref(false)
const selectedTag = ref('')
const availableTags = computed(() => tagChoices.value.filter((tag) => !book.value?.tags.some((item) => item.uid === tag.uid)))

watch(uid, () => { void reload() }, { immediate: true })
const favorited = ref(false)
watch(uid, () => { favorited.value = false })
async function favorite() {
  const target = uid.value
  const result = await perform(() => discovery.add(target), '已加入收藏')
  if (result.ok && target === uid.value) favorited.value = true
}
function canEditReview(review: Review) {
  return auth.authenticated && (auth.role === 'admin' || auth.profile?.uid === review.user_uid)
}
function editReview(review?: Review) {
  actionIssue.value = ''
  editingReview.value = review
  reviewText.value = review?.review_text ?? ''
  rating.value = review?.rating ?? 5
  reviewDialog.value = true
}
async function saveReview() {
  const body = { rating: Number(rating.value), review_text: reviewText.value.trim() }
  if (!body.review_text) { actionIssue.value = '请填写书评。'; return }
  const reply = await perform(
    () => editingReview.value ? reviews.update(editingReview.value.uid, body) : reviews.create(uid.value, body),
    '书评已保存',
  )
  if (reply.ok) { reviewDialog.value = false; await reload() }
}
function askReviewDelete(review: Review) {
  deletingReview.value = review
  confirmReview.value = true
}
async function removeReview() {
  if (!deletingReview.value) return
  const id = deletingReview.value.uid
  const result = await perform(() => reviews.remove(id), '书评已删除')
  if (result.ok) { confirmReview.value = false; await reload() }
}
async function removeBook() {
  const result = await perform(() => catalog.remove(uid.value), '书目已删除')
  if (result.ok) { await auth.loadProfile().catch(() => undefined); await router.push('/books') }
}
async function chooseTags() {
  selectedTag.value = actionIssue.value = ''
  tagDialog.value = true
  tagBusy.value = true
  try { tagChoices.value = await tags.list() }
  catch { tagChoices.value = []; actionIssue.value = '无法加载标签，请关闭后重试。' }
  finally { tagBusy.value = false }
}
async function linkTag() {
  const result = await perform(() => tags.link(uid.value, [selectedTag.value]), '已关联标签')
  if (result.ok) { tagDialog.value = false; await reload() }
}
</script>

<template>
  <section class="shell page-space">
    <RouterLink to="/books" class="text-action mb-6"><ArrowLeft :size="16" /> 返回公开书库</RouterLink>
    <ResourceState :busy="busy" :issue="issue" @retry="reload">
      <template v-if="book">
        <div class="detail-grid">
          <div class="detail-cover"><BookCover :uid="book.uid" :title="book.title" :author="book.author" :cover-url="book.cover_url" /></div>
          <div class="detail-summary">
            <p class="eyebrow mb-3">图书资料</p><h1>{{ book.title }}</h1><p class="muted mt-3 text-lg">{{ book.author }}</p>
            <dl class="detail-specs">
              <div><dt>出版社</dt><dd>{{ book.publisher }}</dd></div>
              <div><dt>出版日期</dt><dd>{{ publicationDate(book.published_date, book.published_date_precision) }}</dd></div>
              <div><dt>语言</dt><dd>{{ languageLabel(book.language) }}</dd></div>
              <div><dt>页数</dt><dd>{{ book.page_count == null ? '未知（来源未提供）' : book.page_count + ' 页' }}</dd></div>
              <div v-if="book.isbn"><dt>ISBN</dt><dd>{{ book.isbn }}</dd></div>
            </dl>
            <p v-if="book.description" class="muted mb-4">{{ book.description }}</p>
            <div v-if="book.tags.length" class="flex gap-2 flex-wrap">
              <span v-for="tag in book.tags" :key="tag.uid" class="book-language"><Bookmark :size="13" class="inline" /> {{ tag.name }}</span>
            </div>
            <div class="flex gap-3 flex-wrap mt-6">
              <a href="#book-offers" class="button button-outline">查看在售商品</a>
              <RouterLink v-if="auth.authenticated" :to="{ name: 'seller', query: { book: book.uid } }" class="button">上架此书</RouterLink>
              <button v-if="auth.authenticated" class="button button-outline" type="button" :disabled="actionBusy || favorited" @click="favorite">{{ favorited ? '已加入收藏' : '收藏此书' }}</button>
              <template v-if="editable">
                <button class="button button-outline" type="button" @click="editor = true"><Pencil :size="16" /> 编辑书目</button>
                <button class="button button-outline" type="button" @click="chooseTags">关联标签</button>
                <button class="button button-danger" type="button" @click="deletingBook = true"><Trash2 :size="16" /> 删除</button>
              </template>
            </div>
          </div>
        </div>
        <section id="book-offers" class="review-section">
          <div class="section-heading">
            <div><h2>在售商品</h2><p class="muted mt-2">比较这本书的卖家与报价。</p></div>
            <RouterLink class="button button-outline" :to="{ name: 'market', query: { book_uid: book.uid } }">全部报价</RouterLink>
          </div>
          <ListingGallery :book-uid="book.uid" :limit="3" />
        </section>

        <section class="review-section">
          <div class="section-heading">
            <div><p class="eyebrow mb-2">阅读笔记</p><h2>社区书评 <span class="muted text-sm">({{ book.reviews.length }})</span></h2></div>
            <button v-if="auth.authenticated" class="button" type="button" @click="editReview()"><MessageSquarePlus :size="17" /> 写书评</button>
            <RouterLink v-else :to="{ name: 'login', query: { next: route.fullPath } }" class="button button-outline">登录写书评</RouterLink>
          </div>
          <ResourceState :busy="false" issue="" :empty="!book.reviews.length" empty-text="还没有人写下读后感。">
            <article v-for="review in book.reviews" :key="review.uid" class="panel review-card">
              <div class="flex items-center flex-wrap gap-3">
                <span class="review-score"><Star :size="16" fill="currentColor" /> {{ review.rating }} / 5</span>
                <span class="muted text-sm">{{ displayDate(review.update_at || review.created_at) }}</span>
                <div v-if="canEditReview(review)" class="ml-auto flex gap-3">
                  <button class="text-action" type="button" @click="editReview(review)">编辑</button>
                  <button class="text-action" type="button" @click="askReviewDelete(review)">删除</button>
                </div>
              </div>
              <p>{{ review.review_text }}</p>
            </article>
          </ResourceState>
        </section>
      </template>
    </ResourceState>

    <BookEditor v-if="book" v-model="editor" :book="book" @saved="reload" />
    <ConfirmBox v-model="deletingBook" title="删除这条书目？" message="删除会同时移除其书评和标签关联。" action="删除书目" :busy="actionBusy" @confirm="removeBook" />
    <ConfirmBox v-model="confirmReview" title="删除这篇书评？" message="删除后该书评将从书目详情移除。" action="删除书评" :busy="actionBusy" @confirm="removeReview" />

    <Dialog v-model:visible="reviewDialog" modal :header="editingReview ? '编辑书评' : '发表书评'" class="app-dialog">
      <form class="grid gap-4" @submit.prevent="saveReview">
        <label class="field">评分<select v-model.number="rating"><option v-for="n in 5" :key="n" :value="n">{{ n }} 分</option></select></label>
        <label class="field">我的读后感<textarea v-model="reviewText" required maxlength="2000" rows="4" /></label>
        <p v-if="actionIssue" class="error-line" role="alert">{{ actionIssue }}</p>
        <button class="button" type="submit" :disabled="actionBusy">保存书评</button>
      </form>
    </Dialog>

    <Dialog v-model:visible="tagDialog" modal header="为书目关联标签" class="app-dialog">
      <form class="grid gap-4" @submit.prevent="linkTag">
        <label class="field">可选标签<select v-model="selectedTag" required :disabled="tagBusy">
          <option value="">{{ tagBusy ? '正在加载…' : availableTags.length ? '请选择' : '暂无可关联标签' }}</option>
          <option v-for="tag in availableTags" :key="tag.uid" :value="tag.name">{{ tag.name }}</option>
        </select></label>
        <p v-if="actionIssue" class="error-line" role="alert">{{ actionIssue }}</p>
        <button class="button" type="submit" :disabled="actionBusy || !selectedTag">关联标签</button>
      </form>
    </Dialog>
  </section>
</template>
