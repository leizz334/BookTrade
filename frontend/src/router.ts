import { createRouter, createWebHistory } from 'vue-router'
import type { RouterHistory } from 'vue-router'
import type { useAuth } from './stores/auth'

const accountView = () => import('./views/AuthView.vue')

export function buildRouter(auth: ReturnType<typeof useAuth>, history: RouterHistory = createWebHistory()) {
  const router = createRouter({
    history,
    scrollBehavior(to, from, saved) {
      if (saved) return saved
      if (to.path === from.path) return
      return { top: 0 }
    },
    routes: [
      { path: '/', name: 'home', component: () => import('./views/HomeView.vue'), meta: { title: '发现好书' } },
      { path: '/books', name: 'catalog', component: () => import('./views/CatalogView.vue'), meta: { title: '探寻书目' } },
      { path: '/books/:uid', name: 'book', component: () => import('./views/BookDetailView.vue'), meta: { title: '图书详情' } },
      { path: '/popular', name: 'popular', component: () => import('./views/DiscoveryView.vue'), meta: { title: '热门图书榜' } },
      { path: '/favorites', name: 'favorites', component: () => import('./views/DiscoveryView.vue'), meta: { title: '我的收藏', auth: true } },
      { path: '/flash-sales', name: 'flash-sales', component: () => import('./views/FlashSalesView.vue'), meta: { title: '限时抢购' } },
      { path: '/flash-sales/requests/:id', name: 'flash-result', component: () => import('./views/FlashResultView.vue'), meta: { title: '抢购结果', auth: true } },
      { path: '/flash-sales/:uid', name: 'flash-detail', component: () => import('./views/FlashDetailView.vue'), meta: { title: '活动详情' } },
      { path: '/market', name: 'market', component: () => import('./views/MarketView.vue'), meta: { title: '二手书市' } },
      { path: '/listings/:uid', name: 'listing', component: () => import('./views/ListingDetailView.vue'), meta: { title: '商品详情' } },
      { path: '/login', name: 'login', component: accountView, meta: { title: '登录' } },
      { path: '/signup', name: 'signup', component: accountView, meta: { title: '注册' } },
      { path: '/forgot', name: 'forgot', component: accountView, meta: { title: '找回密码' } },
      { path: '/resend', name: 'resend', component: accountView, meta: { title: '重发验证' } },
      { path: '/verify/:token?', name: 'verify', component: accountView, meta: { title: '验证邮箱' } },
      { path: '/password-reset-confirm/:token', name: 'reset', component: accountView, meta: { title: '重置密码' } },
      { path: '/logout', name: 'logout', component: accountView, meta: { title: '退出登录', auth: true } },
      { path: '/orders', name: 'orders', component: () => import('./views/OrdersView.vue'), meta: { title: '我的订单', auth: true } },
      { path: '/orders/:uid', name: 'order', component: () => import('./views/OrderDetailView.vue'), meta: { title: '订单详情', auth: true } },
      { path: '/seller', component: () => import('./layouts/DashboardLayout.vue'), meta: { auth: true },
        children: [
          { path: '', name: 'seller', component: () => import('./views/SellerListingsView.vue'), meta: { title: '卖家中心' } },
          { path: 'books', name: 'seller-books', component: () => import('./views/SellerBooksView.vue'), meta: { title: '我的书目' } },
          { path: 'tags', name: 'seller-tags', component: () => import('./views/TagsAdminView.vue'), meta: { title: '标签管理', admin: true } },
        ] },
      { path: '/:pathMatch(.*)*', name: 'not-found', component: () => import('./views/EntryView.vue'), meta: { title: '页面不存在' } },
    ],
  })
  router.beforeEach(async (to) => {
    await auth.restore()
    if (to.meta.auth && !auth.authenticated) return { name: 'login', query: { next: to.fullPath } }
    if (to.meta.admin && auth.role !== 'admin') return { name: 'seller' }
  })
  router.afterEach((to) => { document.title = `${String(to.meta.title || '图书交易')} · BookTrade` })
  return router
}
