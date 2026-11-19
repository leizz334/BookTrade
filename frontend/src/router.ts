import { createRouter, createWebHistory } from 'vue-router'
import type { useAuth } from './stores/auth'

export function buildRouter(auth: ReturnType<typeof useAuth>) {
  const router = createRouter({
    history: createWebHistory(),
    scrollBehavior(to, from, saved) {
      if (saved) return saved
      if (to.path === from.path) return
      return { top: 0 }
    },
    routes: [
      { path: '/', name: 'home', component: () => import('./views/HomeView.vue'), meta: { title: '发现好书' } },
      { path: '/login', name: 'login', component: () => import('./views/EntryView.vue'), meta: { title: '登录' } },
      { path: '/seller', component: () => import('./layouts/DashboardLayout.vue'), meta: { auth: true },
        children: [{ path: '', name: 'seller', component: () => import('./views/EntryView.vue'), meta: { title: '卖家中心' } }] },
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
