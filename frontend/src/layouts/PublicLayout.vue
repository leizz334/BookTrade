<script setup lang="ts">
import { BookOpen, Search, CircleUserRound, Menu, X } from 'lucide-vue-next'
import { ref, watch } from 'vue'
import { useRoute } from 'vue-router'
import { useAuth } from '../stores/auth'

const auth = useAuth()
const route = useRoute()
const mobile = ref(false)
const menu = ref<HTMLDetailsElement>()
watch(() => route.fullPath, () => {
  mobile.value = false
  if (menu.value) menu.value.open = false
})
</script>

<template>
  <a class="skip-link" href="#content">跳至内容</a>
  <header class="site-header">
    <div class="site-header-inner shell">
      <RouterLink to="/" class="brand" aria-label="BookTrade 首页">
        <span class="brand-mark"><BookOpen :size="20" /></span><span>BookTrade</span>
      </RouterLink>
      <nav class="main-nav" :class="{ 'mobile-open': mobile }" aria-label="主导航">
        <RouterLink to="/">首页</RouterLink>
        <RouterLink to="/books">探寻书目</RouterLink>
        <RouterLink to="/market">二手书市</RouterLink>
        <RouterLink to="/popular">热门榜</RouterLink>
        <RouterLink to="/flash-sales">限时抢购</RouterLink>
      </nav>
      <div class="header-actions">
        <RouterLink to="/books" class="icon-button header-search" aria-label="搜索书目"><Search :size="19" /></RouterLink>
        <details v-if="auth.authenticated" ref="menu" class="account-menu">
          <summary><CircleUserRound :size="19" /><span>{{ auth.profile?.first_name }}</span></summary>
          <div class="account-links">
            <RouterLink to="/orders">我的订单</RouterLink>
            <RouterLink to="/favorites">我的收藏</RouterLink>
            <RouterLink to="/seller">卖家中心</RouterLink>
            <RouterLink v-if="auth.role === 'admin'" to="/seller/tags">标签管理</RouterLink>
            <RouterLink to="/logout">退出登录</RouterLink>
          </div>
        </details>
        <RouterLink v-else to="/login" class="button button-small"><CircleUserRound :size="16" /> 登录</RouterLink>
        <button class="icon-button mobile-toggle" type="button" :aria-expanded="mobile" :aria-label="mobile ? '关闭导航' : '打开导航'" @click="mobile = !mobile">
          <X v-if="mobile" :size="20" /><Menu v-else :size="20" />
        </button>
      </div>
    </div>
  </header>
  <main id="content" class="site-main" tabindex="-1"><slot /></main>
  <footer class="site-footer">
    <div class="shell footer-inner">
      <RouterLink to="/" class="brand"><span class="brand-mark"><BookOpen :size="18" /></span><span>BookTrade</span></RouterLink>
      <nav aria-label="页脚导航"><RouterLink to="/books">探寻书目</RouterLink><RouterLink to="/market">二手书市</RouterLink><RouterLink to="/seller">卖家中心</RouterLink></nav>
      <p>图书社区与交易平台</p>
    </div>
  </footer>
</template>
