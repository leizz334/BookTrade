<script setup lang="ts">
import { BookOpen, Tags, Package, LayoutDashboard, ShoppingBag } from 'lucide-vue-next'
import { useAuth } from '../stores/auth'
const auth = useAuth()
</script>

<template>
  <div class="shell workbench">
    <aside class="workbench-sidebar">
      <p class="eyebrow flex items-center gap-2"><LayoutDashboard :size="16" /> 交易工作台</p>
      <strong>{{ auth.profile?.first_name }} {{ auth.profile?.last_name }}</strong>
      <nav aria-label="工作台导航">
        <RouterLink to="/seller"><Package :size="18" /> 我的商品</RouterLink>
        <RouterLink to="/seller/books"><BookOpen :size="18" /> 我的书目</RouterLink>
        <RouterLink to="/orders"><ShoppingBag :size="18" /> 我的订单</RouterLink>
        <RouterLink v-if="auth.role === 'admin'" to="/seller/tags"><Tags :size="18" /> 标签管理</RouterLink>
      </nav>
    </aside>
    <section class="workbench-content"><RouterView /></section>
  </div>
</template>
