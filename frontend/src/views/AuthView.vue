<script setup lang="ts">
import { computed, nextTick, onMounted, ref } from 'vue'
import { RouterLink, useRoute, useRouter } from 'vue-router'
import { ArrowLeft, CheckCircle2, Eye, EyeOff, MailCheck } from 'lucide-vue-next'
import InputText from 'primevue/inputtext'
import { useToast } from 'primevue/usetoast'
import { accounts } from '../api/accounts'
import { describeError } from '../api/errors'
import { safeNext } from '../lib/session'
import { signupIssue, signupServerIssue, type SignupFeedback } from '../lib/signup'
import { useAuth } from '../stores/auth'

type Mode = 'login' | 'signup' | 'forgot' | 'resend' | 'verify' | 'reset' | 'logout'
const route = useRoute()
const router = useRouter()
const auth = useAuth()
const toast = useToast()
const mode = computed(() => route.name as Mode)
const content: Record<Mode, [string, string, string]> = {
  login: ['欢迎回来', '登录后即可分享书评、发布商品和管理订单。', '登录'],
  signup: ['创建账号', '注册完成后，使用验证邮件激活你的账号。', '注册账号'],
  forgot: ['找回密码', '输入注册邮箱。若该邮箱存在，系统会发送重置链接。', '发送重置链接'],
  resend: ['重发验证邮件', '使用注册时的邮箱和密码重新申请验证邮件。', '重发验证邮件'],
  verify: ['验证邮箱', '邮箱验证结果', '验证邮箱'],
  reset: ['设置新密码', '设置一个至少 8 字符的新密码。', '更新密码'],
  logout: ['退出登录', '确认结束当前会话并返回首页。', '确认退出'],
}
const heading = computed(() => content[mode.value])
const first = ref('')
const last = ref('')
const username = ref('')
const email = ref('')
const password = ref('')
const confirm = ref('')
const show = ref(false)
const busy = ref(false)
const message = ref('')
const errorCode = ref('')
const success = ref('')
const signupField = ref<SignupFeedback['field']>()
const form = ref<HTMLFormElement>()
const resultHeading = ref<HTMLElement>()
const token = typeof route.params.token === 'string' ? route.params.token : ''
const passwordVisible = computed(() => ['login', 'signup', 'resend', 'reset'].includes(mode.value))
const newPassword = computed(() => mode.value === 'signup' || mode.value === 'reset')

function reportSignupIssue(issue: SignupFeedback) {
  signupField.value = issue.field
  message.value = issue.message
  if (issue.field) {
    const id = issue.field === 'password' ? 'auth-password' : 'signup-' + issue.field
    void nextTick(() => form.value?.querySelector<HTMLElement>('#' + id)?.focus())
  }
}

function displayError(error: unknown) {
  if (mode.value === 'signup') {
    const validation = signupServerIssue(error)
    if (validation) { reportSignupIssue(validation); return }
  }
  const failure = describeError(error)
  errorCode.value = failure.code
  message.value = mode.value === 'signup' && failure.code === 'verification_unavailable'
    ? '账号已保存，验证邮件暂未排入队列。请使用下方入口重发验证邮件。'
    : failure.message
}

async function verify() {
  if (!token) {
    message.value = '请从邮箱打开最新的验证链接。'
    return
  }
  busy.value = true
  try {
    await accounts.verify(token)
    success.value = '邮箱验证成功，现在可以登录。'
    window.history.replaceState(window.history.state, '', '/verify')
  } catch (error) { displayError(error) }
  finally { busy.value = false }
}

onMounted(() => { if (mode.value === 'verify') void verify() })

async function submit() {
  if (busy.value) return
  const current = mode.value
  message.value = errorCode.value = success.value = ''
  signupField.value = undefined
  const credentials = { email: email.value.trim(), password: password.value }
  const signup = { ...credentials, username: username.value.trim(), first_name: first.value.trim(), last_name: last.value.trim() }
  if (current === 'signup') {
    const validation = signupIssue(signup)
    if (validation) { reportSignupIssue(validation); return }
  }
  if (current === 'reset' && (!password.value.trim() || new TextEncoder().encode(password.value).length > 72)) {
    message.value = '密码不能全为空格，且最多 72 个 UTF-8 字节。'
    return
  }
  if (current === 'reset' && password.value !== confirm.value) {
    message.value = '两次输入的密码不一致。'
    return
  }
  if (current === 'reset' && !token) {
    message.value = '请从邮箱打开最新的重置链接。'
    return
  }
  busy.value = true
  try {
    if (current === 'login') {
      await auth.signIn(credentials)
      toast.add({ severity: 'success', summary: '登录成功', life: 2400 })
      await router.replace(safeNext(route.query.next))
    } else if (current === 'signup') {
      await accounts.signUp(signup)
      success.value = '账号已创建，请在邮箱中打开验证链接。没有收到邮件时，可检查垃圾邮件或重发验证。'
      void nextTick(() => resultHeading.value?.focus())
    } else if (current === 'resend') {
      await accounts.resend(credentials)
      success.value = '如果账号仍待验证，系统将发送新邮件。'
    } else if (current === 'forgot') {
      await accounts.requestReset({ email: credentials.email })
      success.value = '请检查邮箱，查看是否收到重置邮件。'
    } else if (current === 'reset') {
      await accounts.reset(token, { new_password: password.value, confirm_new_password: confirm.value })
      auth.clear()
      toast.add({ severity: 'success', summary: '密码已更新，请重新登录', life: 3000 })
      await router.replace({ name: 'login' })
    } else if (current === 'logout') {
      await auth.signOut()
      toast.add({ severity: 'success', summary: '已退出当前会话', life: 2400 })
      await router.replace('/')
    }
  } catch (error) {
    if (current === 'logout') {
      toast.add({ severity: 'warn', summary: '已清除本机会话，服务器注销未确认', life: 4500 })
      await router.replace('/')
    } else displayError(error)
  } finally {
    if (current !== 'signup' || success.value) password.value = confirm.value = ''
    busy.value = false
  }
}
</script>

<template>
  <section class="shell auth-stage">
    <RouterLink class="text-action mb-5" to="/"><ArrowLeft :size="16" /> 返回首页</RouterLink>
    <div class="auth-grid">
      <div class="auth-form">
        <p class="eyebrow mb-3">BOOKTRADE 账户</p>
        <h1>{{ heading[0] }}</h1>
        <p v-if="mode !== 'verify'" class="muted mt-3">{{ heading[1] }}</p>
        <p v-if="busy && mode === 'verify'" class="muted mt-6" role="status">正在验证邮箱…</p>
        <p v-if="message" id="auth-error" class="error-line mt-5" role="alert">{{ message }}</p>
        <p v-if="success" ref="resultHeading" tabindex="-1" class="success-line mt-5" role="status"><CheckCircle2 :size="19" />{{ success }}</p>

        <form v-if="!success && mode !== 'verify'" ref="form" class="grid gap-4 mt-6" :novalidate="mode === 'signup'" @submit.prevent="submit" :aria-busy="busy">
          <template v-if="mode === 'signup'">
            <div class="auth-pair">
              <label class="field">名<InputText id="signup-first_name" v-model="first" :disabled="busy" :aria-invalid="signupField === 'first_name' || undefined" :aria-describedby="signupField === 'first_name' ? 'auth-error' : undefined" maxlength="25" autocomplete="given-name" required /></label>
              <label class="field">姓<InputText id="signup-last_name" v-model="last" :disabled="busy" :aria-invalid="signupField === 'last_name' || undefined" :aria-describedby="signupField === 'last_name' ? 'auth-error' : undefined" maxlength="25" autocomplete="family-name" required /></label>
            </div>
            <label class="field">用户名<InputText id="signup-username" v-model="username" :disabled="busy" :aria-invalid="signupField === 'username' || undefined" :aria-describedby="signupField === 'username' ? 'signup-handle-help auth-error' : 'signup-handle-help'" autocomplete="username" autocapitalize="none" spellcheck="false" required /></label>
            <p id="signup-handle-help" class="muted text-xs -mt-2">1–8 位字母、数字或下划线</p>
          </template>
          <label v-if="mode !== 'reset' && mode !== 'logout'" class="field">邮箱
            <InputText id="signup-email" v-model="email" :disabled="busy" :aria-invalid="signupField === 'email' || undefined" :aria-describedby="signupField === 'email' ? 'auth-error' : undefined" :type="mode === 'login' ? 'text' : 'email'" inputmode="email" :autocomplete="mode === 'signup' ? 'email' : 'username'" maxlength="254" required />
          </label>
          <div v-if="passwordVisible" class="field">
            <label for="auth-password">{{ newPassword ? '新密码' : '密码' }}</label>
            <div class="password-field">
              <InputText id="auth-password" v-model="password" :disabled="busy" :aria-invalid="signupField === 'password' || undefined" :aria-describedby="signupField === 'password' ? 'auth-error' : undefined" :type="show ? 'text' : 'password'"
                :autocomplete="newPassword ? 'new-password' : 'current-password'" :minlength="newPassword ? 8 : 6" maxlength="4096" required />
              <button type="button" class="password-toggle" :aria-label="show ? '隐藏密码' : '显示密码'" @click="show = !show">
                <EyeOff v-if="show" :size="18" /><Eye v-else :size="18" />
              </button>
            </div>
          </div>
          <label v-if="mode === 'reset'" class="field">确认新密码
            <InputText v-model="confirm" type="password" autocomplete="new-password" minlength="8" maxlength="72" required />
          </label>
          <RouterLink v-if="mode === 'login'" class="text-action text-sm" to="/forgot">忘记密码？</RouterLink>
          <button class="button" type="submit" :disabled="busy">{{ busy ? '正在处理…' : heading[2] }}</button>
        </form>

        <div class="auth-links">
          <RouterLink v-if="mode === 'login'" to="/signup" class="text-action">没有账号？立即注册</RouterLink>
          <RouterLink v-else-if="mode !== 'logout'" to="/login" class="text-action">前往登录</RouterLink>
          <RouterLink v-if="mode === 'login' || mode === 'signup' || mode === 'verify' || errorCode === 'verification_unavailable'"
            to="/resend" class="text-action"><MailCheck :size="16" /> 重发验证</RouterLink>
        </div>
      </div>
      <div class="auth-art">
        <img src="/images/booktrade-hero-768.jpg" alt="" width="768" height="512" />
        <div><p>书页之间</p><strong>让你的下一本好书，从这里开始。</strong></div>
      </div>
    </div>
  </section>
</template>
