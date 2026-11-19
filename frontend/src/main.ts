import { createApp } from 'vue'
import { createPinia } from 'pinia'
import PrimeVue from 'primevue/config'
import ToastService from 'primevue/toastservice'
import Aura from '@primeuix/themes/aura'
import { definePreset } from '@primeuix/themes'
import App from './App.vue'
import { installSession } from './api/http'
import { buildRouter } from './router'
import { useAuth } from './stores/auth'
import './style.css'

const preset = definePreset(Aura, {
  semantic: { primary: { 50: '#edf4ed', 100: '#dcebdc', 200: '#b9d5bb', 300: '#8ab491', 400: '#5c9569',
    500: '#417650', 600: '#315f40', 700: '#264b34', 800: '#1e3c2a', 900: '#163123', 950: '#10231a' } },
})
const app = createApp(App)
const pinia = createPinia()
app.use(pinia)
const auth = useAuth(pinia)
installSession({ access: () => auth.tokens?.access_token, epoch: () => auth.epoch, refresh: auth.refresh })
app.use(buildRouter(auth))
app.use(PrimeVue, {
  theme: { preset, options: { darkModeSelector: '.booktrade-dark' } },
  locale: { aria: { close: '关闭' }, emptyMessage: '暂无记录' },
  ripple: false,
})
app.use(ToastService)
app.mount('#app')
