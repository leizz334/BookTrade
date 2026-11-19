import { defineConfig, loadEnv } from 'vite'
import vue from '@vitejs/plugin-vue'
import tailwindcss from '@tailwindcss/vite'

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const target = env.BACKEND_URL || 'http://127.0.0.1:8013'
  const proxy = { '/api': { target, changeOrigin: true } }
  return {
    plugins: [vue(), tailwindcss()],
    server: { host: '127.0.0.1', port: 5180, strictPort: true, proxy },
    preview: { host: '127.0.0.1', port: 4180, strictPort: true, proxy },
  }
})
