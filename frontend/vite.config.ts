import { defineConfig, loadEnv, type Connect, type Plugin } from 'vite'
import vue from '@vitejs/plugin-vue'
import tailwindcss from '@tailwindcss/vite'

import { emailPage } from './src/lib/emailLink'

function emailNavigation(): Plugin {
  const redirect: Connect.NextHandleFunction = (req, res, next) => {
    const location = emailPage(req.method, req.url, req.headers.accept)
    if (!location) return next()
    res.writeHead(302, { Location: location, 'Cache-Control': 'no-store', 'Referrer-Policy': 'no-referrer' }).end()
  }
  return {
    name: 'booktrade-email-navigation',
    configureServer(server) { server.middlewares.use(redirect) },
    configurePreviewServer(server) { server.middlewares.use(redirect) },
  }
}

export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const target = env.BACKEND_URL || 'http://127.0.0.1:8013'
  const proxy = { '/api': { target, changeOrigin: true } }
  return {
    plugins: [emailNavigation(), vue(), tailwindcss()],
    server: {
      host: '127.0.0.1', port: 5180, strictPort: true, proxy,
      watch: { ignored: ['**/playwright-report/**', '**/test-results/**', '**/.e2e-fixture.json'] },
    },
    preview: { host: '127.0.0.1', port: 4180, strictPort: true, proxy },
  }
})
