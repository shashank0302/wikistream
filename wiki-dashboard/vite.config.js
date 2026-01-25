import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

export default defineConfig({
  plugins: [react()],
  define: {
    // Polyfill for 'global' used by sockjs-client
    global: 'globalThis',
  },
  server: {
    port: 3000,
    // Proxy to avoid CORS issues during development
    proxy: {
      '/ws': {
        target: 'http://localhost:9090',
        ws: true,
        changeOrigin: true
      }
    }
  }
})
