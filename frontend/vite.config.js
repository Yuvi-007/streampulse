import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// Local `npm run dev` reads the repo-root .env (VITE_API_URL, VITE_WS_URL, DEMO_*).
// The Docker build has no .env in context, so the app falls back to same-origin URLs and
// nginx proxies /api and /ws to the backend service.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  envDir: '..',
  envPrefix: ['VITE_', 'DEMO_'],
  server: { port: 5173, host: true },
  build: {
    rollupOptions: {
      output: {
        manualChunks: {
          react: ['react', 'react-dom', 'react-router-dom'],
          charts: ['recharts'],
        },
      },
    },
  },
})
