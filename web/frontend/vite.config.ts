import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: {
    rolldownOptions: {
      output: {
        codeSplitting: {
          groups: [
            { name: 'canvas', test: /node_modules[\\/]zrender[\\/]/ },
            { name: 'charts', test: /node_modules[\\/]echarts[\\/]/ },
            { name: 'ui', test: /node_modules[\\/](react|react-dom|@radix-ui|@tanstack)[\\/]/ },
          ],
        },
      },
    },
  },
  server: { host: '127.0.0.1', proxy: { '/api': 'http://127.0.0.1:8000' } },
})
