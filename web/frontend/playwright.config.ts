import { defineConfig } from '@playwright/test'

export default defineConfig({
  testDir: './e2e',
  use: {
    baseURL: 'http://127.0.0.1:3000',
    channel: process.platform === 'win32' ? 'chrome' : undefined,
    reducedMotion: 'reduce',
    screenshot: 'only-on-failure',
  },
  projects: [
    { name: 'desktop', use: {viewport:{width:1440,height:970}} },
    { name: 'mobile', use: {viewport:{width:390,height:844},isMobile:true,hasTouch:true} },
  ],
  webServer: {
    command: 'python -B -m uvicorn web.backend.main:app --host 127.0.0.1 --port 3000',
    env: {DASHBOARD_SOURCE:'preview'},
    cwd:'../..', url:'http://127.0.0.1:3000/api/health', reuseExistingServer:!process.env.CI && !process.env.DASHBOARD_PREVIEW_DIR,
  },
})
