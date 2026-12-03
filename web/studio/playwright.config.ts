import { defineConfig } from '@playwright/test'

const sandbox = 'http://127.0.0.1:8097'
const attached = 'http://127.0.0.1:8098'
const runtime = 'http://127.0.0.1:8099'

export default defineConfig({
  testDir: './tests',
  fullyParallel: false,
  use: {
    baseURL: sandbox,
    viewport: { width: 1440, height: 920 },
    launchOptions: { args: ['--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'] },
    trace: 'retain-on-failure',
  },
  webServer: [
    {
      command: 'go run ./cmd/studiod -listen 127.0.0.1:8097 -sandbox',
      cwd: '../..', url: sandbox + '/studio/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
    {
      command: 'go run ./cmd/worldd -management-listen 127.0.0.1:8099',
      cwd: '../..', url: runtime + '/management/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
    {
      command: 'go run ./cmd/studiod -listen 127.0.0.1:8098 -runtime ' + runtime,
      cwd: '../..', url: attached + '/studio/v1/capabilities',
      gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
    },
  ],
})
