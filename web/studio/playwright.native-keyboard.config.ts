import { defineConfig } from '@playwright/test'

const sandboxPort = Number(process.env.WF_STUDIO_SANDBOX_PORT ?? '8097')
if (!Number.isInteger(sandboxPort) || sandboxPort < 1 || sandboxPort > 65535) {
  throw new Error('Invalid Studio sandbox port.')
}
const origin = 'http://127.0.0.1:' + sandboxPort

export default defineConfig({
  testDir: './tests',
  testMatch: 'native-keyboard-layout.spec.ts',
  workers: 1,
  use: {
    baseURL: origin,
    headless: false,
    viewport: { width: 1440, height: 920 },
    launchOptions: {
      executablePath: process.env.WF_STUDIO_TEST_CHROMIUM,
      args: ['--use-gl=angle', '--use-angle=swiftshader', '--enable-unsafe-swiftshader'],
    },
    actionTimeout: 8_000,
  },
  webServer: {
    command: 'web/studio/.build/studiod -listen 127.0.0.1:' + sandboxPort + ' -sandbox -scenario mmo-seamless',
    cwd: '../..',
    url: origin + '/studio/v1/capabilities',
    gracefulShutdown: { signal: 'SIGTERM', timeout: 3000 },
  },
})
