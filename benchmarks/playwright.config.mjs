import { defineConfig } from '@playwright/test';

export default defineConfig({
    testDir: './tests',
    timeout: 120_000,
    expect: { timeout: 30_000 },
    fullyParallel: false,
    workers: 1,
    use: {
        browserName: 'chromium',
        channel: process.env.BENCH_BROWSER_CHANNEL || undefined,
        baseURL: process.env.BENCH_URL ?? 'http://127.0.0.1:5100',
        viewport: { width: 1440, height: 1000 }
    }
});
