import { readFile } from 'node:fs/promises';
import { expect, test } from '@playwright/test';

for (const engine of ['rust', 'c']) {
    test(`the Blazor dashboard reads ${engine} ZSTD Parquet in DuckDB WASM`, async ({ page, request }) => {
        test.skip(process.env.NATIVE_UPLOAD_TESTS !== '1', 'Requires the opt-in native conversion host');
        const schema = JSON.parse(await readFile(new URL('../rust-comparison/finance-schema.json', import.meta.url), 'utf8'));
        const source = await request.get('/api/benchmark/data/json?size=40000&encoding=identity');
        expect(source.ok()).toBeTruthy();
        const parquet = await request.post(`/api/convert/${engine}/json-to-parquet?level=3`, {
            data: await source.body(),
            headers: { 'Content-Type': 'application/json', 'X-Parquet-Schema': JSON.stringify(schema) }
        });
        expect(parquet.ok()).toBeTruthy();
        let reads = 0;
        await page.route('**/api/benchmark/data/parquet?**', async route => {
            reads++;
            await route.fulfill({ response: parquet });
        });
        await page.goto('/benchmark/?automation=1');
        await page.waitForFunction(() => window.csvParquetBenchmark?.ready);
        await page.getByTestId('size-select').selectOption('40000');
        await page.getByTestId('comparison-enabled').check();
        await page.getByTestId('load-dashboard').click();
        await expect(page.getByTestId('status')).toContainText('Dashboard ready');
        const snapshots = () => page.evaluate(async () => [
            await window.csvParquetBenchmark.snapshot(), await window.csvParquetBenchmark.comparisonSnapshot()
        ]);
        const [linq, sql] = await snapshots();
        expect(reads).toBeGreaterThan(0);
        expect(sql.totals.count).toBe(40000);
        expect(sql).toEqual(linq);
        await page.getByTestId('region-filter').selectOption('Europe');
        await expect.poll(async () => (await snapshots())[1].regions.map(group => group.key)).toEqual(['Europe']);
        const [filteredLinq, filteredSql] = await snapshots();
        expect(filteredSql).toEqual(filteredLinq);
    });
}
