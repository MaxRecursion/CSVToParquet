import { readFile } from 'node:fs/promises';
import { expect, test } from '@playwright/test';

async function open(page) {
    await page.goto('/benchmark/?automation=1');
    await page.waitForFunction(() => window.csvParquetBenchmark?.ready);
    await page.getByTestId('size-select').selectOption('10000');
}

async function dashboards(page) {
    return await page.evaluate(async () => [
        await window.csvParquetBenchmark.snapshot(), await window.csvParquetBenchmark.comparisonSnapshot()
    ]);
}

test('side-by-side JSON and Parquet agree before and after filters, grouping, sorting and pagination', async ({ page, baseURL }) => {
    const foreignRequests = [];
    const origin = new URL(baseURL).origin;
    await page.context().route(url => ['http:', 'https:'].includes(url.protocol) && url.origin !== origin, async route => {
        foreignRequests.push(route.request().url());
        await route.abort();
    });
    await open(page);
    await page.getByTestId('comparison-enabled').check();
    await page.getByTestId('load-dashboard').click();
    await expect(page.getByTestId('status')).toContainText('Dashboard ready');
    const [initial, parquet] = await dashboards(page);
    expect(parquet).toEqual(initial);
    expect(initial.totals.count).toBe(10000);
    expect(initial.rows.some(row => row.n === null)).toBeTruthy();
    expect(initial.rows.some(row => row.n !== null)).toBeTruthy();
    expect(initial.rows.every(row => row.ts.startsWith(row.dt) && row.ts.endsWith('Z'))).toBeTruthy();

    await page.getByTestId('region-filter').selectOption('Europe');
    await expect.poll(async () => (await dashboards(page))[0].regions.map(group => group.key)).toEqual(['Europe']);
    await page.getByTestId('division-filter').selectOption('Services');
    await expect.poll(async () => (await dashboards(page))[0].rows.every(row => row.d === 'Services')).toBe(true);
    await page.getByTestId('group-by').selectOption('center');
    const centerKeys = initial.centers.map(center => center.key);
    await expect.poll(async () => centerKeys.includes((await dashboards(page))[0].groups[0]?.key)).toBe(true);
    await page.getByTestId('then-group-by').selectOption('country');
    await expect.poll(async () => (await dashboards(page))[0].groups[0]?.secondary).toMatch(/^(DE|FR|GB)$/);
    await page.getByTestId('sort-by').selectOption('variance');
    await page.getByTestId('sort-direction').selectOption('desc');
    const variance = row => Math.round(row.a * 100) - Math.round(row.b * 100);
    const isSorted = rows => rows.every((row, index) => index === 0 || variance(row) < variance(rows[index - 1]) ||
        (variance(row) === variance(rows[index - 1]) && row.id > rows[index - 1].id));
    await expect.poll(async () => isSorted((await dashboards(page))[0].rows)).toBe(true);
    const [first] = await dashboards(page);
    await page.getByTestId('page-next').click();
    await expect(page.getByText(/Page 2 of/)).toBeVisible();
    const [second, comparison] = await dashboards(page);
    expect(comparison).toEqual(second);
    expect(second.totals).toEqual(first.totals);
    expect(second.rows[0].id).not.toBe(first.rows[0].id);
    expect(second.rows.every(row => row.r === 'Europe' && row.d === 'Services')).toBeTruthy();
    expect(variance(second.rows[0])).toBeLessThanOrEqual(variance(first.rows.at(-1)));
    expect(foreignRequests).toEqual([]);
});

test('DuckDB SQL agrees with server LINQ for every order and an empty result', async ({ page, request }) => {
    await open(page);
    const baseQuery = { size: 10000, region: 'Europe', currency: 'EUR', period: '2024-06', descending: true,
        page: 1, pageSize: 4, group: 'period', thenGroup: '' };
    const filters = ['id', 'actual', 'variance', 'timestamp', 'center'].map(sort => ({ ...baseQuery, sort }));
    filters.push({ ...baseQuery, sort: 'timestamp', region: "No match ' Ω" });
    const snapshots = await page.evaluate(async filters => {
        const duckdb = await import(new URL('bench-duckdb.js', document.baseURI).href);
        await duckdb.init();
        await duckdb.register(new URL('../api/benchmark/data/parquet?size=10000&compression=snappy', document.baseURI));
        try {
            const snapshots = [];
            for (const filter of filters) snapshots.push((await duckdb.query(filter)).snapshot);
            return snapshots;
        } finally {
            await duckdb.release();
            await duckdb.reset();
        }
    }, filters);
    for (let index = 0; index < filters.length; index++) {
        const params = new URLSearchParams(Object.entries(filters[index]));
        const response = await request.get(`/api/benchmark/data/aggregate?${params}`);
        expect(response.ok()).toBeTruthy();
        const expected = await response.json();
        // DuckDB outputs exact decimal strings across the JS boundary. The synthetic values are within safe cents range.
        const normalize = value => JSON.stringify(value, (key, item) => {
            if (['actual', 'budget', 'forecast', 'a', 'b', 'f'].includes(key)) return Number(item).toFixed(2);
            if (key === 'ts') return new Date(item).toISOString();
            return item;
        });
        expect(JSON.parse(normalize(snapshots[index]))).toEqual(JSON.parse(normalize(expected)));
    }
});

test('run button measures payloads and exports JSON and CSV', async ({ page }) => {
    await open(page);
    await page.getByTestId('benchmark-mode').selectOption('cold');
    await page.getByTestId('repetitions').fill('1');
    await page.getByTestId('engine-select').selectOption('parquet');
    await page.getByTestId('benchmark-scope').selectOption('selected');
    await page.getByTestId('run-benchmark').click();
    await expect(page.getByTestId('status')).toContainText('Benchmark complete · 1 measured samples');
    await expect(page.getByTestId('benchmark-results')).toContainText('Parquet');
    const save = async testId => {
        const pending = page.waitForEvent('download');
        await page.getByTestId(testId).click();
        const download = await pending;
        return await readFile(await download.path(), 'utf8');
    };
    const [measurement] = JSON.parse(await save('export-json'));
    expect(measurement.engine).toBe('parquet');
    expect(measurement.initializeMs).toBeGreaterThan(0);
    expect(measurement.network.transferBytes).toBeGreaterThanOrEqual(measurement.network.encodedBytes);
    expect(measurement.network.encodedBytes).toBeGreaterThan(0);
    expect(measurement.network.serverTiming.parquet).toBeGreaterThanOrEqual(0);
    expect(measurement.queryMs).toBeGreaterThan(0);
    expect(measurement.filterMs).toBeGreaterThan(0);
    expect(measurement.dependencies.some(entry => entry.name.endsWith('duckdb-eh.wasm') && entry.encodedBytes > 0)).toBeTruthy();
    expect(measurement.memory.managedAfterBytes).toBeGreaterThan(0);
    const csv = await save('export-csv');
    expect(csv).toContain('"endToEndMs"');
    expect(csv).toContain('"network.encodedBytes"');
});
