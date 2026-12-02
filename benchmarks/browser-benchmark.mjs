import { execFile as execFileCallback } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { arch, cpus, platform, release, totalmem } from 'node:os';
import { dirname, resolve } from 'node:path';
import { promisify } from 'node:util';
import { chromium } from 'playwright';

const profiles = {
    loopback: null,
    fast4g: { latency: 45, downloadThroughput: 2_500_000, uploadThroughput: 625_000, offline: false },
    slow4g: { latency: 100, downloadThroughput: 625_000, uploadThroughput: 187_500, offline: false }
};
const cases = {
    json: { engine: 'json' },
    br: { engine: 'compressed-json', jsonCodec: 'br' },
    gzip: { engine: 'compressed-json', jsonCodec: 'gzip' },
    zstd: { engine: 'parquet', parquetCodec: 'zstd' },
    snappy: { engine: 'parquet', parquetCodec: 'snappy' },
    uncompressed: { engine: 'parquet', parquetCodec: 'uncompressed' },
    server: { engine: 'server' }
};
const requested = (name, fallback) => (process.env[name] ?? fallback).split(',').map(part => part.trim());
const origin = new URL(process.env.BENCH_URL ?? 'http://127.0.0.1:5100');
const url = new URL('benchmark/?automation=1', origin.href.endsWith('/') ? origin : origin.href + '/');
const sizes = requested('BENCH_SIZES', '10000,40000,100000,250000,500000,1000000').map(Number);
const scenarios = requested('BENCH_SCENARIOS', 'json,br,gzip,zstd,snappy,server');
const modes = requested('BENCH_MODES', 'cold,warm');
const networks = requested('BENCH_NETWORKS', 'loopback');
const repetitions = Number(process.env.BENCH_REPETITIONS ?? 5);
const measureMemory = process.env.BENCH_MEMORY === '1';
const output = resolve(process.env.BENCH_OUTPUT ?? 'results/browser.json');
const channel = process.env.BENCH_BROWSER_CHANNEL || undefined;
const maxWait = 240_000;
const execFile = promisify(execFileCallback);
const measureRss = measureMemory && ['darwin', 'linux'].includes(platform());

if (sizes.some(size => ![10000, 40000, 100000, 250000, 500000, 1000000].includes(size)) ||
    scenarios.some(scenario => !Object.hasOwn(cases, scenario)) ||
    modes.some(mode => !['cold', 'warm'].includes(mode)) ||
    networks.some(network => !Object.hasOwn(profiles, network)) ||
    !Number.isInteger(repetitions) || repetitions < 1 || repetitions > 20) {
    throw new Error('Check BENCH_SIZES, BENCH_SCENARIOS, BENCH_MODES, BENCH_NETWORKS and BENCH_REPETITIONS.');
}

const response = await fetch(url);
if (!response.ok) throw new Error(`Dashboard unavailable at ${url} (HTTP ${response.status}). Start the Release app with Benchmark:Enabled=true.`);
await response.body?.cancel();
const launchOptions = { channel, args: measureMemory ? ['--enable-blink-features=ForceEagerMeasureMemory'] : [] };
const browser = await chromium.launch(launchOptions);
const measurements = {
    environment: {
        startedAt: new Date().toISOString(), browserVersion: browser.version(), browserChannel: channel ?? 'bundled Chromium',
        node: process.version, platform: platform(), release: release(), architecture: arch(),
        cpu: cpus()[0]?.model, logicalCpus: cpus().length, ramBytes: totalmem(), origin: origin.href,
        viewport: { width: 1440, height: 1000 }, headless: true, measureMemory, eagerMemoryProbe: measureMemory, rendererRssProbe: measureRss
    },
    configuration: { sizes, scenarios, modes, networks, profileDefinitions: profiles, repetitions },
    groups: []
};
if (measureRss) await browser.close();

try {
    // Prime the server process independently from browser state. Requests still generate and encode each payload.
    for (const [path, query] of [['json', 'encoding=br'], ['parquet', 'compression=zstd'], ['aggregate', '']]) {
        const endpoint = new URL(`../api/benchmark/data/${path}?size=10000&${query}`, url);
        const warmup = await fetch(endpoint);
        if (!warmup.ok) throw new Error(`Server warmup failed at ${endpoint}: ${await warmup.text()}`);
        for await (const _ of warmup.body) { /* Drain the response. */ }
    }

    for (const network of networks) {
        for (const size of sizes) {
            for (const mode of modes) {
                console.log(`Measuring ${network} ${mode} ${size} records (${repetitions} repetitions per engine)`);
                const groups = scenarios.map(scenario => ({ network, size, scenario, mode, samples: [] }));
                if (mode === 'cold') {
                    // Rotate engine order across fresh contexts to reduce drift from thermal and server GC effects.
                    for (let repeat = 0; repeat < repetitions; repeat++) {
                        for (let index = 0; index < groups.length; index++) {
                            const group = groups[(repeat + index) % groups.length];
                            const [sample] = await measure(group, 1);
                            group.samples.push({ ...sample, repetition: repeat + 1 });
                        }
                    }
                } else {
                    for (const group of groups) group.samples = await measure(group, repetitions);
                }
                for (const group of groups) {
                    const summary = summarize(group.samples);
                    measurements.groups.push({ ...group, summary });
                    console.log(`${group.network} ${group.mode} ${group.size} ${group.scenario} n=${group.samples.length} ` +
                        `P50/P95 ${summary.endToEndMs.p50.toFixed(1)}/${summary.endToEndMs.p95?.toFixed(1) ?? 'n/a'} ms ` +
                        `| ${summary.encodedBytes?.p50.toLocaleString('en-US') ?? 'unavailable'} body bytes`);
                }
                await mkdir(dirname(output), { recursive: true });
                await writeFile(output, JSON.stringify(measurements) + '\n');
            }
        }
    }
} finally {
    if (browser.isConnected()) await browser.close();
}
console.log(`Saved ${output}`);

async function measure(group, count) {
    const config = { ...cases[group.scenario], size: group.size, mode: group.mode, repetitions: count, measureMemory };
    const activeBrowser = measureRss ? await chromium.launch(launchOptions) : browser;
    const context = await activeBrowser.newContext({ viewport: measurements.environment.viewport, serviceWorkers: 'block' });
    try {
        const page = await context.newPage();
        page.on('pageerror', error => console.error(`Page error: ${error.message}`));
        page.on('response', response => {
            if (response.status() >= 400 && !response.url().endsWith('/favicon.ico')) {
                console.error(`HTTP ${response.status()}: ${response.url()}`);
            }
        });
        const rssSnapshots = [];
        const browserSession = measureRss ? await activeBrowser.newBrowserCDPSession() : null;
        if (browserSession) {
            await page.exposeFunction('captureBenchmarkRendererRss', async () => {
                rssSnapshots.push(await rendererRss(browserSession));
            });
            await page.addInitScript(() => {
                const original = performance.measureUserAgentSpecificMemory?.bind(performance);
                if (!original) return;
                performance.measureUserAgentSpecificMemory = async () => {
                    try { return await original(); }
                    finally { await window.captureBenchmarkRendererRss(); }
                };
            });
        }
        const profile = profiles[group.network];
        if (profile) {
            const session = await context.newCDPSession(page);
            await session.send('Network.enable');
            await session.send('Network.emulateNetworkConditionsByRule', {
                matchedNetworkConditions: [{ urlPattern: '', ...profile, connectionType: 'cellular4g' }]
            });
        }

        await page.goto(url.href, { waitUntil: 'domcontentloaded', timeout: maxWait });
        await page.waitForFunction(() => window.csvParquetBenchmark?.ready, undefined, { timeout: maxWait });
        const rssBefore = browserSession ? await rendererRss(browserSession) : null;
        const result = await page.evaluate(async config => {
            const ready = window.csvParquetBenchmark.readyAt;
            const entries = [performance.getEntriesByType('navigation')[0], ...performance.getEntriesByType('resource')];
            const startupTransferBytes = entries.filter(entry => entry && entry.startTime <= ready)
                .reduce((bytes, entry) => bytes + entry.transferSize, 0);
            const samples = await window.csvParquetBenchmark.run(config);
            const firstPaint = performance.getEntriesByName('finance-dashboard-paint', 'mark')[0]?.startTime;
            return { ready, firstPaint, startupTransferBytes, samples, isolated: crossOriginIsolated };
        }, config);
        if (result.samples.length !== count) throw new Error(`Unexpected sample count for ${JSON.stringify(config)}`);
        return result.samples.map((sample, index) => ({
            ...sample,
            bootstrapMs: group.mode === 'cold' ? result.ready : null,
            bootstrapTransferBytes: group.mode === 'cold' ? result.startupTransferBytes : null,
            navigationToInteractiveMs: group.mode === 'cold' ? result.firstPaint ?? sample.interactiveAt ?? null : null,
            crossOriginIsolated: result.isolated,
            rendererRssBeforeBytes: rssBefore?.bytes ?? null,
            rendererRssBytes: rssSnapshots[index]?.bytes ?? null,
            rendererProcessCount: rssSnapshots[index]?.count ?? null,
            dependencyTransferBytes: sample.dependencies.reduce((bytes, dependency) => bytes + (dependency.transferBytes ?? 0), 0)
        }));
    } finally {
        await context.close();
        if (measureRss) await activeBrowser.close();
    }
}

async function rendererRss(browserSession) {
    try {
        const { processInfo } = await browserSession.send('SystemInfo.getProcessInfo');
        const pids = processInfo.filter(item => item.type.toLowerCase() === 'renderer').map(item => item.id);
        if (!pids.length) return null;
        const { stdout } = await execFile('ps', ['-o', 'rss=', '-p', pids.join(',')]);
        const values = stdout.trim().split(/\s+/).map(Number);
        if (values.length !== pids.length || values.some(value => !Number.isFinite(value) || value <= 0)) return null;
        return { bytes: values.reduce((total, kib) => total + kib * 1024, 0), count: values.length };
    } catch {
        return null;
    }
}

function summarize(samples) {
    const toStats = selector => {
        const values = samples.map(selector).filter(Number.isFinite).sort((a, b) => a - b);
        return values.length ? {
            n: values.length,
            p50: values[Math.ceil(values.length * 0.50) - 1],
            p95: values.length > 1 ? values[Math.ceil(values.length * 0.95) - 1] : null
        } : null;
    };
    const summary = {};
    for (const key of ['endToEndMs', 'firstChartMs', 'interactiveMs', 'filterMs', 'filterQueryMs', 'filterInteropMs',
        'initializeMs', 'registrationMs', 'deserializationMs', 'deserializationWallMs', 'deserializationTailMs',
        'queryMs', 'interopMs', 'renderMs', 'bootstrapMs', 'bootstrapTransferBytes', 'navigationToInteractiveMs', 'dependencyTransferBytes',
        'rendererRssBeforeBytes', 'rendererRssBytes', 'rendererProcessCount']) {
        summary[key] = toStats(sample => sample[key]);
    }
    for (const key of ['transferBytes', 'encodedBytes', 'decodedBytes', 'timeToFirstByteMs', 'downloadMs', 'throughputMbps']) {
        summary[key] = toStats(sample => sample.network?.[key]);
    }
    for (const key of ['managedBeforeBytes', 'managedAfterBytes', 'browserBytes', 'duckDbWasmBytes']) {
        summary[key] = toStats(sample => sample.memory?.[key]);
    }
    for (const key of ['dataset', 'serialize', 'compress', 'queue', 'parquet', 'query']) {
        summary[`${key}ServerMs`] = toStats(sample => sample.network?.serverTiming[key]);
    }
    return summary;
}
