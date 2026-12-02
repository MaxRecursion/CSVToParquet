import http from "node:http";
import fs from "node:fs/promises";
import { performance } from "node:perf_hooks";

const base = process.env.BASE_URL ?? "http://127.0.0.1:5100";
const size = Number(process.env.SIZE ?? "40000");
const repeats = Number(process.env.REPEATS ?? "7");
const output = process.env.OUTPUT ?? "benchmarks/results/server-40k.json";
const memoryOnly = process.env.MEMORY_ONLY === "1";
const agent = new http.Agent({ keepAlive: true });
const cases = [
    ["identity JSON", "json?encoding=identity"], ["gzip JSON", "json?encoding=gzip"],
    ["Brotli JSON", "json?encoding=br"], ["direct ZSTD", "parquet?compression=zstd"],
    ["direct Snappy", "parquet?compression=snappy"], ["direct uncompressed", "parquet?compression=uncompressed"],
    ["JSON to ZSTD", "parquet?compression=zstd&source=json"], ["JSON to Snappy", "parquet?compression=snappy&source=json"],
    ["server aggregate", "aggregate?sort=id&page=0&pageSize=25&group=region&thenGroup=division"]
];

function request(path, capture = false) {
    const start = performance.now();
    return new Promise((resolve, reject) => {
        const call = http.get(new URL(path, base), { agent }, response => {
            const ttfbMs = performance.now() - start;
            if (response.statusCode !== 200) {
                response.resume();
                reject(new Error(`HTTP ${response.statusCode} for ${path}`));
                return;
            }
            const chunks = [];
            let encodedBytes = 0;
            response.on("data", chunk => {
                encodedBytes += chunk.length;
                if (capture) chunks.push(chunk);
            });
            response.on("error", reject);
            response.on("end", () => {
                if (capture) {
                    resolve(JSON.parse(Buffer.concat(chunks)));
                    return;
                }
                const totalMs = performance.now() - start;
                const stages = {};
                for (const [, name, duration] of (response.headers["server-timing"] ?? "")
                    .matchAll(/([\w-]+);dur=([\d.]+)/g)) {
                    stages[name] = Number(duration);
                }
                resolve({ totalMs, ttfbMs, downloadMs: totalMs - ttfbMs, encodedBytes,
                    decodedBytes: Number(response.headers["x-decoded-bytes"]), stages });
            });
        });
        call.setTimeout(180_000, () => call.destroy(new Error(`Timeout for ${path}`)));
        call.on("error", reject);
    });
}

function percentile(values, p) {
    const sorted = [...values].sort((a, b) => a - b);
    return sorted[Math.ceil(sorted.length * p) - 1];
}

function latency(values) {
    return { p50: percentile(values, 0.50), p95: percentile(values, 0.95) };
}

const diagnostics = () => request("/api/benchmark/diagnostics", true);
const results = [];
try {
    for (const [name, route] of cases) {
        const url = `/api/benchmark/data/${route}&size=${size}`;
        if (memoryOnly) {
            const before = await diagnostics();
            let finished = false;
            const load = request(url).finally(() => { finished = true; });
            const samples = [];
            while (!finished) {
                samples.push(await diagnostics());
                await new Promise(resolve => setTimeout(resolve, 5));
            }
            await load;
            const after = await diagnostics();
            const peak = Object.fromEntries(["rssBytes", "managedHeapBytes", "duckDbTrackedBytes"]
                .map(key => [key, Math.max(before[key], after[key], ...samples.map(sample => sample[key]))]));
            results.push({ name, before, after, peak, samples });
            console.log(`${name}: ${samples.length} in-flight snapshots`);
            continue;
        }
        await request(url);
        for (const concurrency of [1, 2]) {
            const before = await diagnostics();
            const start = performance.now();
            const samples = [];
            for (let index = 0; index < repeats; index += concurrency) {
                samples.push(...await Promise.all(
                    Array.from({ length: Math.min(repeats - index, concurrency) }, () => request(url))));
            }
            const durationMs = performance.now() - start;
            const after = await diagnostics();
            const stages = Object.fromEntries(Object.keys(samples[0].stages).map(key =>
                [key, latency(samples.map(sample => sample.stages[key]))]));
            const result = {
                name, concurrency,
                rps: 1000 * samples.length / durationMs,
                cpuMsPerRequest: (after.cpuMs - before.cpuMs) / samples.length,
                allocatedManagedBytesPerRequest: (after.managedAllocatedBytes - before.managedAllocatedBytes) / samples.length,
                totalMs: latency(samples.map(sample => sample.totalMs)),
                ttfbMs: latency(samples.map(sample => sample.ttfbMs)),
                stages, encodedBytes: samples[0].encodedBytes, decodedBytes: samples[0].decodedBytes,
                before, after, samples
            };
            results.push(result);
            console.log(`${name} x${concurrency}: ${result.totalMs.p50.toFixed(1)} ms P50, ${result.rps.toFixed(1)} req/s`);
        }
    }
    await fs.mkdir(new URL(".", new URL(output, `file://${process.cwd()}/`)), { recursive: true });
    await fs.writeFile(output, JSON.stringify({ date: new Date().toISOString(), base, size, repeats: memoryOnly ? null : repeats, memoryOnly, results }, null, 2) + "\n");
} finally {
    agent.destroy();
}
