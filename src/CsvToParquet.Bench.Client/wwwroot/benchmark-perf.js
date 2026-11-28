performance.setResourceTimingBufferSize(4096);

export function setBridge(dotnet) {
    window.csvParquetBenchmark = {
        ready: true,
        readyAt: performance.now(),
        async run(config) {
            return JSON.parse(await dotnet.invokeMethodAsync("RunAutomation", JSON.stringify(config)));
        },
        async snapshot() {
            return JSON.parse(await dotnet.invokeMethodAsync("SnapshotForAutomation", false));
        },
        async comparisonSnapshot() {
            return JSON.parse(await dotnet.invokeMethodAsync("SnapshotForAutomation", true));
        }
    };
}

export function timestamp() {
    return performance.now();
}

export function resources(url) {
    const entries = performance.getEntriesByName(url, "resource");
    const entry = entries[entries.length - 1];
    if (!entry || entry.responseStart === 0) return null;

    const downloadMs = entry.responseEnd - entry.responseStart;
    return {
        transferBytes: entry.transferSize,
        encodedBytes: entry.encodedBodySize,
        decodedBytes: entry.decodedBodySize,
        timeToFirstByteMs: entry.responseStart - entry.requestStart,
        downloadMs,
        totalMs: entry.duration,
        responseEndAt: entry.responseEnd,
        throughputMbps: downloadMs > 0 ? entry.encodedBodySize * 8 / downloadMs / 1000 : null,
        serverTiming: Object.fromEntries(entry.serverTiming.map(item => [item.name, item.duration]))
    };
}

export function dependencyResources(startTime) {
    const prefix = new URL("duckdb/", document.baseURI).href;
    return performance.getEntriesByType("resource")
        .filter(entry => entry.startTime >= startTime &&
            (entry.name.startsWith(prefix) || /\/bench-duckdb(?:-worker)?\.js$/.test(entry.name)))
        .map(entry => ({
            name: new URL(entry.name).pathname.split("/").at(-1),
            transferBytes: entry.transferSize,
            encodedBytes: entry.encodedBodySize,
            durationMs: entry.duration
        }));
}

export function paint() {
    if (document.visibilityState !== "visible") {
        return Promise.resolve({ firstChartAt: null, interactiveAt: null });
    }

    return new Promise(resolve => {
        let first;
        let second;
        const timer = setTimeout(() => {
            cancelAnimationFrame(first);
            cancelAnimationFrame(second);
            resolve({ firstChartAt: null, interactiveAt: null });
        }, 750);
        first = requestAnimationFrame(() => {
            second = requestAnimationFrame(() => {
                // By the next frame, the browser has had a paint opportunity for the chart, grid and controls.
                clearTimeout(timer);
                const mark = performance.mark("finance-dashboard-paint");
                resolve({ firstChartAt: mark.startTime, interactiveAt: mark.startTime });
            });
        });
    });
}

export async function browserMemory() {
    if (!globalThis.crossOriginIsolated || !performance.measureUserAgentSpecificMemory) return null;

    let timer;
    try {
        const result = await Promise.race([
            performance.measureUserAgentSpecificMemory(),
            new Promise(resolve => { timer = setTimeout(() => resolve(null), 3500); })
        ]);
        return result?.bytes ?? null;
    } catch {
        return null;
    } finally {
        clearTimeout(timer);
    }
}

function flatten(values, prefix = "") {
    const result = {};
    for (const [key, value] of Object.entries(values)) {
        const path = prefix ? `${prefix}.${key}` : key;
        if (value && typeof value === "object" && !Array.isArray(value)) {
            Object.assign(result, flatten(value, path));
        } else {
            result[path] = Array.isArray(value) ? JSON.stringify(value) : value;
        }
    }
    return result;
}

function csvCell(value) {
    return value == null ? "" : '"' + String(value).replaceAll('"', '""') + '"';
}

export function exportSamples(json, format) {
    let content = json;
    let type = "application/json";
    if (format === "csv") {
        const rows = JSON.parse(json).map(sample => flatten(sample));
        const columns = [...new Set(rows.flatMap(Object.keys))];
        content = [columns.map(csvCell).join(","),
            ...rows.map(row => columns.map(column => csvCell(row[column])).join(","))].join("\r\n");
        type = "text/csv";
    }

    const url = URL.createObjectURL(new Blob([content], { type }));
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = `finance-benchmark.${format}`;
    anchor.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}
