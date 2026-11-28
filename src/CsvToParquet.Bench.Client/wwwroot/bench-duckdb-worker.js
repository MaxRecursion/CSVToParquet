// A probe runs inside the Worker so its WASM and extension downloads are visible to Resource Timing.
// The pinned runtime exposes its Emscripten heap for debugging. If that field changes, return unavailable.

self.addEventListener('message', event => {
    if (event.data?.benchmarkProbe !== true) return;
    event.stopImmediatePropagation();
    const resources = performance.getEntriesByType('resource').map(entry => ({
        name: entry.name,
        transferBytes: entry.transferSize,
        encodedBytes: entry.encodedBodySize,
        decodedBytes: entry.decodedBodySize,
        startTime: entry.startTime,
        durationMs: entry.duration
    }));
    event.ports[0].postMessage({ resources, origin: performance.timeOrigin, wasmBytes: self.DUCKDB_BINDINGS?.mod?.HEAPU8?.buffer.byteLength ?? null });
    event.ports[0].close();
});

importScripts('./duckdb/duckdb-browser-eh.worker.js');
