import { createHash } from 'node:crypto';
import { copyFile, mkdir, readFile, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';

const dist = dirname(fileURLToPath(import.meta.resolve('@duckdb/duckdb-wasm')));
const output = fileURLToPath(new URL('../src/CsvToParquet.Bench.Client/wwwroot/duckdb/', import.meta.url));
// The browser package 1.32.0 embeds DuckDB v1.4.3 (d1dc88f950). Its extensions are signed per ABI.
const extension = 'v1.4.3/wasm_eh/parquet.duckdb_extension.wasm';
const extensionHash = '22765c8f7dc741cda2b571a66ac7bb355295d7d69a6c37e5315b265672984f55';
const extensionPath = join(output, 'extensions', extension);
const hash = data => createHash('sha256').update(data).digest('hex');

await mkdir(dirname(extensionPath), { recursive: true });
let cachedExtension;
try {
    cachedExtension = await readFile(extensionPath);
} catch (error) {
    if (error.code !== 'ENOENT') throw error;
}

if (!cachedExtension || hash(cachedExtension) !== extensionHash) {
    const response = await fetch(`https://extensions.duckdb.org/${extension}`, { signal: AbortSignal.timeout(60_000) });
    if (!response.ok) throw new Error(`DuckDB Parquet extension download failed: HTTP ${response.status}`);
    const data = Buffer.from(await response.arrayBuffer());
    if (hash(data) !== extensionHash) throw new Error('Unexpected SHA-256 for the DuckDB Parquet extension');
    await writeFile(extensionPath, data);
}

await Promise.all([
    build({
        entryPoints: [join(dist, 'duckdb-browser.mjs')],
        outfile: join(output, 'duckdb.js'),
        bundle: true,
        platform: 'browser',
        target: 'es2022',
        format: 'esm',
        minify: true,
        legalComments: 'eof'
    }),
    copyFile(join(dist, 'duckdb-browser-eh.worker.js'), join(output, 'duckdb-browser-eh.worker.js')),
    copyFile(join(dist, 'duckdb-eh.wasm'), join(output, 'duckdb-eh.wasm'))
]);
console.log('Built same-origin DuckDB worker, WASM module and signed Parquet extension.');
