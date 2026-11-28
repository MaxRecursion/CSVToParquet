const parquet = 'financial-data.parquet';
const columns = new Map([
    ['region', 'r'], ['country', 'c'], ['division', 'd'],
    ['center', 'cc'], ['period', 'p'], ['currency', 'fx']
]);
const ordering = new Map([
    ['id', 's.id'], ['actual', 's.a'], ['variance', '(s.a - s.b)'],
    ['timestamp', 's.ts'], ['center', 's.cc']
]);

let runtime;
let opening;
let registered = false;

async function open() {
    const { AsyncDuckDB, VoidLogger } = await import('./duckdb/duckdb.js');
    const worker = new Worker(new URL('./bench-duckdb-worker.js', import.meta.url));
    const database = new AsyncDuckDB(new VoidLogger(), worker);
    try {
        await database.instantiate(new URL('./duckdb/duckdb-eh.wasm', import.meta.url).href);
        const connection = await database.connect();
        const repository = new URL('./duckdb/extensions', import.meta.url).href.replaceAll("'", "''");
        await connection.query(`
            SET custom_extension_repository = '${repository}';
            SET autoload_known_extensions = false;
            SET autoinstall_known_extensions = false;
            LOAD parquet;
        `);
        return { database, connection, worker };
    } catch (error) {
        await database.terminate();
        throw error;
    }
}

export async function init() {
    if (runtime) return 0;
    if (opening) {
        await opening;
        return 0;
    }
    const started = performance.now();
    opening = open();
    try {
        runtime = await opening;
        return performance.now() - started;
    } finally {
        opening = undefined;
    }
}

export async function register(url) {
    await init();
    await release();
    const response = await fetch(url, { credentials: 'same-origin' });
    if (!response.ok) throw new Error(`Parquet request failed (${response.status}): ${await response.text()}`);
    const bytes = new Uint8Array(await response.arrayBuffer());
    const start = performance.now();
    // The DuckDB API transfers the backing ArrayBuffer to its Worker. The file does not cross .NET interop.
    await runtime.database.registerFileBuffer(parquet, bytes);
    registered = true;
    return { registrationMs: performance.now() - start };
}

export async function query(filter) {
    if (!registered) throw new Error('Load a Parquet dataset before querying.');
    const predicates = [];
    const parameters = [];
    for (const dimension of ['region', 'division', 'period', 'currency']) {
        if (filter[dimension] != null) {
            predicates.push(`s.${columns.get(dimension)} = ?`);
            parameters.push(filter[dimension]);
        }
    }
    const where = predicates.length === 0 ? '' : `WHERE ${predicates.join(' AND ')}`;
    const from = `FROM read_parquet('${parquet}') s ${where}`;
    const group = columns.get(filter.group) ?? 'r';
    const secondary = columns.get(filter.thenGroup);
    const order = ordering.get(filter.sort) ?? 's.id';
    const direction = filter.descending ? 'DESC' : 'ASC';
    const tie = order === 's.id' ? '' : ', s.id ASC';
    const page = Math.min(1_000_000, Math.max(0, Math.trunc(filter.page ?? 0)));
    const pageSize = Math.min(100, Math.max(1, Math.trunc(filter.pageSize ?? 25)));

    const started = performance.now();
    const aggregates = await queryWithParameters(`
        WITH filtered AS (
            SELECT r AS region_label, p AS period_label, cc AS center_label,
                   ${group} AS group_key, ${secondary ?? 'NULL::VARCHAR'} AS group_secondary,
                   a, b, f
            ${from}
        )
        SELECT GROUPING(region_label, period_label, center_label, group_key, group_secondary)::INTEGER AS bucket,
               coalesce(region_label, period_label, center_label, group_key) AS label,
               group_secondary AS sub_label,
               count(*)::INTEGER AS count,
               coalesce(sum(a), 0)::VARCHAR AS actual,
               coalesce(sum(b), 0)::VARCHAR AS budget,
               coalesce(sum(f), 0)::VARCHAR AS forecast
        FROM filtered
        GROUP BY GROUPING SETS ((), (region_label), (period_label), (center_label), (group_key, group_secondary))
        ORDER BY bucket, label, sub_label
    `, parameters);
    const pageRows = await queryWithParameters(`
        SELECT s.id::INTEGER AS id, s.r, s.c, s.d, s.cc, s.p, s.fx,
               s.a::VARCHAR AS a, s.b::VARCHAR AS b, s.f::VARCHAR AS f,
               s.dt::VARCHAR AS dt, strftime(s.ts, '%Y-%m-%dT%H:%M:%S.%fZ') AS ts, s.ref, s.n
        ${from}
        ORDER BY ${order} ${direction}${tie}
        LIMIT ${pageSize} OFFSET ${page * pageSize}
    `, parameters);
    const sqlMs = performance.now() - started;
    const mapStarted = performance.now();
    let totals;
    const regions = [];
    const periods = [];
    const centers = [];
    const groups = [];
    const destination = new Map([[15, regions], [23, periods], [27, centers], [28, groups]]);
    for (const row of aggregates) {
        const values = { count: row.count, actual: row.actual, budget: row.budget, forecast: row.forecast };
        if (row.bucket === 31) totals = values;
        else destination.get(row.bucket).push({ key: row.label, secondary: row.sub_label, ...values });
    }
    const rows = Array.from(pageRows, row => row.toJSON());
    return { snapshot: { totals, regions, periods, centers, groups, rows }, sqlMs, mappingMs: performance.now() - mapStarted };
}

async function queryWithParameters(sql, parameters) {
    const { connection } = runtime;
    if (parameters.length === 0) return await connection.query(sql);
    const statement = await connection.prepare(sql);
    try {
        return await statement.query(...parameters);
    } finally {
        await statement.close();
    }
}

export async function release() {
    if (!registered) return;
    await runtime.database.dropFile(parquet);
    registered = false;
}

export async function reset() {
    if (opening) await opening;
    const previous = runtime;
    if (!previous) return;
    runtime = undefined;
    registered = false;
    try {
        await previous.connection.close();
    } finally {
        await previous.database.terminate();
    }
}

async function probe() {
    const worker = runtime?.worker;
    if (!worker) return null;
    return await new Promise(resolve => {
        const { port1, port2 } = new MessageChannel();
        const timer = setTimeout(() => {
            port1.close();
            resolve(null);
        }, 2000);
        port1.onmessage = event => {
            clearTimeout(timer);
            port1.close();
            resolve(event.data);
        };
        worker.postMessage({ benchmarkProbe: true }, [port2]);
    });
}

export async function dependencyResources() {
    const result = await probe();
    return result?.resources.map(entry => ({ ...entry, startTime: result.origin + entry.startTime - performance.timeOrigin })) ?? [];
}

export async function wasmMemory() {
    return (await probe())?.wasmBytes ?? null;
}
