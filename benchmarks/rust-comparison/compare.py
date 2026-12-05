"""Time identical POST uploads and verify typed Parquet output with PyArrow.

Run against a Release host with Benchmark:Enabled=true and Rust conversion enabled:
    python benchmarks/rust-comparison/compare.py --url http://127.0.0.1:5100
"""
import argparse
import base64
import csv
import hashlib
import itertools
import http.client
import io
import json
import math
import os
import platform
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq


SCHEMA = json.loads(Path(__file__).with_name("finance-schema.json").read_text())
MEDIA_TYPES = {"json": "application/json", "csv": "text/csv", "base64csv": "text/plain"}
# Alternate engines within each pair. Rotation balances the first, middle and last
# positions and puts each engine first for some of the full benchmark rounds.


def datasets(connection, prefix, size):
    connection.request("GET", f"{prefix}/api/benchmark/data/json?size={size}&encoding=identity")
    response = connection.getresponse()
    body = response.read()
    if response.status != 200:
        raise RuntimeError(f"Dataset GET returned {response.status}: {body[:400]!r}")
    decoder = json.JSONDecoder(parse_float=Decimal)
    text = body.decode("utf-8")
    # The fixture endpoint returns a compact JSON array. Parse records incrementally so
    # the million-row check never retains a Python dictionary per financial row.
    if not text.startswith("[") or not text.endswith("]"):
        raise ValueError("Expected a compact JSON array from the fixture endpoint.")

    def records():
        pos = 1
        while pos < len(text) - 1:
            row, pos = decoder.raw_decode(text, pos)
            yield row
            if text[pos] == ",":
                pos += 1
            elif pos != len(text) - 1:
                raise ValueError("Invalid fixture record boundary.")

    csv_bytes = io.BytesIO()
    csv_text = io.TextIOWrapper(csv_bytes, encoding="utf-8", newline="", write_through=True)
    writer = csv.DictWriter(csv_text, fieldnames=list(SCHEMA), lineterminator="\n")
    writer.writeheader()
    types = {"INTEGER": pa.int32(), "VARCHAR": pa.string(), "DECIMAL(18,2)": pa.decimal128(18, 2),
             "DATE": pa.date32(), "TIMESTAMP": pa.timestamp("us")}
    schema = pa.schema([(name, types[kind]) for name, kind in SCHEMA.items()])
    batches = []
    source = records()
    while batch := list(itertools.islice(source, 8192)):
        writer.writerows(batch)
        for row in batch:
            if row.keys() != SCHEMA.keys():
                raise ValueError("Unexpected finance columns.")
            row["dt"] = date.fromisoformat(row["dt"])
            row["ts"] = datetime.fromisoformat(row["ts"].replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
        batches.append(pa.RecordBatch.from_pylist(batch, schema=schema))
    expected = pa.Table.from_batches(batches, schema=schema)
    if len(expected) != size:
        raise ValueError(f"Expected {size} finance records, got {len(expected)}.")
    csv_text.detach()
    csv_body = csv_bytes.getvalue()
    return {"json": body, "csv": csv_body, "base64csv": base64.b64encode(csv_body)}, expected


def convert(connection, prefix, engine, fmt, body, level):
    headers = {"Content-Type": MEDIA_TYPES[fmt], "X-Parquet-Schema": json.dumps(SCHEMA, separators=(",", ":"))}
    path = f"{prefix}/api/convert/{engine}/{fmt}-to-parquet?level={level}"
    start = time.perf_counter_ns()
    connection.request("POST", path, body=body, headers=headers)
    response = connection.getresponse()
    headers_at = time.perf_counter_ns()
    payload = response.read()
    end = time.perf_counter_ns()
    if response.status != 200:
        raise RuntimeError(f"{path} returned {response.status}: {payload[:600]!r}")
    if response.getheader("Content-Type", "").partition(";")[0] != "application/vnd.apache.parquet":
        raise ValueError(f"{path} returned an unexpected content type.")
    stages = {}
    for item in response.getheader("Server-Timing", "").split(","):
        name, marker, value = item.strip().partition(";dur=")
        if marker:
            stages[name] = float(value)
    return payload, {"elapsedMs": (end - start) / 1e6, "ttfbMs": (headers_at - start) / 1e6, "serverMs": stages}


def verify(payload, rows):
    parquet = pq.ParquetFile(io.BytesIO(payload))
    if parquet.metadata.num_rows != len(rows):
        raise ValueError(f"Expected {len(rows)} rows, got {parquet.metadata.num_rows}.")
    for index in range(parquet.num_row_groups):
        group = parquet.metadata.row_group(index)
        if any(group.column(i).compression != "ZSTD" for i in range(group.num_columns)):
            raise ValueError("Expected ZSTD compression on every column chunk.")
    schema = parquet.schema_arrow
    if schema.names != list(SCHEMA):
        raise ValueError(f"Unexpected Parquet columns: {schema}")
    for field in schema:
        sql_type = SCHEMA[field.name]
        valid = {
            "INTEGER": pa.types.is_int32, "VARCHAR": lambda t: pa.types.is_string(t) or pa.types.is_large_string(t),
            "DECIMAL(18,2)": lambda t: t == pa.decimal128(18, 2), "DATE": pa.types.is_date,
            "TIMESTAMP": lambda t: pa.types.is_timestamp(t) and t.tz is None,
        }[sql_type]
        if not valid(field.type):
            raise TypeError(f"Column {field.name} expected {sql_type}, got {field.type}.")
    position = 0
    for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
        # The schema check above validates the logical types. Normalize compatible Arrow
        # representations (e.g. large_string) before comparing every value, including nulls.
        actual = pa.Table.from_batches([batch]).cast(rows.schema)
        if not actual.equals(rows.slice(position, len(batch))):
            raise ValueError(f"Parquet values differ from the financial fixture at rows {position}..{position + len(batch)}.")
        position += len(batch)
    return parquet.num_row_groups


def run_size(connection, prefix, size, repetitions, level, save_fixtures, cases):
    bodies, expected = datasets(connection, prefix, size)
    if save_fixtures:
        save_fixtures.mkdir(parents=True, exist_ok=True)
        for fmt, body in bodies.items():
            suffix = "b64" if fmt == "base64csv" else fmt
            (save_fixtures / f"finance.{suffix}").write_bytes(body)
    groups = {}
    first_outputs = {}
    for engine, fmt in cases:
        output, first = convert(connection, prefix, engine, fmt, bodies[fmt], level)
        first_outputs[engine, fmt] = output
        groups[engine, fmt] = {
            "size": size, "engine": engine, "format": fmt, "inputBytes": len(bodies[fmt]),
            "inputSha256": hashlib.sha256(bodies[fmt]).hexdigest(), "outputBytes": len(output),
            "firstMs": first["elapsedMs"], "firstSample": first, "samples": [],
        }

    for (engine, fmt), payload in first_outputs.items():
        group = groups[engine, fmt]
        group["verifiedRows"] = size
        group["rowGroups"] = verify(payload, expected)
    del first_outputs, expected

    for index in range(repetitions):
        offset = index % len(cases)
        order = cases[offset:] + cases[:offset]
        if (index // len(cases)) % 2:
            order.reverse()
        for engine, fmt in order:
            payload, sample = convert(connection, prefix, engine, fmt, bodies[fmt], level)
            sample.update(round=index + 1, outputBytes=len(payload))
            groups[engine, fmt]["samples"].append(sample)

    for group in groups.values():
        values = sorted(sample["elapsedMs"] for sample in group["samples"])
        group["p50Ms"] = values[math.ceil(0.50 * len(values)) - 1]
        group["p95Ms"] = values[math.ceil(0.95 * len(values)) - 1]
        print(f'{size:>7,} {group["engine"]:6} {group["format"]:9} '
              f'P50 {group["p50Ms"]:7.1f} ms  P95 {group["p95Ms"]:7.1f} ms', flush=True)
    return list(groups.values())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:5100")
    parser.add_argument("--sizes", type=int, nargs="+", default=[10000, 40000, 100000])
    parser.add_argument("--engines", nargs="+", choices=("rust", "c", "duckdb"), default=["rust", "duckdb"])
    parser.add_argument("--repetitions", type=int, default=24)
    parser.add_argument("--save-fixtures", type=Path, help="Save the three inputs when running one size")
    parser.add_argument("--level", type=int, choices=range(1, 23), default=3)
    parser.add_argument("--output", type=Path, default=Path(__file__).with_name("results.json"))
    args = parser.parse_args()
    if args.repetitions < 1:
        parser.error("repetitions must be positive")
    if args.save_fixtures and len(args.sizes) != 1:
        parser.error("--save-fixtures requires one size")
    cases = [(engine, fmt) for fmt in MEDIA_TYPES for engine in dict.fromkeys(args.engines)]
    address = urlsplit(args.url)
    if address.scheme not in ("http", "https") or not address.hostname:
        parser.error("url must be an HTTP or HTTPS origin")
    connect = http.client.HTTPSConnection if address.scheme == "https" else http.client.HTTPConnection
    connection = connect(address.hostname, port=address.port, timeout=300)
    result = {
        "startedUtc": datetime.now(timezone.utc).isoformat(),
        "url": args.url, "sizes": args.sizes, "repetitions": args.repetitions, "concurrency": 1,
        "zstdLevel": args.level, "schema": SCHEMA, "python": platform.python_version(),
        "pyarrow": pa.__version__, "platform": platform.platform(), "architecture": platform.machine(),
        "logicalCpus": os.cpu_count(), "groups": [],
    }
    try:
        for size in args.sizes:
            print(f"Running and verifying {size:,} rows", flush=True)
            result["groups"].extend(run_size(connection, address.path.rstrip("/"), size, args.repetitions, args.level, args.save_fixtures, cases))
            args.output.parent.mkdir(parents=True, exist_ok=True)
            scratch = args.output.with_suffix(args.output.suffix + ".tmp")
            scratch.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
            scratch.replace(args.output)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
