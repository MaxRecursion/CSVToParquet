"""Compares Parquet files value by value with the CSV they came from.

usage: python verify.py <source.csv> <output.parquet> [...]

Each Parquet file is joined to the source row by row (POSITIONAL JOIN, so row order counts) and every column is
compared with the source text: integers, booleans and strings as text, dates and timestamps formatted back to the
source's layout, and numbers as exact decimals. A column passes only if every row matches. Numbers stored as DOUBLE
are flagged as inexact even when every value prints back the same, since binary floating point cannot hold most
decimal fractions exactly.
"""
import json
import sys

import duckdb
import pyarrow.parquet as pq


def canonical(column, parquet_type, source_column):
    """SQL that renders the Parquet value in the source's text layout, or None to compare as exact decimals."""
    p = f'p."{column}"'
    t = parquet_type.upper()
    if t.startswith("DECIMAL") or t in ("DOUBLE", "FLOAT", "REAL"):
        return None
    if t == "DATE":
        return f"strftime({p}, '%Y-%m-%d')"
    if t.startswith("TIMESTAMP"):
        # A date stored as a timestamp must fall at midnight to match; a timestamp keeps its microseconds.
        return (f"CASE WHEN length(s.\"{source_column}\") = 10 AND {p}::TIME = TIME '00:00:00' "
                f"THEN strftime({p}, '%Y-%m-%d') ELSE strftime({p}, '%Y-%m-%d %H:%M:%S.%f') END")
    if t == "BOOLEAN":
        return f"CASE WHEN {p} THEN 'true' ELSE 'false' END"
    return f"CAST({p} AS VARCHAR)"


def verify(source, parquet):
    con = duckdb.connect()
    con.execute("SET threads = 4")
    src = f"read_csv('{source}', header = true, all_varchar = true, quote = '\"', escape = '\"')"
    out = f"read_parquet('{parquet}')"
    source_rows = con.execute(f"SELECT count(*) FROM {src}").fetchone()[0]
    rows = con.execute(f"SELECT count(*) FROM {out}").fetchone()[0]
    types = dict(con.execute(f"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM {out})").fetchall())
    metadata = pq.ParquetFile(parquet).metadata
    report = {"file": parquet, "rows": rows, "sourceRows": source_rows, "rowGroups": metadata.num_row_groups,
              "columns": {}}
    for column, parquet_type in types.items():
        expr = canonical(column, parquet_type, column)
        if expr is None:
            mismatch = f"CAST(p.\"{column}\" AS DECIMAL(38,10)) IS DISTINCT FROM CAST(s.\"{column}\" AS DECIMAL(38,10))"
            shown = f"CAST(p.\"{column}\" AS VARCHAR)"
        else:
            mismatch = f"{expr} IS DISTINCT FROM s.\"{column}\""
            shown = expr
        bad, example = con.execute(
            f"SELECT count(*) FILTER (WHERE {mismatch}), "
            f"arg_min(s.\"{column}\" || ' -> ' || coalesce({shown}, 'NULL'), CASE WHEN {mismatch} THEN 0 ELSE 1 END) "
            f"FROM {src} s POSITIONAL JOIN {out} p").fetchone()
        exact = not parquet_type.upper() in ("DOUBLE", "FLOAT", "REAL")
        report["columns"][column] = {"type": parquet_type, "mismatches": bad, "exactType": exact,
                                     **({"example": example} if bad else {})}
    report["allValuesMatch"] = rows == source_rows and all(c["mismatches"] == 0 for c in report["columns"].values())
    return report


if __name__ == "__main__":
    for path in sys.argv[2:]:
        print(json.dumps(verify(sys.argv[1], path)), flush=True)
