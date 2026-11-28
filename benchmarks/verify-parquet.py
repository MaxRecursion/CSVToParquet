"""Verify both export paths against the full JSON dataset using Apache Arrow's Parquet reader."""

import json
import os
from decimal import Decimal
from datetime import date, datetime
from io import BytesIO
from urllib.request import Request, urlopen

import pyarrow as pa
import pyarrow.parquet as pq

base = os.environ.get("BASE_URL", "http://127.0.0.1:5100")
size = int(os.environ.get("SIZE", "40000"))


def get(path: str) -> bytes:
    with urlopen(f"{base}{path}") as response:
        assert response.headers["Content-Type"] in ("application/json", "application/vnd.apache.parquet")
        return response.read()


def verify(payload: bytes, target: list[dict]) -> None:
    table = pq.ParquetFile(BytesIO(payload)).read(use_threads=False).sort_by("id")
    assert table.num_rows == len(target)
    assert table.schema.field("a").type == pa.decimal128(18, 2)
    assert pa.types.is_date(table.schema.field("dt").type)
    assert pa.types.is_timestamp(table.schema.field("ts").type)
    for actual, expected in zip(table.to_pylist(), target):
        assert actual == expected, (actual, expected)


rows = json.loads(get(f"/api/benchmark/data/json?size={size}"), parse_float=Decimal)
for row in rows:
    row["dt"] = date.fromisoformat(row["dt"])
    row["ts"] = datetime.fromisoformat(row["ts"].removesuffix("Z")).replace(tzinfo=None)
for codec in ("zstd", "snappy"):
    for source in ("direct", "json"):
        verify(get(f"/api/benchmark/data/parquet?size={size}&compression={codec}&source={source}"), rows)
        print(f"PyArrow {pa.__version__} verified all {size:,} rows, {source} + {codec}.")

nested = b'{"amount":123456789123456789.123456,"meta":{"notes":["carry",null],"ok":true}}\n'
schema = '{"amount":"DECIMAL(38,6)","meta":"STRUCT(notes VARCHAR[], ok BOOLEAN)"}'
request = Request(
    f"{base}/api/convert/json-to-parquet?compression=zstd",
    data=nested,
    headers={"Content-Type": "application/x-ndjson", "X-Parquet-Schema": schema},
)
with urlopen(request) as response:
    converted = pq.ParquetFile(BytesIO(response.read())).read(use_threads=False)
assert converted.to_pylist() == [
    {"amount": Decimal("123456789123456789.123456"), "meta": {"notes": ["carry", None], "ok": True}}
]
print("PyArrow verified nested content and exact high-precision decimal from the conversion endpoint.")
