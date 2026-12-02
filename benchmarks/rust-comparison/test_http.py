"""Exercise both upload implementations on a running opt-in host with an independent reader."""
import base64
import http.client
import io
import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal
from urllib.parse import urlsplit
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pyarrow.parquet as pq

ORIGIN = os.environ.get("CONVERSION_URL", "http://127.0.0.1:5100").rstrip("/")
ENGINES = ("rust", "duckdb")
MEDIA = {"json": "application/json", "csv": "text/csv", "base64csv": "text/plain"}


def post(engine, fmt, data, schema=None, level=3, media=None):
    headers = {"Content-Type": media or MEDIA[fmt]}
    if schema is not None:
        headers["X-Parquet-Schema"] = json.dumps(schema)
    request = Request(f"{ORIGIN}/api/convert/{engine}/{fmt}-to-parquet?level={level}", data, headers)
    try:
        with urlopen(request, timeout=30) as response:
            return response.status, response.headers.get_content_type(), response.read()
    except HTTPError as error:
        with error:
            return error.code, error.headers.get_content_type(), error.read()


class UploadTests(unittest.TestCase):
    def read(self, *args, **kwargs):
        status, media, data = post(*args, **kwargs)
        self.assertEqual(200, status, data[:200])
        self.assertEqual("application/vnd.apache.parquet", media)
        parquet = pq.ParquetFile(io.BytesIO(data))
        for i in range(parquet.num_row_groups):
            group = parquet.metadata.row_group(i)
            self.assertTrue(all(group.column(j).compression == "ZSTD" for j in range(group.num_columns)))
        return parquet.read()

    def test_decimal_timestamp_and_null(self):
        body = (b'[{"v":123456789123456789.123456,"ts":"2026-01-01T04:30:17.123456+04:30"},'
                b'{"v":null,"ts":null}]')
        expected = [{"v": Decimal("123456789123456789.123456"),
                     "ts": datetime(2026, 1, 1, 0, 0, 17, 123456, timezone.utc)}, {"v": None, "ts": None}]
        for engine in ENGINES:
            with self.subTest(engine=engine):
                self.assertEqual(expected, self.read(engine, "json", body, {"v": "DECIMAL(38,6)", "ts": "TIMESTAMPTZ"}).to_pylist())

    def test_csv_projection_and_quoting(self):
        csv_data = b'drop,name,id\r\nabc,"line 1,\nline ""2""",7\r\n'
        expected = [{"id": 7, "name": 'line 1,\nline "2"'}]
        for engine in ENGINES:
            for fmt, body in [("csv", csv_data), ("base64csv", base64.encodebytes(csv_data))]:
                with self.subTest(engine=engine, fmt=fmt):
                    result = self.read(engine, fmt, body, {"id": "INTEGER", "name": "VARCHAR"})
                    self.assertEqual(["id", "name"], result.column_names)
                    self.assertEqual(expected, result.to_pylist())

    def test_inferred_ndjson_nested_values(self):
        body = b'{"id":1,"extra":{"team":"A","codes":[1,2]}}\n{"id":2,"extra":null}\n'
        for engine in ENGINES:
            with self.subTest(engine=engine):
                self.assertEqual([json.loads(s) for s in body.splitlines()],
                                 self.read(engine, "json", body, media="application/x-ndjson").to_pylist())

    def test_typed_empty_array(self):
        for engine in ENGINES:
            with self.subTest(engine=engine):
                table = self.read(engine, "json", b"[]", {"id": "INTEGER"})
                self.assertEqual(["id"], table.column_names)
                self.assertEqual(0, table.num_rows)

    def test_rejections(self):
        for engine in ENGINES:
            for fmt, body, options, status in [
                ("json", b'[{"id":1},]', {}, 422), ("base64csv", b"@@@!", {}, 422),
                ("csv", b"id\n5\n", {"media": "application/json"}, 415),
                ("json", b"[]", {"level": 23}, 400), ("json", b"[]", {"schema": {}}, 400),
                ("csv", b"", {}, 400),
            ]:
                with self.subTest(engine=engine, fmt=fmt, body=body, options=options):
                    self.assertEqual(status, post(engine, fmt, body, **options)[0])

    def test_size_limit_before_body(self):
        origin = urlsplit(ORIGIN)
        connect = http.client.HTTPSConnection if origin.scheme == "https" else http.client.HTTPConnection
        for engine in ENGINES:
            with self.subTest(engine=engine):
                connection = connect(origin.hostname, origin.port, timeout=5)
                try:
                    connection.putrequest("POST", f"{origin.path}/api/convert/{engine}/csv-to-parquet")
                    connection.putheader("Content-Type", "text/csv")
                    connection.putheader("Content-Length", "9223372036854775807")
                    connection.endheaders()
                    self.assertEqual(413, connection.getresponse().status)
                finally:
                    connection.close()

    def test_isolated_parallel_requests(self):
        def convert(i):
            body = f"id\n{i}\n".encode()
            return self.read(ENGINES[i % 2], "base64csv", base64.b64encode(body),
                             {"id": "INTEGER"}, level=1).to_pylist()

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertEqual([[{"id": i}] for i in range(8)], list(pool.map(convert, range(8))))


if __name__ == "__main__":
    unittest.main()
