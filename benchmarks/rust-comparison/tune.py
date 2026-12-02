"""Compare native writer builds on identical 40k input files, excluding HTTP."""
import argparse
import ctypes as c
import json
import os
import random
import tempfile
import time
from math import ceil
from pathlib import Path

from compare import SCHEMA, MEDIA_TYPES


def native(path):
    library = c.CDLL(str(path.resolve()))
    convert = library.fp_convert
    convert.argtypes = [c.c_char_p, c.c_char_p, c.c_int, c.c_char_p, c.c_int,
                        c.c_void_p, c.c_void_p, c.c_void_p, c.c_size_t]
    convert.restype = c.c_int
    return convert


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("fixtures", type=Path, help="Directory with finance.json, finance.csv and finance.b64")
    parser.add_argument("libraries", nargs="+", type=Path, help="Native library builds with distinct filenames")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    samples = {path.stem: {fmt: [] for fmt in MEDIA_TYPES} for path in args.libraries}
    converts = {path.stem: native(path) for path in args.libraries}
    formats = list(MEDIA_TYPES)
    schema = json.dumps(SCHEMA).encode()
    error = c.create_string_buffer(1024)
    rng = random.Random(2026)
    sizes = {}
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "out.parquet"
        for index in range(25):
            cases = [(name, fmt) for name in converts for fmt in formats]
            rng.shuffle(cases)
            for name, fmt in cases:
                ext = "b64" if fmt == "base64csv" else fmt
                file = args.fixtures / f"finance.{ext}"
                start = time.perf_counter_ns()
                status = converts[name](os.fsencode(file), os.fsencode(out), formats.index(fmt), schema,
                                        3, None, None, error, len(error))
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if status:
                    raise ValueError(error.value)
                sizes[f"{name}/{fmt}"] = out.stat().st_size
                out.unlink()
                if index:
                    samples[name][fmt].append(elapsed)
    for name, groups in samples.items():
        for fmt, values in groups.items():
            print(name, fmt, round(sorted(values)[ceil(len(values) / 2) - 1], 2), sizes[f"{name}/{fmt}"])
    args.output.write_text(json.dumps({"repetitions": 24, "zstdLevel": 3, "samplesMs": samples,
                                       "outputBytes": sizes}, indent=2) + "\n")


if __name__ == "__main__":
    main()
