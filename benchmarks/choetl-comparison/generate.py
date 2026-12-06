"""Writes the synthetic financial CSV used by the repository's benchmarks, and optionally the same records as JSON.

usage: python generate.py <megabytes> <out.csv> [<out.json>]

The CSV has 12 columns: ids, dates, microsecond timestamps, accounts, regions, currencies, 2- and 6-place amounts,
free text in which 5% of rows hold a quoted comma and quotes, ZIP codes with leading zeros, and booleans. The data is
seeded, so a given size always produces the same bytes. The JSON is a tab-indented array with one record per line;
numbers keep the CSV's digits (40713.00 stays 40713.00) and ZIP codes stay strings.
"""
import csv
import json
import os
import random
import sys

COLUMNS = "id,txn_date,posted_at,account,region,currency,amount,fx_rate,quantity,description,zip,is_reversal"


def write_csv(megabytes, path):
    target = megabytes * 1_000_000
    rnd = random.Random(42)
    accounts = [f"ACC-{i:05d}" for i in range(2000)]
    regions = ["North America", "Europe", "APAC", "LATAM", "Middle East", "Africa", "Nordics", "DACH", "UK&I", "ANZ"]
    currencies = ["USD", "EUR", "GBP", "JPY", "INR"]
    words = "invoice payment refund fee interest transfer adjustment accrual reversal settlement".split()
    rows = size = 0
    with open(path, "w", newline="") as f:
        f.write(COLUMNS + "\n")
        buffer = []
        while size < target:
            d = f"2025-{rnd.randint(1, 12):02d}-{rnd.randint(1, 28):02d}"
            ts = f"{d} {rnd.randint(0, 23):02d}:{rnd.randint(0, 59):02d}:{rnd.randint(0, 59):02d}.{rnd.randint(0, 999999):06d}"
            amount = f"{rnd.randint(-500000, 5000000) / 100:.2f}"
            fx = f"{rnd.uniform(0.5, 150):.6f}"
            desc = f"{rnd.choice(words)} {rnd.choice(words)} #{rnd.randint(1, 10**7)}"
            if rnd.random() < 0.05:
                desc = f'"{desc}, ""note"""'
            line = (f"{rows},{d},{ts},{rnd.choice(accounts)},{rnd.choice(regions)},{rnd.choice(currencies)},{amount},"
                    f"{fx},{rnd.randint(1, 1000)},{desc},{rnd.randint(0, 99999):05d},"
                    f"{'true' if rnd.random() < 0.03 else 'false'}\n")
            buffer.append(line)
            size += len(line)
            rows += 1
            if len(buffer) >= 100_000:
                f.write("".join(buffer))
                buffer.clear()
        f.write("".join(buffer))
    return rows


def write_json(csv_path, json_path):
    numbers = {"id", "amount", "fx_rate", "quantity"}
    with open(csv_path, newline="") as source, open(json_path, "w", newline="") as out:
        out.write("[\n")
        first = True
        for row in csv.DictReader(source):
            fields = []
            for key, value in row.items():
                if key in numbers:
                    text = value
                elif key == "is_reversal":
                    text = value
                else:
                    text = json.dumps(value, ensure_ascii=False)
                fields.append(f'"{key}":{text}')
            out.write(("" if first else ",\n") + "\t{" + ",".join(fields) + "}")
            first = False
        out.write("\n]")


if __name__ == "__main__":
    megabytes, csv_path = int(sys.argv[1]), sys.argv[2]
    rows = write_csv(megabytes, csv_path)
    print(csv_path, rows, "rows", os.path.getsize(csv_path), "bytes")
    if len(sys.argv) > 3:
        write_json(csv_path, sys.argv[3])
        print(sys.argv[3], os.path.getsize(sys.argv[3]), "bytes")
