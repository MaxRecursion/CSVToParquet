#!/usr/bin/env bash
# Runs the whole comparison: every engine on every input, each in a fresh process, appending one JSON line per
# engine and input to <results.jsonl>. The data folder needs fin-1, fin-100, fin-250 and fin-500 .csv and fin-1 and
# fin-100 .json from generate.py.
# usage: run.sh <data dir> <output dir> <results.jsonl>
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
data=$1 out=$2 results=$3
exe=$here/bin/Release/net10.0/ChoEtlComparison.dll
dotnet build "$here/ChoEtlComparison.csproj" -c Release -nologo -v q || exit 1
mkdir -p "$out"

# A run that needs more than 12 GiB of managed heap fails with OutOfMemoryException, rather than the kernel
# killing it (the machine has 16 GB).
export DOTNET_GCHeapHardLimit=0x300000000

# run <engine> <input file> <timed runs> [native worker threads, 0 = one per logical processor]
run() {
  local engine=$1 file=$2 runs=$3 threads=${4:-0}
  local output=$out/$engine-t$threads-${file%.*}.parquet
  echo "$(date +%T) $engine $file threads=$threads runs=$runs" >&2
  if ! dotnet "$exe" "$engine" "$data/$file" "$output" --runs "$runs" --warmup "$data/fin-1.${file##*.}" \
       --threads "$threads" >> "$results" 2> "$out/stderr.txt"; then
    python3 -I - "$engine" "$file" "$threads" "$out/stderr.txt" >> "$results" <<'EOF'
import json, sys
engine, file, threads, stderr = sys.argv[1:]
print(json.dumps({"engine": engine, "input": file, "threads": int(threads), "failed": open(stderr).read()[-800:]}))
EOF
  fi
}

for size in 100 250 500; do
  for engine in rust-csv c-csv duckdb-csv; do run $engine fin-$size.csv 5; done
  run rust-csv fin-$size.csv 3 1
  run c-csv fin-$size.csv 3 1
  run choetl-csv-typed fin-$size.csv 2
  run choetl-csv fin-$size.csv $([ $size = 100 ] && echo 2 || echo 1)
done
run choetl-csv-scan fin-100.csv 1

for engine in rust-json c-json; do
  run $engine fin-100.json 5
  run $engine fin-100.json 3 1
done
run choetl-json fin-100.json 2
