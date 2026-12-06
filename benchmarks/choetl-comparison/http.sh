#!/usr/bin/env bash
# End to end through the API on loopback: upload, conversion and download of the Parquet, best of three per route.
# The schema cache is off, so every upload has its types inferred from scratch, the slowest case.
# usage: http.sh <data dir>
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
data=$1
port=5310
work=$(mktemp -d)
dotnet build "$repo/src/CsvToParquet.Api/CsvToParquet.Api.csproj" -c Release -nologo -v q
(cd "$repo/src/CsvToParquet.Api/bin/Release/net10.0" && ASPNETCORE_ENVIRONMENT=Production exec dotnet CsvToParquet.Api.dll \
   --urls "http://127.0.0.1:$port" --Conversion:WorkDirectory="$work" --Conversion:SchemaCacheEntries=0 \
   --Logging:LogLevel:Default=Warning) > "$work/api.log" 2>&1 &
api=$!
trap 'kill $api 2>/dev/null; wait $api 2>/dev/null; rm -rf "$work"' EXIT
until curl -s -o /dev/null "http://127.0.0.1:$port/openapi/v1.json"; do sleep 0.5; done

# route <label> <path> <content type> <file>
route() {
  local best=999 t
  for _ in 1 2 3; do
    t=$(curl -s --fail -o /dev/null -w '%{time_total}' -X POST -H "Content-Type: $3" -T "$4" "http://127.0.0.1:$port$2")
    best=$(python3 -I -c "print(min($best, $t))")
  done
  printf '%-12s %-13s %.2f s\n' "$1" "$(basename "$4")" "$best"
}

for file in fin-100.csv fin-250.csv fin-500.csv; do
  route "Rust route" /api/convert/csv-to-zstd-parquet text/csv "$data/$file"
  route "C route" /api/convert/c/csv-to-zstd-parquet text/csv "$data/$file"
done
route "Rust route" /api/convert/json-to-zstd-parquet application/json "$data/fin-100.json"
route "C route" /api/convert/c/json-to-zstd-parquet application/json "$data/fin-100.json"
