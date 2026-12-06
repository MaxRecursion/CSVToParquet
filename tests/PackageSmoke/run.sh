#!/usr/bin/env bash
# Installs the packed CsvToParquet package into a fresh app and runs it: on every .NET the app targets (portable build,
# libraries found under runtimes/<rid>/native), then as a RID-specific publish (libraries beside the app).
# usage: run.sh <folder holding CsvToParquet.<version>.nupkg> <version> <rid> [frameworks, default "net8.0 net10.0"]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
feed=$(cd "$1" && pwd)
version=$2
rid=$3
frameworks=${4:-"net8.0 net10.0"}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# a private package folder, so no cached build of the same version can stand in for the one under test
export NUGET_PACKAGES="$work/packages"
props=(-p:CsvToParquetVersion="$version")
sources=(--source "$feed" --source https://api.nuget.org/v3/index.json)
dotnet restore "$here/PackageSmoke.csproj" "${props[@]}" "${sources[@]}"
for framework in $frameworks; do
  echo "== portable build, $framework"
  dotnet run --project "$here/PackageSmoke.csproj" -c Release -f "$framework" --no-restore "${props[@]}"
done

echo "== $rid publish, net10.0"
dotnet restore "$here/PackageSmoke.csproj" "${props[@]}" -r "$rid" "${sources[@]}"
dotnet publish "$here/PackageSmoke.csproj" -c Release -f net10.0 -r "$rid" --self-contained false --no-restore \
  "${props[@]}" -o "$work/publish"
ls "$work/publish" | grep -Ei "csvparquet|finance_parquet"
dotnet "$work/publish/PackageSmoke.dll"
