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

# Git Bash on Windows rewrites arguments that look like Unix paths, https://... included, so the sources go in a
# config file, with the local folder written as a Windows path.
native_path() { if command -v cygpath > /dev/null; then cygpath -w "$1"; else echo "$1"; fi; }
cat > "$work/nuget.config" <<CONFIG
<?xml version="1.0" encoding="utf-8"?>
<configuration>
  <packageSources>
    <clear />
    <add key="local" value="$(native_path "$feed")" />
    <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  </packageSources>
</configuration>
CONFIG

# a private package folder, so no cached build of the same version can stand in for the one under test
NUGET_PACKAGES=$(native_path "$work/packages")
export NUGET_PACKAGES
props=(-p:CsvToParquetVersion="$version")
sources=(--configfile "$work/nuget.config")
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
