#!/usr/bin/env bash
# Builds csvparquet. Usage: ./build.sh <target> [output]
#   native     optimised shared library for this machine (gcc or clang; .dylib on macOS, untested)
#   test       unit tests with AddressSanitizer and UndefinedBehaviorSanitizer, then runs them
#   fuzz       libFuzzer harnesses (CSV, JSON) with sanitizers (clang)
#   win-x64    MinGW-w64 GCC cross build      (apt install mingw-w64)
#   win-arm64  Zig cross build                (pip install ziglang)
#   linux-x64  Zig cross build for glibc 2.28 (pip install ziglang)
#   linux-arm64 Zig cross build for glibc 2.28 (pip install ziglang)
#   prebuilt   win-x64, win-arm64, linux-x64 and linux-arm64 into ../prebuilt/<rid>/
#              (osx-arm64 is built on macOS with `native`; see ../README.md)
set -euo pipefail
cd "$(dirname "$0")"

SOURCES="src/util.c src/scalar.c src/floatparse.c src/thrift.c src/parquet.c src/threads.c src/session.c src/csv.c src/json.c"
ZSTD="third_party/zstd/lib/common/*.c third_party/zstd/lib/compress/*.c"
INCLUDES="-Iinclude -Isrc -Ithird_party/zstd/lib -Ithird_party/zstd/lib/common"
DEFINES="-DCSVPARQUET_BUILD -DZSTDLIB_VISIBLE= -DZSTDLIB_HIDDEN= -DZSTDERRORLIB_VISIBLE= -DZSTDERRORLIB_HIDDEN= -DXXH_NAMESPACE=CSVPARQUET_ZSTD_"
WARN="-Wall -Wextra -Wshadow -Wno-unused-parameter"
OPT="-O3 -std=c11 -fvisibility=hidden"
ZIG="${ZIG:-python3 -m ziglang}"

objects() { # dir compiler flags... -> compiles our sources (warnings are errors) and zstd (quietly) into dir
  local dir="$1" cc="$2"; shift 2
  for f in $SOURCES; do $cc $OPT $INCLUDES $DEFINES $WARN -Werror "$@" -c "$f" -o "$dir/$(basename "$f").o"; done
  for f in $ZSTD; do $cc $OPT $INCLUDES $DEFINES -w "$@" -c "$f" -o "$dir/zstd_$(basename "$f").o"; done
}

EXPORTS="cp_abi_version cp_configure cp_convert_csv cp_convert_json cp_session_close cp_session_feed cp_session_finish cp_session_open"

check_exports() { # library -> fails unless it exports exactly $EXPORTS
  local exports
  case "$1" in
    *.dll) exports=$(${READOBJ:-llvm-readobj-18} --coff-exports "$1" | awk '$1=="Name:"{print $2}') ;;
    *.dylib) exports=$(nm -gU "$1" | awk '$2=="T"{sub(/^_/, "", $3); print $3}') ;;
    *) exports=$(${NM:-nm} -D --defined-only "$1" | awk '$2=="T"{print $3}') ;;
  esac
  if [ "$(echo "$exports" | sort | tr '\n' ' ')" != "$EXPORTS " ]; then
    echo "$1 exports [$exports], expected exactly: $EXPORTS" >&2; exit 1
  fi
}

link() { # out compiler... -- link flags...: links the objects in a fresh directory, then checks the exports
  local out="$1"; shift
  local cc=()
  while [ "$1" != "--" ]; do cc+=("$1"); shift; done; shift
  local dir; dir=$(mktemp -d)
  objects "$dir" "${cc[*]}" ${COMPILE_FLAGS[@]+"${COMPILE_FLAGS[@]}"}
  mkdir -p "$(dirname "$out")"
  ${cc[*]} -shared -o "$dir/$(basename "$out")" "$dir"/*.o "$@"
  cp "$dir/$(basename "$out")" "$out"
  rm -rf "$dir"
  check_exports "$out"
  echo "$out"
}

case "${1:-native}" in
  native)
    COMPILE_FLAGS=(-fPIC)
    if [ "$(uname)" = Darwin ]; then
      link "${2:-build/libcsvparquet.dylib}" ${CC:-clang} -- -lpthread -lm -Wl,-install_name,@rpath/libcsvparquet.dylib
    else
      link "${2:-build/libcsvparquet.so}" ${CC:-gcc} -- -lpthread -lm -Wl,--no-undefined
    fi ;;
  test)
    mkdir -p build
    clang -std=c11 -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all -fno-omit-frame-pointer \
      $INCLUDES $DEFINES -DCP_TESTING $WARN -Werror tests/test_main.c $SOURCES -x c $ZSTD -w -o build/test_csvparquet \
      -lpthread -lm
    ./build/test_csvparquet ;;
  fuzz)
    # zstd gets the sanitizers but no coverage instrumentation, so the fuzzer explores our code, not the compressor.
    mkdir -p build/fuzz-zstd
    for f in $ZSTD; do
      clang -std=c11 -O1 -g -fsanitize=address,undefined -fno-sanitize-recover=all $INCLUDES $DEFINES -w \
        -c "$f" -o "build/fuzz-zstd/$(basename "$f").o"
    done
    for target in fuzz_csv fuzz_json; do
      clang -std=c11 -O1 -g -fsanitize=fuzzer,address,undefined -fno-sanitize-recover=all $INCLUDES $DEFINES -DCP_TESTING \
        $WARN -Werror tests/$target.c $SOURCES build/fuzz-zstd/*.o -o build/$target -lpthread -lm
      echo build/$target
    done ;;
  win-x64)
    # MinGW's own C99 printf: the system msvcrt.dll does not understand %zu.
    COMPILE_FLAGS=(-D__USE_MINGW_ANSI_STDIO=1)
    link "${2:-build/win-x64/csvparquet.dll}" "${CC_WIN_X64:-x86_64-w64-mingw32-gcc}" -- -static-libgcc -Wl,--exclude-all-symbols -s ;;
  win-arm64)
    # Zig links the Universal CRT, whose printf is C99.
    COMPILE_FLAGS=(); link "${2:-build/win-arm64/csvparquet.dll}" ${CC_WIN_ARM64:-"$ZIG cc -target aarch64-windows-gnu"} -- -s ;;
  linux-x64)
    COMPILE_FLAGS=(-fPIC)
    link "${2:-build/linux-x64/libcsvparquet.so}" $ZIG cc -target x86_64-linux-gnu.2.28 -- -lpthread -lm -s -Wl,--no-undefined ;;
  linux-arm64)
    COMPILE_FLAGS=(-fPIC)
    link "${2:-build/linux-arm64/libcsvparquet.so}" $ZIG cc -target aarch64-linux-gnu.2.28 -- -lpthread -lm -s -Wl,--no-undefined ;;
  prebuilt)
    "$0" win-x64 ../prebuilt/win-x64/csvparquet.dll
    "$0" win-arm64 ../prebuilt/win-arm64/csvparquet.dll
    "$0" linux-x64 ../prebuilt/linux-x64/libcsvparquet.so
    "$0" linux-arm64 ../prebuilt/linux-arm64/libcsvparquet.so ;;
  *) echo "unknown target $1" >&2; exit 2 ;;
esac
