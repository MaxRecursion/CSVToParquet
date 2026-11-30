# Bundled Parquet conversion libraries

The ZSTD routes are served by two native libraries with the same type rules, values and error messages:

- **`finance-parquet`** (Rust) backs `/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet` and `/api/convert/json-to-zstd-parquet`. It converts CSV and JSON on one process-wide thread pool.
- **`csvparquet`** (C11, in `csv-parquet-c/`) backs `/api/convert/c/csv-to-zstd-parquet` and `/api/convert/c/base64-csv-to-zstd-parquet`. It converts CSV only and depends on nothing but zstd. See [csv-parquet-c/README.md](csv-parquet-c/README.md).

See the [README](../README.md#zstd-routes-native-converters) for the type rules and measurements.

The API project ships the Release binaries under `prebuilt/` as content. Ordinary .NET builds copy every platform's binaries to `runtimes/<rid>/native/`; a RID-specific publish copies only its own. Neither the build machine nor the server needs Rust or a C compiler. The service loads both libraries at start-up and refuses to start, naming the file, if either is missing or built for another ABI version.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `8373138ac0acca5695eda92ca84e032e76a023a0366aa726e146b40cd71ea335` |
| win-x64 | csvparquet.dll | `9d5f28ff94b5a156a0d5f5200b12600520b1066cd4b0af1069ba04ea5d2ab174` |
| win-arm64 | finance_parquet.dll | `1a1f8bd73db943f4f2ff294f220f40a8c162ab204c77994635a443f9aefbe186` |
| win-arm64 | csvparquet.dll | `b1debdfa94f99b5084f07e0e87c57e76c0ebefcecf350d773c868cc9c79f85bc` |
| linux-x64 (glibc 2.28+) | libfinance_parquet.so | `7920ba53e32aec49ceeea15dd6028b5572c8e00b39d452beab4661ac43f06db5` |
| linux-x64 (glibc 2.28+) | libcsvparquet.so | `d84003c42cd2fb3969ab9f0e3aaaca3db5ea1b92b4b363a8f3bcea823cb45e9f` |

To check a deployed copy on Windows, run `Get-FileHash .\runtimes\win-x64\native\*.dll` in the site folder and compare it with the table.

## Rust C ABI (version 2)

| Export | Purpose |
|---|---|
| `int fp_abi_version(void)` | Returns 2. |
| `int fp_configure(int threads)` | Sizes the shared worker pool before the first conversion (`Conversion:NativeThreads`; 0 = one per CPU). Returns the pool size. |
| `int fp_convert_v2(input, output, format, options_json, is_cancelled, context, message, capacity)` | Converts a file. `format` 0 = JSON, 1 = CSV. `options_json` is `{"zstdLevel":3,"delimiter":",","schema":{"col":"TYPE"},"maxRowGroupRows":122880}`, every field optional. |

`fp_convert_v2` returns one of these codes:

| Code | Meaning |
|---|---|
| 0 | OK: `message` holds a JSON summary with rows, row groups and column types, without the columns when they would not fit in `capacity` |
| 1 | The data cannot be converted: HTTP 422 |
| 2 | Server failure |
| 3 | Cancelled |
| 4 | Unusable options: HTTP 400 |

The library memory-maps the input, which the host keeps unchanged for the duration of the call. It calls `is_cancelled` only on the calling thread, roughly every 50 ms. Base64 is decoded by the host while the upload is received, so neither library reads Base64.

## C ABI (version 1)

`cp_abi_version()` returns 1. `cp_convert_csv(data, length, options, write, write_context, is_cancelled, cancel_context, message, capacity)` converts a memory-mapped span and writes the Parquet file through `write`. `csv-parquet-c/include/csvparquet.h` documents the options struct, the column kinds of an explicit schema, and the status codes, which match the Rust ones. The C library starts `Conversion:NativeThreads` threads per conversion; the host divides them between the conversions running at the same time.

## How the Rust binaries were built

All three were built from `finance-parquet/` at version 0.2.0 with the locked dependencies in `Cargo.lock` (Apache Arrow/Parquet 60.2.0), Rust 1.97.0, `CARGO_PROFILE_RELEASE_STRIP=symbols` and the crate's release profile (fat LTO, one codegen unit), on Ubuntu 24.04 x64:

```sh
cd native/finance-parquet
cargo test --release            # 23 unit tests
# win-x64: MinGW-w64 GCC (apt install mingw-w64)
CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc CC_x86_64_pc_windows_gnu=x86_64-w64-mingw32-gcc \
  AR_x86_64_pc_windows_gnu=x86_64-w64-mingw32-ar cargo build --release --target x86_64-pc-windows-gnu
# win-arm64 and linux-x64: Zig via cargo-zigbuild (pip install ziglang cargo-zigbuild)
cargo zigbuild --release --target aarch64-pc-windows-gnullvm
cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.28
```

Copy `target/<target>/release/<file>` to the matching `prebuilt/<rid>/` folder and update the digests above.

- **win-x64** exports exactly the three functions above and imports only Windows system DLLs (`kernel32`, `ntdll`, `msvcrt`, `userenv`, `ws2_32`, `bcryptprimitives`), so it needs nothing beyond the ASP.NET Core Hosting Bundle on the IIS server.
- **win-arm64** is linked by Zig, which exports the library's internal symbols as well as the three functions. That is harmless; it imports the Universal CRT and Windows system DLLs.
- **linux-x64** needs glibc 2.28 or later.

## How the C binaries were built

```sh
cd native/csv-parquet-c
./build.sh test       # 1,876 checks under AddressSanitizer and UndefinedBehaviorSanitizer
./build.sh prebuilt   # MinGW-w64 GCC 13 for win-x64, Zig 0.17.1 for win-arm64 and linux-x64
```

`build.sh` stops on any compiler warning in the library's own sources and checks that each binary exports exactly `cp_abi_version` and `cp_convert_csv`.

- **win-x64** imports only `kernel32` and `msvcrt`. It uses MinGW's own C99 `printf`, because `msvcrt.dll` cannot format `%zu`.
- **win-arm64** imports `kernel32` and the Universal CRT.
- **linux-x64** needs glibc 2.28 or later.

## Windows binaries and macOS

- **Windows binaries were cross-compiled, not run.** They were inspected (PE type, exports, imports) but could not be executed in the build container. Run `dotnet test -c Release` once on the Windows server, or on a Windows machine, after changing them.
- **macOS is not bundled.** Linking the Rust library for macOS needs Apple's SDK, which the build container lacks. On a Mac, build both libraries yourself:
  - Rust: run `cargo build --release` in `finance-parquet/`.
  - C: run `./build.sh native` in `csv-parquet-c/`, which writes `build/libcsvparquet.dylib`. The macOS build is untested.

  Then copy them to `prebuilt/osx-arm64/`, or set `Conversion:NativeLibraryPath` and `Conversion:CLibraryPath`.

Third-party license texts for every linked crate, zstd and the toolchain runtimes are in `THIRD-PARTY-NOTICES/` (see `TOOLCHAINS.txt` there). They ship with the API as `native-NOTICES.zip`.
