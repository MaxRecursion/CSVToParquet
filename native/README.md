# Bundled Parquet conversion libraries

The ZSTD routes are served by two native libraries with the same type rules, values and error messages:

- **`finance-parquet`** (Rust) backs `/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet` and `/api/convert/json-to-zstd-parquet`. It converts CSV and JSON on one process-wide rayon pool.
- **`csvparquet`** (C11, in `csv-parquet-c/`) backs `/api/convert/c/csv-to-zstd-parquet`, `/api/convert/c/base64-csv-to-zstd-parquet` and `/api/convert/c/json-to-zstd-parquet`. It converts CSV and JSON and depends on nothing but zstd. See [csv-parquet-c/README.md](csv-parquet-c/README.md).

See the [README](../README.md#zstd-routes-native-converters) for the type rules and measurements.

The API project ships the Release binaries under `prebuilt/` as content. Ordinary .NET builds copy every platform's binaries to `runtimes/<rid>/native/`; a RID-specific publish copies only its own. Neither the build machine nor the server needs Rust or a C compiler. The service loads both libraries at start-up and refuses to start, naming the file, if either is missing or built for another ABI version.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `1339867d484776360baa5b7298d8224b044ef01a023085365da9c7a01d4a871b` |
| win-x64 | csvparquet.dll | `0b0c40fed7a6c36469c6cde117527d1a19d02eb0af454f1e1871fb46a811e06b` |
| win-arm64 | finance_parquet.dll | `dd8e7335e56a98e4b2df825ef93c7d2f5b883ed475f42f7dbf9fff59e52adac2` |
| win-arm64 | csvparquet.dll | `82774c4411cb420d87ed053bde1a114a25254974aed95e533b7069d7267c0d25` |
| linux-x64 (glibc 2.28+) | libfinance_parquet.so | `7a98505cacd7453605f411570fc662d6d8b21a00b9c4f0f32c6fb1f34706c297` |
| linux-x64 (glibc 2.28+) | libcsvparquet.so | `59ebbf045df11a48e48ff058c1780beee30a320f3b8c7d5ce124b6680f914418` |

To check a deployed copy on Windows, run `Get-FileHash .\runtimes\win-x64\native\*.dll` in the site folder and compare it with the table.

## Rust C ABI (version 3)

| Export | Purpose |
|---|---|
| `int fp_abi_version(void)` | Returns 3. |
| `int fp_configure(int threads)` | Sizes the shared worker pool before the first conversion (`Conversion:NativeThreads`; 0 = one per CPU). Returns the pool size. |
| `int fp_session_open(options_json, Session **session, message, capacity)` | Opens a CSV session. |
| `int fp_session_feed(session, data, length, const fp_host *host, message, capacity)` | Takes the input received so far. |
| `int fp_session_finish(session, data, length, host, message, capacity)` | Takes the complete input and finishes. |
| `void fp_session_close(Session *session)` | Releases the session once its tasks have stopped; never calls the host. |
| `int fp_convert_v3(data, length, format, options_json, host, message, capacity)` | Converts an input held in memory: `format` 0 = JSON, 1 = CSV. |

`options_json` is `{"zstdLevel":3,"delimiter":",","schema":{"col":"TYPE"},"schemaMode":"exact","maxRowGroupRows":122880,"expectedLength":0}`, every field optional. `schemaMode` is `"exact"` (the output holds exactly those columns) or `"expected"` (CSV only: a guess at every header column's inferred type, kept only when inference agrees). `expectedLength` only sizes the work units.

`fp_host` has the same layout as the C library's `cp_host` (see below): `struct_size`, a reserved int, `context`, and the `write`, `begin` and `is_cancelled` callbacks.

Every call returns one of these codes:

| Code | Meaning |
|---|---|
| 0 | OK: `message` holds a JSON summary with rows, row groups and column types, without the columns when they would not fit in `capacity` |
| 1 | The data cannot be converted: HTTP 422 |
| 2 | Server failure |
| 3 | Cancelled |
| 4 | Unusable options: HTTP 400 |

Both libraries read the input from memory the host keeps readable; the host memory-maps the spooled upload as it grows. They call back only on the calling thread, during the call, and poll `is_cancelled` roughly every 50 ms. Base64 and compressed bodies are decoded by the host while the upload is received, so neither library reads Base64, gzip, deflate or Brotli.

## C ABI (version 4)

`cp_abi_version()` returns 4. `cp_configure(threads)` starts the library's process-wide worker pool and returns its size; the host calls it at start-up. `cp_session_open`, `cp_session_feed`, `cp_session_finish` and `cp_session_close` convert a CSV fed while it arrives, `cp_convert_csv(data, length, options, host, message, capacity)` converts one that is all there, and `cp_convert_json` (added in version 4) converts JSON records held in memory. `csv-parquet-c/include/csvparquet.h` documents the options struct (including `schema_mode` and `expected_length`), the host callbacks, the column kinds of a schema and the status codes, which match the Rust ones. [csv-parquet-c/README.md](csv-parquet-c/README.md) explains the session semantics.

## How both libraries use every core

Both split a conversion into small tasks on their shared pool:
- quote and line counting, UTF-8 validation and type inference over chunks of 64 KiB to 1 MiB, cut on the same fixed grid as the bytes arrive, so a conversion fed in any pieces gives the same file;
- per row group, parsing chunk by chunk (with the structural index described in the C library's README), then encoding and compressing each column separately;
- writing row groups in order on the calling thread.

This design has three effects:
- **The cores stay busy to the end of each pass.** No task is longer than a megabyte of parsing or one column chunk.
- **Row groups keep DuckDB's 122,880-row size whatever the core count.** Before, the libraries made row groups smaller to occupy more cores.
- **Concurrent uploads share one pool** instead of oversubscribing the machine.

On Windows both pools place their workers in every processor group, so servers with more than 64 logical processors use all of them on Windows versions that do not do this by default. See the [README](../README.md#how-the-native-converters-use-every-core) for measurements.

## How the Rust binaries were built

All three were built from `finance-parquet/` at version 0.3.1 with the locked dependencies in `Cargo.lock` (Apache Arrow/Parquet 60.2.0), Rust 1.97.0, `CARGO_PROFILE_RELEASE_STRIP=symbols` and the crate's release profile (fat LTO, one codegen unit), on Ubuntu 24.04 x64:

```sh
cd native/finance-parquet
cargo test --release            # 30 unit tests
# win-x64: MinGW-w64 GCC (apt install mingw-w64)
CARGO_TARGET_X86_64_PC_WINDOWS_GNU_LINKER=x86_64-w64-mingw32-gcc CC_x86_64_pc_windows_gnu=x86_64-w64-mingw32-gcc \
  AR_x86_64_pc_windows_gnu=x86_64-w64-mingw32-ar cargo build --release --target x86_64-pc-windows-gnu
# win-arm64 and linux-x64: Zig via cargo-zigbuild (pip install ziglang cargo-zigbuild)
cargo zigbuild --release --target aarch64-pc-windows-gnullvm
cargo zigbuild --release --target x86_64-unknown-linux-gnu.2.28
```

Copy `target/<target>/release/<file>` to the matching `prebuilt/<rid>/` folder and update the digests above.

- **win-x64** exports exactly the seven functions above and imports only Windows system DLLs (`kernel32`, `ntdll`, `msvcrt`, `userenv`, `ws2_32`, `bcryptprimitives`, and the `api-ms-win-core-synch-l1-2-0` API set of Windows 8 and later), so it needs nothing beyond the ASP.NET Core Hosting Bundle on the IIS server.
- **win-arm64** is linked by Zig, which exports the library's internal symbols as well as the seven functions. That is harmless; it imports the Universal CRT and Windows system DLLs.
- **linux-x64** needs glibc 2.28 or later.

## How the C binaries were built

```sh
cd native/csv-parquet-c
./build.sh test       # 236,000+ checks under AddressSanitizer and UndefinedBehaviorSanitizer
./build.sh prebuilt   # MinGW-w64 GCC 13 for win-x64, Zig 0.17.1 for win-arm64 and linux-x64
```

`build.sh` stops on any compiler warning in the library's own sources and checks that each binary exports exactly `cp_abi_version`, `cp_configure`, `cp_convert_csv`, `cp_convert_json` and the four `cp_session_*` functions.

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
