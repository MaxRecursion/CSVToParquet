# Bundled Parquet conversion libraries

The ZSTD routes are served by two native libraries with the same type rules, values and error messages:

- **`finance-parquet`** (Rust) backs `/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet` and `/api/convert/json-to-zstd-parquet`. It converts CSV and JSON on one process-wide rayon pool.
- **`csvparquet`** (C11, in `csv-parquet-c/`) backs `/api/convert/c/csv-to-zstd-parquet`, `/api/convert/c/base64-csv-to-zstd-parquet` and `/api/convert/c/json-to-zstd-parquet`. It converts CSV and JSON and depends on nothing but zstd. See [csv-parquet-c/README.md](csv-parquet-c/README.md).

See the [README](../README.md#zstd-routes-native-converters) for the type rules and measurements.

The API project ships the Release binaries under `prebuilt/` as content. Ordinary .NET builds copy every platform's binaries to `runtimes/<rid>/native/`; a RID-specific publish copies only its own. Neither the build machine nor the server needs Rust or a C compiler. The service loads both libraries at start-up and refuses to start, naming the file, if either is missing or built for another ABI version.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `ab2724061d792ef5286f8d8c69964b54df32e9e707ae5a9ebdd0fa3d278c2246` |
| win-x64 | csvparquet.dll | `8159e6d58df1e220164009f6e6cd3900b3a7541831449c4615cbeb871912903d` |
| win-arm64 | finance_parquet.dll | `b2cb918cb44ac99b279879762c733e2df3910ef17159e7cb0717c9211a075968` |
| win-arm64 | csvparquet.dll | `9b3eb24a052b720f9204cbcd917c6054146850a1f5cea11843a8e4b0fdf8dc55` |
| linux-x64 (glibc 2.28+) | libfinance_parquet.so | `3e7eede6a968865a4993f6735af25399dad01d7719cc87e0ede750b012fd785f` |
| linux-x64 (glibc 2.28+) | libcsvparquet.so | `7ef4c5d3d004c141998ff1743c6105f0437e50875dec05351a639b39e9b623c5` |

To check a deployed copy on Windows, run `Get-FileHash .\runtimes\win-x64\native\*.dll` in the site folder and compare it with the table.

## Rust C ABI (version 4)

| Export | Purpose |
|---|---|
| `int fp_abi_version(void)` | Returns 4. |
| `int fp_configure(int threads)` | Sizes the shared worker pool before the first conversion (`Conversion:NativeThreads`; 0 = one per CPU). Returns the pool size. |
| `int fp_session_open(options_json, Session **session, message, capacity)` | Opens a CSV or JSON session (`format` in the options). |
| `int fp_session_feed(session, data, length, const fp_host *host, message, capacity)` | Takes the input received so far. |
| `int fp_session_finish(session, data, length, host, message, capacity)` | Takes the complete input and finishes. |
| `void fp_session_close(Session *session)` | Releases the session once its tasks have stopped; never calls the host. |
| `int fp_convert_v3(data, length, format, options_json, host, message, capacity)` | Converts an input held in memory: `format` 0 = JSON, 1 = CSV. |

`options_json` is `{"format":"csv","zstdLevel":3,"delimiter":",","schema":{"col":"TYPE"},"schemaMode":"exact","maxRowGroupRows":122880,"expectedLength":0}`, every field optional. `format` (sessions only) is `"csv"` or `"json"`. `schemaMode` is `"exact"` (the output holds exactly those columns) or `"expected"`: a guess at every column's inferred type, kept only when inference agrees. For CSV the guess names the whole header in order; for JSON every top-level key in order of first appearance, with nested types named as the summaries name them (`STRUCT("a" BIGINT, "tags" VARCHAR[])`), and a JSON guess naming a type inference never gives is ignored. `expectedLength` only sizes the work units. Version 4 added JSON sessions; `fp_convert_v3` converts a JSON input as a session fed once.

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

## C ABI (version 5)

`cp_abi_version()` returns 5. `cp_configure(threads)` starts the library's process-wide worker pool and returns its size; the host calls it at start-up. `cp_session_open`, `cp_session_feed`, `cp_session_finish` and `cp_session_close` convert a CSV, or JSON records (`cp_options.format`), fed while it arrives; `cp_convert_csv(data, length, options, host, message, capacity)` and `cp_convert_json` convert an input that is all there. `csv-parquet-c/include/csvparquet.h` documents the options struct (including `format`, `schema_mode` and `expected_length`), the host callbacks, the column kinds and type names of a schema and the status codes, which match the Rust ones. [csv-parquet-c/README.md](csv-parquet-c/README.md) explains the session semantics. Version 5 added JSON sessions and `cp_column_spec.type`; version 4 added `cp_convert_json`.

## How both libraries use every core

Both split a conversion into small tasks on their shared pool:
- for CSV, quote and line counting, UTF-8 validation and type inference over chunks of 64 KiB to 1 MiB, cut on the same fixed grid as the bytes arrive, so a conversion fed in any pieces gives the same file;
- for JSON, UTF-8 validation and a structural scan as the bytes arrive, then type inference over chunks that end at top-level record ends 1-16 MiB apart, cut only once a cut is certain, so here too any feeding gives the same file;
- per row group, parsing chunk by chunk (with the structural index described in the C library's README), then encoding and compressing each column separately;
- writing row groups in order on the calling thread.

This design has three effects:
- **The cores stay busy to the end of each pass.** No task is longer than a megabyte of parsing or one column chunk.
- **Row groups keep DuckDB's 122,880-row size whatever the core count.** Before, the libraries made row groups smaller to occupy more cores.
- **Concurrent uploads share one pool** instead of oversubscribing the machine.

On Windows both pools place their workers in every processor group, so servers with more than 64 logical processors use all of them on Windows versions that do not do this by default. See the [README](../README.md#how-the-native-converters-use-every-core) for measurements.

## How the Rust binaries were built

All three were built from `finance-parquet/` at version 0.4.0 with the locked dependencies in `Cargo.lock` (Apache Arrow/Parquet 60.2.0), Rust 1.97.0, `CARGO_PROFILE_RELEASE_STRIP=symbols` and the crate's release profile (fat LTO, one codegen unit), on Ubuntu 24.04 x64:

```sh
cd native/finance-parquet
cargo test --release            # 35 unit tests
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
./build.sh test       # 1,149,000+ checks under AddressSanitizer and UndefinedBehaviorSanitizer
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
