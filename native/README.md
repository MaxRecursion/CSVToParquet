# Bundled Parquet conversion libraries

The ZSTD routes are served by two native libraries with the same type rules, values and error messages:

- **`finance-parquet`** (Rust) backs `/api/convert/csv-to-zstd-parquet`, `/api/convert/base64-csv-to-zstd-parquet` and `/api/convert/json-to-zstd-parquet`. It converts CSV and JSON on one process-wide rayon pool.
- **`csvparquet`** (C11, in `csv-parquet-c/`) backs `/api/convert/c/csv-to-zstd-parquet`, `/api/convert/c/base64-csv-to-zstd-parquet` and `/api/convert/c/json-to-zstd-parquet`. It converts CSV and JSON and depends on nothing but zstd. See [csv-parquet-c/README.md](csv-parquet-c/README.md).

See the [README](../README.md#zstd-routes-native-converters) for the type rules and measurements.

The API project ships the Release binaries under `prebuilt/` as content. Ordinary .NET builds copy every platform's binaries to `runtimes/<rid>/native/`; a RID-specific publish copies only its own. Neither the build machine nor the server needs Rust or a C compiler. The service loads both libraries at start-up and refuses to start, naming the file, if either is missing or built for another ABI version.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `9cfd2810f753f603fd840885a991a59d78cda6b97204f701b28c5b62dae637f1` |
| win-x64 | csvparquet.dll | `f6b1b2eac61cefb8eb335d1f0f51cc57251738cff4e43bbb1d2a6839510a38a9` |
| win-arm64 | finance_parquet.dll | `443fcd8eb9208b268c5d5543a3345f55eb657cbeeac2cee8118f0de1a3cbc9ac` |
| win-arm64 | csvparquet.dll | `90a1149b5811b8e60075f180c5fe29e31bef3e1b744ca163317836ded64f5f7f` |
| linux-x64 (glibc 2.28+) | libfinance_parquet.so | `e47232696f4316ec6f31bc2201548998fd71688e58d9bdf085a2672c568cbf94` |
| linux-x64 (glibc 2.28+) | libcsvparquet.so | `b18777f5024820c008695896e23571161b460b11ffc4e1e40369ce976f3b9538` |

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

The bundled binaries were built from the locked Arrow/Parquet 60.2.0 dependency set with Rust 1.100.0. The Windows builds use LLVM-MinGW 20261117 (UCRT), and the Linux build uses Zig 0.17.1 targeting glibc 2.28. Use `CARGO_PROFILE_RELEASE_STRIP=symbols` and the crate's Release profile.

```sh
cd native/finance-parquet
cargo test --locked --release
CC_x86_64_pc_windows_gnullvm=x86_64-w64-mingw32-clang \
  AR_x86_64_pc_windows_gnullvm=llvm-ar \
  CARGO_TARGET_X86_64_PC_WINDOWS_GNULLVM_LINKER=x86_64-w64-mingw32-clang \
  cargo build --locked --release --target x86_64-pc-windows-gnullvm
CC_aarch64_pc_windows_gnullvm=aarch64-w64-mingw32-clang \
  AR_aarch64_pc_windows_gnullvm=llvm-ar \
  CARGO_TARGET_AARCH64_PC_WINDOWS_GNULLVM_LINKER=aarch64-w64-mingw32-clang \
  cargo build --locked --release --target aarch64-pc-windows-gnullvm
cargo zigbuild --locked --release --target x86_64-unknown-linux-gnu.2.28
```

Copy the DLLs and shared object from `target/<target>/release/` to the matching `prebuilt/<rid>/` folder and update the digests above. Both Windows DLLs export all seven Rust ABI functions and import only Windows system libraries, including the Universal CRT.

## How the C binaries were built

```sh
cd native/csv-parquet-c
./build.sh test
READOBJ=llvm-readobj NM=llvm-nm CC_WIN_X64=x86_64-w64-mingw32-clang \
  CC_WIN_ARM64=aarch64-w64-mingw32-clang ZIG=zig ./build.sh prebuilt
```

The Windows builds use LLVM-MinGW 20261117 (UCRT). The Linux build uses Zig 0.17.1 targeting glibc 2.28. The script checks that each binary exports exactly the eight C ABI functions.

## Windows binaries and macOS

- **Windows binaries were cross-compiled.** Both .NET publishes contain the matching DLLs. Their PE architecture, imports and exports were inspected. IIS execution remains unverified. Run `dotnet test -c Release` once on the Windows server, or on a Windows machine, after changing them.
- **macOS is not bundled.** Linking the Rust library for macOS needs Apple's SDK, which the build container lacks. On a Mac, build both libraries yourself:
  - Rust: run `cargo build --release` in `finance-parquet/`.
  - C: run `./build.sh native` in `csv-parquet-c/`, which writes `build/libcsvparquet.dylib`. The macOS ARM64 builds are used by the Release integration suite.

  Then copy them to `prebuilt/osx-arm64/`, or set `Conversion:NativeLibraryPath` and `Conversion:CLibraryPath`.

Third-party license texts for every linked crate, zstd and the toolchain runtimes are in `THIRD-PARTY-NOTICES/` (see `TOOLCHAINS.txt` there). They ship with the API as `native-NOTICES.zip`.
