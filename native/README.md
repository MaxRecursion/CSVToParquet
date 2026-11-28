# Bundled Parquet conversion library

`finance-parquet` is the Rust library behind the ZSTD routes. It converts a spooled CSV or JSON upload to ZSTD Parquet with lossless whole-file type inference, parsing, converting and encoding row groups in parallel on one process-wide thread pool. See the [README](../README.md#zstd-routes-native-converter) for the type rules and measurements.

The API project ships the Release binaries under `prebuilt/` as content. Ordinary .NET builds copy every platform's binary to `runtimes/<rid>/native/`; a RID-specific publish copies only its own. Neither the build machine nor the server needs Rust.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `c8a2b9f092c1d9d450fda2055b8822f0667fe7be01dd03e0c991f4f9298cc7cf` |
| win-arm64 | finance_parquet.dll | `852ef98f84d06ccecaa0213dc4d14766c849e30d4b39c902b0df1ab7d306cd2b` |
| linux-x64 (glibc 2.28+) | libfinance_parquet.so | `fd2a62e555477ffb7e69cc4974b0271884ac0dff26830048bc1c6b599c97c186` |

To check a deployed copy on Windows, run `Get-FileHash .\runtimes\win-x64\native\finance_parquet.dll` in the site folder and compare it with the table.

## C ABI (version 2)

| Export | Purpose |
|---|---|
| `int fp_abi_version(void)` | Returns 2. The host refuses to start against any other value, or a library without this export, and names the file. |
| `int fp_configure(int threads)` | Sizes the shared worker pool before the first conversion (`Conversion:NativeThreads`; 0 = one per CPU). Returns the pool size. |
| `int fp_convert_v2(input, output, format, options_json, is_cancelled, context, message, capacity)` | Converts a file. `format` 0 = JSON, 1 = CSV. `options_json` is `{"zstdLevel":3,"delimiter":",","schema":{"col":"TYPE"},"maxRowGroupRows":122880}` with every field optional. Returns 0 (ok; `message` holds a JSON summary with rows, row groups and column types), 1 (the data cannot be converted: HTTP 422), 2 (server failure), 3 (cancelled) or 4 (unusable options: HTTP 400). |

The library memory-maps the input, which the host keeps unchanged for the duration of the call. It calls `is_cancelled` only on the calling thread, roughly every 50 ms. Base64 is decoded by the host while the upload is received, so the library only reads CSV and JSON.

## How the binaries were built

All three were built from `finance-parquet/` at version 0.2.0 with the locked dependencies in `Cargo.lock` (Apache Arrow/Parquet 60.2.0), Rust 1.97.0, `CARGO_PROFILE_RELEASE_STRIP=symbols` and the crate's release profile (fat LTO, one codegen unit), on Ubuntu 24.04 x64:

```sh
cd native/finance-parquet
cargo test --release            # 22 unit tests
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
- The Windows binaries were cross-compiled and inspected (PE type, exports, imports) but could not be executed in the build container. Run `dotnet test -c Release` once on the Windows server, or on a Windows machine, after changing them.
- **macOS** is not bundled: linking for macOS needs Apple's SDK (CoreFoundation), which the build container lacks. On a Mac, run `cargo build --release` in `finance-parquet/` and either copy `target/release/libfinance_parquet.dylib` to `prebuilt/osx-arm64/` or set `Conversion:NativeLibraryPath` to it.

Third-party license texts for every linked crate and the toolchain runtimes are in `THIRD-PARTY-NOTICES/` (see `TOOLCHAINS.txt` there) and ship with the API as `finance-parquet-NOTICES.zip`.
