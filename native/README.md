# Bundled Parquet conversion library

The API project ships the Release binaries under `prebuilt/` as application content. Ordinary .NET builds copy them to `runtimes/<rid>/native/`. A RID-specific publish selects the matching binary. Both the .NET build machine and the server use those files directly. The Rust crate, compiler and source-generation tools are needed only when maintaining the native code.

| .NET RID | File under `prebuilt/<rid>/` | SHA-256 |
|---|---|---|
| win-x64 | finance_parquet.dll | `e456b69011fa2c42120d8f25a1779c724f5f6d546690452806d6d15c8021bc76` |
| win-arm64 | finance_parquet.dll | `270f426c36ef5441f53a944f7b3b60207fe0d844012f9772f1454a4d57f09011` |
| osx-arm64 | libfinance_parquet.dylib | `3cb56f6cba95bad93adbf1e8a4caaad5d178479178a074d735f8913b255cfd09` |
| linux-x64 (glibc) | libfinance_parquet.so | `68b5637f0142aee176db3efff7efe651dab68a3520365988496af55f7b89909a` |

The Windows PE libraries each export `fp_convert` using the C ABI and depend on Windows system libraries and the Universal CRT. Arrow, the Parquet writer and ZSTD are linked into the converter. The host resolves the library using its process runtime identifier. `Conversion:NativeLibraryPath` can point to a custom build on another platform. An existing `NativeComparison:LibraryPath` override also works.

The published filenames and SHA-256 digests were verified for both Windows architectures. The .NET integration tests and published HTTP smoke tests ran on macOS arm64. The Windows/IIS and Linux runtimes were not exercised on this Mac. To validate an unpacked Windows x64 publish in PowerShell, run `Get-FileHash .\runtimes\win-x64\native\finance_parquet.dll` and compare it with the table. To test from source on Windows, run `dotnet test -c Release -p:IncludeBenchmarkClient=false`.

## Maintaining the prebuilts

The shipped artifacts use rustc 1.100.0, the locked dependencies in `finance-parquet/Cargo.lock`, and Apache Arrow/Parquet 60.2.0. Conversion code lives in `finance-parquet/src`. The two Windows builds used the LLVM-MinGW UCRT 20261117 toolchain and the Rust GNU LLVM targets. With Cargo and that toolchain's `bin` directory on PATH, run the following from the repository root on the maintainer machine.

```sh
rustup target add x86_64-pc-windows-gnullvm aarch64-pc-windows-gnullvm
for cpu in x86_64 aarch64; do
  target="$cpu-pc-windows-gnullvm"
  env "CARGO_TARGET_$(echo "$target" | tr '[:lower:]-' '[:upper:]_')_LINKER=$cpu-w64-mingw32-clang" \
    "CC_${cpu}_pc_windows_gnullvm=$cpu-w64-mingw32-clang" "AR_${cpu}_pc_windows_gnullvm=llvm-ar" \
    CARGO_PROFILE_RELEASE_STRIP=symbols cargo build --locked --release --target "$target" --manifest-path native/finance-parquet/Cargo.toml
done
```

The outputs are `native/finance-parquet/target/<target>/release/finance_parquet.dll`. Inspect PE headers, exports and imports with `llvm-readobj --file-headers --coff-exports --coff-imports`. The macOS build used Cargo Release, `strip -x`, an `@rpath/libfinance_parquet.dylib` install name and an ad-hoc signature. The Linux build targeted `x86_64-unknown-linux-gnu` with Zig 0.13's C compiler targeting glibc 2.28. Update the matching files under `prebuilt/` and the digests above after a native source change. Third-party license texts and notices accompany the library in `THIRD-PARTY-NOTICES.zip`, which the API publishes as `finance-parquet-NOTICES.zip`.
