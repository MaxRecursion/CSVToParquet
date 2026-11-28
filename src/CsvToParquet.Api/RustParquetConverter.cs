using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Win32.SafeHandles;

namespace CsvToParquet.Api;

// Values are part of the C ABI exported by native/finance-parquet.
internal enum NativeInputFormat { Json = 0, Csv = 1, Base64Csv = 2 }

internal sealed class RustParquetConverter : IDisposable
{
    private readonly LibraryHandle _library;
    private readonly ConvertFile _convert;
    private static readonly CancellationProbe Probe = context =>
        ((CancellationToken)GCHandle.FromIntPtr(context).Target!).IsCancellationRequested ? 1 : 0;

    public RustParquetConverter(IConfiguration config)
    {
        var fileName = OperatingSystem.IsWindows() ? "finance_parquet.dll" :
            OperatingSystem.IsMacOS() ? "libfinance_parquet.dylib" : "libfinance_parquet.so";
        var overridePath = config["Conversion:NativeLibraryPath"] ?? config["NativeComparison:LibraryPath"];
        var bundled = Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.RuntimeIdentifier, "native", fileName);
        // Continue to support manually deployed libraries beside the application as well.
        var path = overridePath is not null ? Path.GetFullPath(overridePath, AppContext.BaseDirectory) :
            File.Exists(bundled) ? bundled : Path.Combine(AppContext.BaseDirectory, fileName);
        _library = new(NativeLibrary.Load(path));
        try
        {
            var address = NativeLibrary.GetExport(_library.DangerousGetHandle(), "fp_convert");
            _convert = Marshal.GetDelegateForFunctionPointer<ConvertFile>(address);
        }
        catch
        {
            _library.Dispose();
            throw;
        }
    }

    // The shared converter admission limit bounds the number of dedicated native threads.
    public Task ConvertAsync(string input, string output, NativeInputFormat format, string? schema, int level, CancellationToken ct) =>
        Task.Factory.StartNew(() => Convert(input, output, format, schema, level, ct), ct,
            TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private void Convert(string input, string output, NativeInputFormat format, string? schema, int level, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var addedReference = false;
        var handle = GCHandle.Alloc(ct);
        try
        {
            // A conversion can outlive the host's graceful shutdown timeout.
            _library.DangerousAddRef(ref addedReference);
            var error = new byte[1024];
            var status = _convert(input, output, (int)format, schema, level, Probe, GCHandle.ToIntPtr(handle),
                error, (nuint)error.Length);
            ct.ThrowIfCancellationRequested();
            if (status == 0) return;
            var end = Array.IndexOf(error, (byte)0);
            var detail = Encoding.UTF8.GetString(error, 0, end < 0 ? error.Length : end);
            if (status == 1) throw new InvalidDataException(detail);
            if (status == 3) throw new OperationCanceledException(ct);
            throw new IOException($"Rust conversion failed ({status}): {detail}");
        }
        finally
        {
            if (addedReference) _library.DangerousRelease();
            handle.Free();
        }
    }

    public void Dispose() => _library.Dispose();

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int CancellationProbe(nint context);

    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    private delegate int ConvertFile([MarshalAs(UnmanagedType.LPUTF8Str)] string input,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string output, int format,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string? schema, int zstdLevel,
        CancellationProbe probe, nint context, [Out] byte[] error, nuint errorCapacity);

    private sealed class LibraryHandle : SafeHandleZeroOrMinusOneIsInvalid
    {
        public LibraryHandle(nint value) : base(true) => SetHandle(value);
        protected override bool ReleaseHandle()
        {
            NativeLibrary.Free(handle);
            return true;
        }
    }
}
