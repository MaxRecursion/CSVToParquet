using System.IO.MemoryMappedFiles;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;

namespace ChoEtlComparison;

/// <summary>
/// Calls the bundled Rust (finance_parquet) or C (csvparquet) library through its C ABI, the way the API does: the
/// input is memory-mapped and handed over whole, and the Parquet file arrives through the write callback.
/// </summary>
internal sealed unsafe class NativeEngine : IEngine
{
    public enum Library { Rust, C }

    private readonly Library _library;
    private readonly bool _json;
    private readonly delegate* unmanaged[Cdecl]<byte*, ulong, int, byte*, Host*, byte*, nuint, int> _rustConvert;
    private readonly delegate* unmanaged[Cdecl]<byte*, ulong, COptions*, Host*, byte*, nuint, int> _cConvert;

    /// <param name="threads">Size of the library's worker pool; 0 for one worker per logical processor.</param>
    public NativeEngine(Library library, bool json, int threads)
    {
        _library = library;
        _json = json;
        string prefix = library == Library.Rust ? "fp" : "cp";
        nint handle = NativeLibrary.Load(LibraryPath(library == Library.Rust ? "finance_parquet" : "csvparquet"));

        int expectedAbi = library == Library.Rust ? 4 : 5;
        int abi = ((delegate* unmanaged[Cdecl]<int>)NativeLibrary.GetExport(handle, $"{prefix}_abi_version"))();
        if (abi != expectedAbi)
        {
            throw new InvalidOperationException($"{library} library implements ABI {abi}, expected {expectedAbi}");
        }

        // The pool is sized once, before the first conversion.
        int pool = ((delegate* unmanaged[Cdecl]<int, int>)NativeLibrary.GetExport(handle, $"{prefix}_configure"))(threads);
        if (pool <= 0)
        {
            throw new InvalidOperationException($"{library} library could not start its worker pool");
        }

        if (library == Library.Rust)
        {
            _rustConvert = (delegate* unmanaged[Cdecl]<byte*, ulong, int, byte*, Host*, byte*, nuint, int>)
                NativeLibrary.GetExport(handle, "fp_convert_v3");
        }
        else
        {
            _cConvert = (delegate* unmanaged[Cdecl]<byte*, ulong, COptions*, Host*, byte*, nuint, int>)
                NativeLibrary.GetExport(handle, json ? "cp_convert_json" : "cp_convert_csv");
        }
    }

    public string Convert(string input, string output)
    {
        // The length comes from the opened file: FileInfo.Length is the size of a symbolic link itself, not its target.
        var source = new FileStream(input, FileMode.Open, FileAccess.Read, FileShare.Read, 1);
        long length = source.Length;
        using var map = MemoryMappedFile.CreateFromFile(source, null, 0, MemoryMappedFileAccess.Read, HandleInheritability.None, leaveOpen: false);
        using var view = map.CreateViewAccessor(0, length, MemoryMappedFileAccess.Read);
        using var file = new FileStream(output, FileMode.Create, FileAccess.Write, FileShare.None, 1 << 20);
        var target = GCHandle.Alloc(file);
        byte* data = null;
        view.SafeMemoryMappedViewHandle.AcquirePointer(ref data);
        try
        {
            data += view.PointerOffset;
            var host = new Host { StructSize = sizeof(Host), Context = GCHandle.ToIntPtr(target), Write = &Write };
            var message = new byte[1 << 16];
            int status;
            fixed (byte* text = message)
            {
                if (_library == Library.Rust)
                {
                    fixed (byte* options = "{\"zstdLevel\":3}\0"u8)
                    {
                        status = _rustConvert(data, (ulong)length, _json ? 0 : 1, options, &host, text, (nuint)message.Length);
                    }
                }
                else
                {
                    var options = new COptions
                    {
                        StructSize = sizeof(COptions),
                        ZstdLevel = 3,
                        Delimiter = _json ? 0 : ',',
                        ExpectedLength = length,
                        Format = _json ? 1 : 0,
                    };
                    status = _cConvert(data, (ulong)length, &options, &host, text, (nuint)message.Length);
                }
            }

            int end = Array.IndexOf(message, (byte)0);
            string summary = Encoding.UTF8.GetString(message, 0, end < 0 ? message.Length : end);
            if (status != 0)
            {
                throw new InvalidOperationException($"{_library} library returned {status}: {summary}");
            }

            return summary;
        }
        finally
        {
            view.SafeMemoryMappedViewHandle.ReleasePointer();
            target.Free();
        }
    }

    /// <summary>The bundled library for this OS and process architecture, as the API locates it.</summary>
    private static string LibraryPath(string name)
    {
        string file = OperatingSystem.IsWindows() ? $"{name}.dll" : OperatingSystem.IsMacOS() ? $"lib{name}.dylib" : $"lib{name}.so";
        string os = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsMacOS() ? "osx" : "linux";
        string rid = $"{os}-{RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant()}";
        return Path.Combine(AppContext.BaseDirectory, "runtimes", rid, "native", file);
    }

    /// <summary>Appends the bytes to the output file; a call without bytes means the file starts again.</summary>
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static int Write(nint context, byte* data, nuint length)
    {
        try
        {
            var file = (FileStream)GCHandle.FromIntPtr(context).Target!;
            if (data == null && length == 0)
            {
                file.SetLength(0);
                return 0;
            }

            while (length > 0)
            {
                int count = (int)Math.Min(length, (nuint)int.MaxValue);
                file.Write(new ReadOnlySpan<byte>(data, count));
                data += count;
                length -= (nuint)count;
            }

            return 0;
        }
        catch (IOException)
        {
            return 1;
        }
    }

    /// <summary><c>cp_host</c> in csvparquet.h, and the same layout as <c>Host</c> in finance-parquet.</summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct Host
    {
        public int StructSize;
        public int Reserved;
        public nint Context;
        public delegate* unmanaged[Cdecl]<nint, byte*, nuint, int> Write;
        public nint Begin;
        public nint IsCancelled;
    }

    /// <summary><c>cp_options</c> in csvparquet.h.</summary>
    [StructLayout(LayoutKind.Sequential)]
    private struct COptions
    {
        public int StructSize;
        public int ZstdLevel;
        public int Delimiter;
        public int Threads;
        public long MaxRowGroupRows;
        public int SchemaCount;
        public int SchemaMode;
        public nint Schema;
        public long ExpectedLength;
        public int Format;
        public int Reserved;
    }
}
