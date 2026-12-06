using System.Runtime.InteropServices;

namespace CsvToParquet;

/// <summary>Finds a bundled native library for this OS and process architecture.</summary>
internal static class NativeLibraryLocator
{
    /// <summary>The configured path, else the bundled library for this OS and process architecture, else one beside the app.</summary>
    /// <param name="configured">A path from configuration, absolute or relative to the app folder; null or empty to search.</param>
    /// <param name="name">The library name without prefix or extension, such as <c>csvparquet</c>.</param>
    /// <remarks>
    /// The portable RID (win-x64, linux-x64, ...) is derived from the OS and architecture rather than taken from
    /// <see cref="RuntimeInformation.RuntimeIdentifier"/>, which is a distro-specific RID such as <c>ubuntu.24.04-x64</c>
    /// on Linux distributions' own .NET builds and would miss the bundled file.
    /// </remarks>
    public static IEnumerable<string> Candidates(string? configured, string name)
    {
        if (!string.IsNullOrWhiteSpace(configured))
        {
            yield return Path.GetFullPath(configured, AppContext.BaseDirectory);
            yield break;
        }

        var file = OperatingSystem.IsWindows() ? $"{name}.dll"
            : OperatingSystem.IsMacOS() ? $"lib{name}.dylib"
            : $"lib{name}.so";
        var os = OperatingSystem.IsWindows() ? "win" : OperatingSystem.IsMacOS() ? "osx" : "linux";
        var arch = RuntimeInformation.ProcessArchitecture.ToString().ToLowerInvariant();
        var portable = $"{os}-{arch}";
        yield return Path.Combine(AppContext.BaseDirectory, "runtimes", portable, "native", file);
        if (!string.Equals(RuntimeInformation.RuntimeIdentifier, portable, StringComparison.OrdinalIgnoreCase))
        {
            yield return Path.Combine(AppContext.BaseDirectory, "runtimes", RuntimeInformation.RuntimeIdentifier, "native", file);
        }

        yield return Path.Combine(AppContext.BaseDirectory, file);
    }

    /// <summary>
    /// Loads the configured library, else the bundled one for this OS and architecture, else whatever the runtime's own
    /// probing finds for <paramref name="name"/> (the app's deps.json native assets, which is where a NuGet package's
    /// <c>runtimes/&lt;rid&gt;/native</c> files are listed, then the system search path).
    /// </summary>
    /// <param name="configured">A path from configuration, absolute or relative to the app folder; null or empty to search.</param>
    /// <param name="name">The library name without prefix or extension, such as <c>csvparquet</c>.</param>
    /// <param name="what">The library in error messages, such as <c>The C Parquet library</c>.</param>
    /// <param name="setting">The setting a host offers for the library's path, named in the error; null for none.</param>
    /// <param name="path">The file that was loaded, or <paramref name="name"/> when the runtime's probing found it.</param>
    /// <exception cref="InvalidOperationException">No library was found.</exception>
    public static nint Load(string? configured, string name, string what, string? setting, out string path)
    {
        var candidates = Candidates(configured, name).ToList();
        if (candidates.FirstOrDefault(File.Exists) is { } file)
        {
            path = file;
            return NativeLibrary.Load(file);
        }

        if (string.IsNullOrWhiteSpace(configured)
            && NativeLibrary.TryLoad(name, typeof(NativeLibraryLocator).Assembly, null, out var handle))
        {
            path = name;
            return handle;
        }

        throw new InvalidOperationException(
            $"{what} was not found. Deploy the whole publish folder, including runtimes/<rid>/native" +
            (setting is null ? "" : $", or set {setting}") + ". Searched: " + string.Join("; ", candidates));
    }
}
