using System.Runtime.InteropServices;

namespace CsvToParquet.Api;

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
}
