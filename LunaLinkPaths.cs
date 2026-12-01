namespace LunaLink;

/// <summary>Where LunaLink keeps its durable state (outbox, inbox, write results, license cache).</summary>
internal static class LunaLinkPaths
{
    private const string FolderName = "LunaLink";

    /// <summary>
    /// The data directory: <c>SCADA_DATA_DIR</c> when set, otherwise <c>LunaLink</c> under local application data.
    /// </summary>
    public static string DataDirectory => ResolveDataDirectory(
        Environment.GetEnvironmentVariable("SCADA_DATA_DIR"),
        option => Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData, option),
        Environment.CurrentDirectory);

    public static string DataFile(string fileName) => Path.Combine(DataDirectory, fileName);

    /// <summary>
    /// Resolves the data directory. On Linux, .NET returns an empty local application data path when
    /// <c>~/.local/share</c> does not exist; versions up to 1.1.3 then wrote their databases to
    /// <c>LunaLink</c> under the working directory, where a stale inbox could outlive the deployment
    /// it belonged to. The folder is now created instead, and the working directory is never chosen
    /// for new data.
    /// </summary>
    internal static string ResolveDataDirectory(
        string? configured,
        Func<Environment.SpecialFolderOption, string> localApplicationData,
        string currentDirectory)
    {
        if (!string.IsNullOrWhiteSpace(configured))
            return configured;

        var created = localApplicationData(Environment.SpecialFolderOption.Create);
        var preferred = string.IsNullOrEmpty(created) ? null : Path.Combine(created, FolderName);

        // Keep using data written by earlier versions, so an upgrade does not drop unsent batches.
        if (string.IsNullOrEmpty(localApplicationData(Environment.SpecialFolderOption.None)))
        {
            var legacy = Path.Combine(currentDirectory, FolderName);
            if (Directory.Exists(legacy) && (preferred is null || !Directory.Exists(preferred)))
                return legacy;
        }

        return preferred ?? Path.Combine(Path.GetTempPath(), FolderName);
    }
}
