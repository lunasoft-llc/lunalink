using FluentAssertions;

namespace LunaLink.Tests;

public sealed class DataDirectoryTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "lunalink-paths", Guid.NewGuid().ToString("N"));
    private readonly string _cwd;
    private readonly string _home;

    public DataDirectoryTests()
    {
        _cwd = Path.Combine(_root, "app");
        _home = Path.Combine(_root, "home", ".local", "share");
        Directory.CreateDirectory(_cwd);
    }

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    // Linux without ~/.local/share: .NET returns "" unless asked to create the folder.
    private Func<Environment.SpecialFolderOption, string> MissingLocalData() =>
        option => option == Environment.SpecialFolderOption.Create ? _home : "";

    [Fact]
    public void ConfiguredDirectory_IsUsed()
    {
        var configured = Path.Combine(_root, "configured");

        LunaLinkPaths.ResolveDataDirectory(configured, MissingLocalData(), _cwd).Should().Be(configured);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void BlankConfiguredDirectory_IsIgnored(string configured)
    {
        LunaLinkPaths.ResolveDataDirectory(configured, MissingLocalData(), _cwd)
            .Should().Be(Path.Combine(_home, "LunaLink"));
    }

    [Fact]
    public void MissingLocalApplicationData_IsCreated_InsteadOfUsingWorkingDirectory()
    {
        var dir = LunaLinkPaths.ResolveDataDirectory(null, MissingLocalData(), _cwd);

        dir.Should().Be(Path.Combine(_home, "LunaLink"));
        dir.Should().NotStartWith(_cwd);
    }

    [Fact]
    public void DataWrittenByEarlierVersionsInWorkingDirectory_IsKept()
    {
        var legacy = Path.Combine(_cwd, "LunaLink");
        Directory.CreateDirectory(legacy);
        File.WriteAllText(Path.Combine(legacy, "outbox.db"), "");

        LunaLinkPaths.ResolveDataDirectory(null, MissingLocalData(), _cwd).Should().Be(legacy);
    }

    [Fact]
    public void LegacyDirectory_IsIgnored_OnceTheNewLocationHasData()
    {
        Directory.CreateDirectory(Path.Combine(_cwd, "LunaLink"));
        Directory.CreateDirectory(Path.Combine(_home, "LunaLink"));

        LunaLinkPaths.ResolveDataDirectory(null, MissingLocalData(), _cwd)
            .Should().Be(Path.Combine(_home, "LunaLink"));
    }

    [Fact]
    public void LegacyDirectory_IsIgnored_WhenLocalApplicationDataAlwaysResolved()
    {
        Directory.CreateDirectory(Path.Combine(_cwd, "LunaLink"));
        Directory.CreateDirectory(_home);

        LunaLinkPaths.ResolveDataDirectory(null, _ => _home, _cwd).Should().Be(Path.Combine(_home, "LunaLink"));
    }

    [Fact]
    public void NoUsableLocation_FallsBackToTemp_NotWorkingDirectory()
    {
        LunaLinkPaths.ResolveDataDirectory(null, _ => "", _cwd)
            .Should().Be(Path.Combine(Path.GetTempPath(), "LunaLink"));
    }
}
