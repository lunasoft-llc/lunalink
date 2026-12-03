using System.Diagnostics;
using System.Text.Json;

namespace LunaLink.Conformance;

internal enum Outcome { Pass, Fail, Skip }

internal sealed record CheckResult(string Id, string Section, string Title, Outcome Outcome, string Detail, long Ms);

/// <summary>Collects check results and prints the pass/fail report.</summary>
internal sealed class Report(string mode, string target)
{
    private readonly List<CheckResult> _results = [];

    public IReadOnlyList<CheckResult> Results => _results;
    public bool Passed => _results.All(r => r.Outcome != Outcome.Fail);

    public async Task RunAsync(string id, string section, string title, Func<Task<(Outcome, string)>> check)
    {
        var sw = Stopwatch.StartNew();
        Outcome outcome;
        string detail;
        try
        {
            (outcome, detail) = await check();
        }
        catch (Exception ex)
        {
            outcome = Outcome.Fail;
            detail = $"{ex.GetType().Name}: {ex.Message}";
        }
        var result = new CheckResult(id, section, title, outcome, detail, sw.ElapsedMilliseconds);
        _results.Add(result);
        var tag = outcome switch { Outcome.Pass => "PASS", Outcome.Fail => "FAIL", _ => "SKIP" };
        Console.WriteLine($"[{tag}] {id,-28} §{section,-6} {title}{(string.IsNullOrEmpty(detail) ? "" : $" ({detail})")}");
    }

    public static (Outcome, string) Pass(string detail = "") => (Outcome.Pass, detail);
    public static (Outcome, string) Fail(string detail) => (Outcome.Fail, detail);
    public static (Outcome, string) Skip(string detail) => (Outcome.Skip, detail);
    public static (Outcome, string) Check(bool ok, string failDetail, string passDetail = "") => ok ? Pass(passDetail) : Fail(failDetail);

    public void PrintSummary()
    {
        var pass = _results.Count(r => r.Outcome == Outcome.Pass);
        var fail = _results.Count(r => r.Outcome == Outcome.Fail);
        var skip = _results.Count(r => r.Outcome == Outcome.Skip);
        Console.WriteLine();
        Console.WriteLine($"LunaLink conformance ({mode} mode, target {target}): {pass} passed, {fail} failed, {skip} skipped.");
        Console.WriteLine(Passed ? "RESULT: CONFORMANT" : "RESULT: NOT CONFORMANT");
    }

    public async Task WriteJsonAsync(string path)
    {
        var doc = new
        {
            tool = "lunalink-conformance",
            protocolRevision = "2.0",
            mode,
            target,
            time = DateTimeOffset.UtcNow,
            passed = Passed,
            results = _results.Select(r => new { r.Id, r.Section, r.Title, outcome = r.Outcome.ToString().ToLowerInvariant(), r.Detail, r.Ms })
        };
        await File.WriteAllTextAsync(path, JsonSerializer.Serialize(doc, new JsonSerializerOptions { WriteIndented = true }));
    }
}
