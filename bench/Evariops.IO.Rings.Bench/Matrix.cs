using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// Builds comparison tables (a markdown file) from campaign reports (<c>bench</c>) and integration
/// runs (<c>quick --filter i.</c>) recorded on several runtimes:
/// <c>matrix --campaign a.json,b.json --quick x.json,y.json --out comparison.md</c>.
/// The first runtime in the list is the reference.
/// </summary>
internal static class Matrix
{
    private sealed record Measure(string Runtime, string Group, string Api, string Shape, bool IsRing, double Value, double CpuUs, double P50, double P99)
    {
        public string Key => $"{Api} | {Shape}";
    }

    private sealed record Scenario(string Runtime, string Id, string Label, string Mode, double Iops, double GBps, double CpuUs, double P50, double P99);

    private static readonly string[] s_families =
    [
        "FileStream", "RandomAccess (cached)", "MemoryMappedFile", "RandomAccess + NoBuffering",
        "Evariops.IO.Rings, thread pool (default)", "Evariops.IO.Rings, on the rings",
    ];

    // Integration modes, longest suffix first
    private static readonly (string Suffix, string Title)[] s_modes =
    [
        ("ring.resume", "Evariops.IO.Rings, resume on ring"), ("ring.stream", "RingStream"),
        ("ring.scan1m", "ScanAsync, tuned pool"), ("ring.scan", "ScanAsync"), ("ring.mem", "Evariops.IO.Rings, caller memory"),
        ("ring.tp", "Evariops.IO.Rings, pool continuations"), ("ring.on", "Evariops.IO.Rings, callers on rings"), ("ring", "Evariops.IO.Rings (default)"),
        ("net", ".NET (best)"), ("fs", "FileStream"),
        ("free", "Evariops.IO.Rings, no limit"), ("limit", "Evariops.IO.Rings, QueueLimit 256 per ring"), ("shed", "QueueLimit 256, caller sheds on `Waiting`"),
    ];

    public static int Run(string[] campaignFiles, string[] quickFiles, string output)
    {
        var measures = new List<Measure>();
        var scenarios = new List<Scenario>();
        var runtimes = new List<string>();
        var descriptions = new Dictionary<string, string>();
        JsonElement? environment = null;
        string date = "";

        foreach (string file in campaignFiles)
        {
            using JsonDocument doc = JsonDocument.Parse(File.ReadAllText(file));
            JsonElement env = doc.RootElement.GetProperty("Environment");
            string runtime = env.GetProperty("runtime").GetString()!;
            if (!runtimes.Contains(runtime))
                runtimes.Add(runtime);
            descriptions[runtime] = env.GetProperty("dotnet").GetString()!;
            environment ??= env.Clone();
            date = doc.RootElement.GetProperty("Date").GetDateTime().ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            foreach (JsonElement row in doc.RootElement.GetProperty("Rows").EnumerateArray())
            {
                JsonElement s = row.GetProperty("Sample");
                double ops = s.GetProperty("Ops").GetDouble(), bytes = s.GetProperty("Bytes").GetDouble(), seconds = s.GetProperty("Seconds").GetDouble();
                string group = row.GetProperty("Group").GetString()!;
                bool countsOps = group.StartsWith("Random") || group.StartsWith("WAL");
                var measure = new Measure(runtime, group, row.GetProperty("Api").GetString()!, row.GetProperty("Shape").GetString()!,
                    row.GetProperty("IsRing").GetBoolean(), countsOps ? ops / seconds : bytes / seconds / 1e9,
                    (s.GetProperty("ProcessSeconds").GetDouble() + s.GetProperty("DpcSeconds").GetDouble()) * 1e6 / ops,
                    row.GetProperty("P50Us").GetDouble(), row.GetProperty("P99Us").GetDouble());
                measures.RemoveAll(m => m.Runtime == runtime && m.Group == group && m.Key == measure.Key); // a later file reruns a group
                measures.Add(measure);
            }
        }

        foreach (string file in quickFiles)
        {
            using JsonDocument doc = JsonDocument.Parse(File.ReadAllText(file));
            JsonElement quickEnv = doc.RootElement.GetProperty("Environment");
            string runtime = quickEnv.GetProperty("runtime").GetString()!;
            if (!runtimes.Contains(runtime))
                runtimes.Add(runtime);
            descriptions.TryAdd(runtime, quickEnv.GetProperty("dotnet").GetString()!);
            environment ??= quickEnv.Clone();
            if (date.Length == 0)
                date = doc.RootElement.GetProperty("Date").GetDateTime().ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            foreach (JsonElement c in doc.RootElement.GetProperty("Cases").EnumerateArray())
            {
                string id = c.GetProperty("Id").GetString()!;
                if (!id.StartsWith("i."))
                    continue;
                scenarios.RemoveAll(s => s.Runtime == runtime && s.Id + "." + s.Mode == id);
                (string suffix, _) = s_modes.First(m => id.EndsWith("." + m.Suffix));
                string name = c.GetProperty("Name").GetString()!;
                string label = name;
                int cut = label.LastIndexOf(" · ", StringComparison.Ordinal);
                scenarios.Add(new Scenario(runtime, id[..^(suffix.Length + 1)], cut > 0 ? label[..cut] : label, suffix,
                    c.GetProperty("Iops").GetDouble(), c.GetProperty("GBps").GetDouble(), c.GetProperty("TotalUsPerOp").GetDouble(),
                    c.GetProperty("P50Us").GetDouble(), c.GetProperty("P99Us").GetDouble()));
            }
        }

        if (runtimes.Count == 0)
        {
            Console.Error.WriteLine("matrix: no input");
            return 2;
        }

        string reference = runtimes[0];
        var sb = new StringBuilder();
        sb.AppendLine("# Evariops.IO.Rings compared with every .NET file API");
        sb.AppendLine();
        sb.AppendLine($"Generated by `Evariops.IO.Rings.Bench matrix` from the {(campaignFiles.Length > 0 ? "campaign and integration" : "integration")} runs of {date}. Runtimes: {string.Join(", ", runtimes.Select(r => $"`{r}` ({descriptions.GetValueOrDefault(r, r)})"))}.");
        if (environment is { } linux && Text(linux, "os").StartsWith("Linux", StringComparison.Ordinal))
        {
            sb.AppendLine();
            sb.AppendLine($"- {Text(linux, "cpu")}, {Text(linux, "logicalCpus")} logical processors, {Text(linux, "os")}, io_uring");
            sb.AppendLine($"- Test volume: {Text(linux, "fileSystem")} on {Text(linux, "device")}. Unbuffered = O_DIRECT; the .NET baselines get an O_DIRECT handle too (.NET itself has no way to ask for one).");
            sb.AppendLine("- Every block read verified, mean of the repetitions. CPU per operation = benchmark process CPU time (every thread, kernel time on their behalf included) + the irq and softirq time of the machine.");
        }
        else if (environment is { } e)
        {
            sb.AppendLine();
            sb.AppendLine($"- {Text(e, "cpu")}, {Text(e, "physicalCores")} cores / {Text(e, "logicalCpus")} threads, Windows {Text(e, "os")}, power scheme: {Text(e, "powerScheme")}");
            sb.AppendLine($"- Test volume: {Text(e, "fileSystem")}, BitLocker {Text(e, "bitlocker")}, HVCI {Text(e, "hvci")}, BypassIO: {Text(e, "bypassIo")}. An EDR inspects every write.");
            sb.AppendLine("- Cold cache for every run, every block read verified, writes include a durable flush, median of 3 runs. CPU per operation = benchmark process (exact cycle count) + DPC and interrupt time of the machine.");
            sb.AppendLine("- `net11-rtasync`: .NET 11 with the library and the benchmark compiled with runtime async (`runtime-async=on`).");
        }

        // Sections 1, 2 and 4 need campaign reports; integration runs alone give section 3.
        bool campaign = measures.Count > 0;
        int section = 0;

        // ---- 1. Summary on the reference runtime
        var groups = measures.Select(m => m.Group).Distinct().ToList();
        var rows = groups.SelectMany(SplitGroup).ToList();
        if (campaign)
        {
            sb.AppendLine();
            sb.AppendLine($"## {++section}. Summary ({reference})");
            sb.AppendLine();
            sb.AppendLine("Best shape of each API family per scenario: throughput, then CPU per operation in µs. `Evariops.IO.Rings, thread pool (default)` is the library called from ordinary thread-pool code with the default pool; `on the rings` is code started with `RingPool.Run`/`ForEachRing` on a tuned pool.");
            sb.AppendLine();
            sb.AppendLine($"| Scenario | {string.Join(" | ", s_families)} | Evariops.IO.Rings vs best .NET |");
            sb.AppendLine($"|---|{string.Concat(s_families.Select(_ => "---:|"))}---:|");
            foreach ((string title, string group, Func<Measure, bool> filter) in rows)
            {
                var best = s_families.Select(f => Best(measures, reference, group, f, filter)).ToArray();
                double bestNet = best.Take(4).Where(b => b is not null).Select(b => b!.Value).DefaultIfEmpty(double.NaN).Max();
                double bestRing = best.Skip(4).Where(b => b is not null).Select(b => b!.Value).DefaultIfEmpty(double.NaN).Max();
                sb.AppendLine($"| {title} | {string.Join(" | ", best.Select(b => Cell(b, group, bold: b is not null && b.Value >= Math.Max(bestNet, bestRing) * 0.999)))} | {Ratio(bestRing, bestNet)} |");
            }
        }

        // ---- 2. Runtimes side by side
        if (campaign && runtimes.Count > 1)
        {
            sb.AppendLine();
            sb.AppendLine($"## {++section}. {string.Join(" vs ", runtimes)}");
            sb.AppendLine();
            sb.AppendLine($"Same shape on every runtime (the best one on {reference}). Throughput, CPU per operation in µs, and the change against {reference}.");
            sb.AppendLine();
            sb.AppendLine($"| Scenario | API | Shape | {string.Join(" | ", runtimes)} |");
            sb.AppendLine($"|---|---|---|{string.Concat(runtimes.Select(_ => "---:|"))}");
            foreach ((string title, string group, Func<Measure, bool> filter) in rows)
            {
                foreach (string family in s_families)
                {
                    if (Best(measures, reference, group, family, filter) is not { } best)
                        continue;
                    var cells = runtimes.Select(r => measures.FirstOrDefault(m => m.Runtime == r && m.Group == group && m.Key == best.Key)).ToArray();
                    sb.AppendLine($"| {title} | {best.Api} | {best.Shape} | {string.Join(" | ", cells.Select((c, i) => Cell(c, group, false) + (i > 0 && c is not null ? $" ({Change(c.Value, best.Value)})" : "")))} |");
                }
            }
        }

        // ---- 3. Integration scenarios
        if (scenarios.Count > 0)
        {
            sb.AppendLine();
            sb.AppendLine($"## {++section}. Consuming the library: integration scenarios");
            sb.AppendLine();
            sb.AppendLine("The same consumer code against the best .NET API (`RandomAccess` on a NoBuffering handle, or `FileStream` for sequential reads) and against Evariops.IO.Rings with the default pool and every option at its default: from 1 to 100,000 concurrent callers on the thread pool, with CPU work on each block, next to a starved or busy thread pool, writers, one sequential reader, and requests arriving faster than they can be served. Operations per second (GB/s for sequential reads), CPU per operation, p50 latency.");
            foreach (string runtime in runtimes)
            {
                var mine = scenarios.Where(s => s.Runtime == runtime).ToList();
                if (mine.Count == 0)
                    continue;
                sb.AppendLine();
                sb.AppendLine($"### {runtime}");
                foreach ((string title, string[] families) in s_tables)
                {
                    var tableRows = mine.Where(s => families.Contains(s.Id.Split('.')[1])).ToList();
                    if (tableRows.Count == 0)
                        continue;
                    var modes = s_modes.Select(m => m.Suffix).Where(m => tableRows.Any(s => s.Mode == m)).OrderBy(m => Array.FindIndex(s_modeOrder, o => o == m)).ToList();
                    sb.AppendLine();
                    sb.AppendLine($"{title}:");
                    sb.AppendLine();
                    sb.AppendLine($"| Scenario | {string.Join(" | ", modes.Select(m => s_modes.First(x => x.Suffix == m).Title))} |");
                    sb.AppendLine($"|---|{string.Concat(modes.Select(_ => "---:|"))}");
                    foreach (var scenario in tableRows.GroupBy(s => s.Id))
                    {
                        double top = scenario.Max(s => s.Id.StartsWith("i.scan") ? s.GBps : s.Iops);
                        sb.AppendLine($"| {scenario.First().Label} | {string.Join(" | ", modes.Select(m => ScenarioCell(scenario.FirstOrDefault(s => s.Mode == m), top)))} |");
                    }
                }
            }
        }

        // ---- 4. Everything
        if (campaign)
        {
            sb.AppendLine();
            sb.AppendLine($"## {++section}. Every measurement");
        }

        foreach (string group in groups)
        {
            sb.AppendLine();
            sb.AppendLine($"### {group}");
            sb.AppendLine();
            sb.AppendLine($"| API | Shape | {string.Join(" | ", runtimes.Select(r => $"{r}: {Unit(group)} · µs/op"))} | p50 / p99 µs ({reference}) |");
            sb.AppendLine($"|---|---|{string.Concat(runtimes.Select(_ => "---:|"))}---:|");
            foreach (var shape in measures.Where(m => m.Group == group).GroupBy(m => m.Key).OrderByDescending(g => g.FirstOrDefault(m => m.Runtime == reference)?.Value ?? 0))
            {
                Measure first = shape.First();
                Measure? onReference = shape.FirstOrDefault(m => m.Runtime == reference);
                string latency = onReference is { P50: > 0 } ? $"{onReference.P50:F0} / {onReference.P99:F0}" : "";
                sb.AppendLine($"| {(first.IsRing ? $"**{first.Api}**" : first.Api)} | {first.Shape} | {string.Join(" | ", runtimes.Select(r => Cell(shape.FirstOrDefault(m => m.Runtime == r), group, false)))} | {latency} |");
            }
        }

        Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(output))!);
        File.WriteAllText(output, sb.ToString());
        Console.WriteLine($"wrote {output}: {measures.Count} measurements, {scenarios.Count} integration results, runtimes {string.Join(", ", runtimes)}");
        return 0;
    }

    private static readonly string[] s_modeOrder = ["fs", "net", "ring", "ring.mem", "ring.stream", "ring.scan", "ring.scan1m", "ring.tp", "ring.resume", "ring.on", "free", "limit", "shed"];

    // One table per kind of consumer: only the modes that exist for it
    private static readonly (string Title, string[] Families)[] s_tables =
    [
        ("Callers reading 4 KiB blocks", ["load", "work", "starved", "busy", "over"]),
        ("Callers writing 4 KiB blocks", ["write"]),
        ("One sequential reader", ["scan"]),
        ("Requests arriving faster than they are served (open loop, pool of 4 rings): served per second, p50 and p99 latency", ["flood"]),
    ];

    /// <summary>The WAL group holds two scenarios: one writer (latency-bound) and sixteen (throughput).</summary>
    private static IEnumerable<(string Title, string Group, Func<Measure, bool> Filter)> SplitGroup(string group)
    {
        if (!group.StartsWith("WAL"))
        {
            yield return (group.Replace(" (+ durable flush)", ""), group, _ => true);
            yield break;
        }

        yield return ("Durable 4 KiB commits, 1 writer", group, m => m.Shape.Contains("1 writer"));
        yield return ("Durable 4 KiB commits, 16 writers", group, m => m.Shape.Contains("16 writers"));
    }

    private static string Family(Measure m) =>
        m.IsRing ? (m.Shape.Contains("thread pool") ? "Evariops.IO.Rings, thread pool (default)" : "Evariops.IO.Rings, on the rings")
        : m.Api.StartsWith("FileStream") ? "FileStream"
        : m.Api.StartsWith("MemoryMappedFile") ? "MemoryMappedFile"
        : m.Api.Contains("NoBuffering") ? "RandomAccess + NoBuffering"
        : "RandomAccess (cached)";

    private static Measure? Best(List<Measure> measures, string runtime, string group, string family, Func<Measure, bool> filter) =>
        measures.Where(m => m.Runtime == runtime && m.Group == group && Family(m) == family && filter(m) && !m.Shape.Contains("spin")).MaxBy(m => m.Value); // spinning is a trade, not a default

    private static string Unit(string group) => group.StartsWith("WAL") ? "commits/s" : group.StartsWith("Random") ? "IOPS" : "GB/s";

    private static string Cell(Measure? m, string group, bool bold)
    {
        if (m is null)
            return "";
        string value = Unit(group) == "GB/s" ? $"{m.Value.ToString("F2", CultureInfo.InvariantCulture)} GB/s" : Count(m.Value);
        return $"{(bold ? $"**{value}**" : value)} · {m.CpuUs.ToString(m.CpuUs < 100 ? "F1" : "F0", CultureInfo.InvariantCulture)}";
    }

    private static string ScenarioCell(Scenario? s, double top)
    {
        if (s is null)
            return "";
        if (s.Id.StartsWith("i.flood"))
            return $"{(s.Iops >= top * 0.999 ? $"**{Count(s.Iops)}**" : Count(s.Iops))} · p50 {Latency(s.P50)} · p99 {Latency(s.P99)}"; // CPU would count the arrival generators
        bool scan = s.Id.StartsWith("i.scan");
        double value = scan ? s.GBps : s.Iops;
        string text = scan ? $"{s.GBps.ToString("F2", CultureInfo.InvariantCulture)} GB/s" : Count(s.Iops);
        if (value >= top * 0.999)
            text = $"**{text}**";
        string cpu = scan ? "" : $" · {s.CpuUs.ToString(s.CpuUs < 100 ? "F1" : "F0", CultureInfo.InvariantCulture)} µs";
        string latency = s.P50 > 0 ? $" · p50 {Latency(s.P50)}" : "";
        return text + cpu + latency;
    }

    private static string Latency(double microseconds) => microseconds switch
    {
        >= 1_000_000 => $"{(microseconds / 1e6).ToString("F1", CultureInfo.InvariantCulture)} s",
        >= 10_000 => $"{(microseconds / 1e3).ToString("F0", CultureInfo.InvariantCulture)} ms",
        >= 1000 => $"{(microseconds / 1e3).ToString("F1", CultureInfo.InvariantCulture)} ms",
        _ => $"{microseconds.ToString("F0", CultureInfo.InvariantCulture)} µs",
    };

    private static string Count(double value) => value switch
    {
        >= 999_500 => $"{(value / 1e6).ToString("F2", CultureInfo.InvariantCulture)}M",
        >= 10_000 => $"{(value / 1e3).ToString("F0", CultureInfo.InvariantCulture)}K",
        >= 1000 => $"{(value / 1e3).ToString("F1", CultureInfo.InvariantCulture)}K",
        _ => value.ToString("F0", CultureInfo.InvariantCulture),
    };

    private static string Ratio(double ring, double net) =>
        double.IsNaN(ring) || double.IsNaN(net) ? "" : $"{(ring / net).ToString("F2", CultureInfo.InvariantCulture)}x";

    private static string Change(double value, double reference) =>
        $"{(value / reference - 1).ToString("+0%;-0%;0%", CultureInfo.InvariantCulture)}";

    private static string Text(JsonElement e, string name) => e.TryGetProperty(name, out JsonElement v) ? v.GetString() ?? "" : "";
}
