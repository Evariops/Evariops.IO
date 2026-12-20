using System.Globalization;
using Evariops.IO.Rings.Bench;

// dotnet run -c Release --project bench/Evariops.IO.Rings.Bench -- <command> [options]
//   quick    --dir D [--reps 5] [--seconds 2] [--filter prefixes] [--out file.json]   CPU and throughput per case (docs/rings/benchmarks.md)
//   cases                                                                         list the quick case ids
//   bench    --dir D [--reps 3] [--seconds 3] [--write-seconds 2] [--filter text]    campaign against every .NET file API
//   matrix   --campaign a.json,b.json --quick x.json,y.json --out file.md          the comparison tables, runtimes side by side
//   compare  a.json b.json                                                        significant differences only
//   ab       dirA dirB [--out ab.md]                                              A/B of two builds, every JSON of each side pooled (tools/ab.ps1)
//   diag     --dir D                                                              the NTFS cached/uncached trap
//   idle     --dir D [--seconds 60]                                               what a pool costs while it does nothing
//   soak     --dir D [--seconds 180] [--seed N]                                   endurance: every read verified, race windows open, invariants at the end
// --dir (or EVARIOPS_IO_RINGS_BENCH_DIR): where the test files go, on the drive to measure. quick creates 56 GiB of them, bench
// about 100 GiB (the two share some). quick --small makes its files 8 times smaller: a first look, where the device's
// caches matter more. quick file sizes one by one: --data-gib 32 --write-gib 16 --stream-gib 8.

string command = args.Length > 0 && !args[0].StartsWith('-') ? args[0] : "quick";
bool small = args.Contains("--small");
int scale = small ? 8 : 1;
Sizes.DataGiB = (int)Num("--data-gib", Sizes.DataGiB / scale);
Sizes.WriteGiB = (int)Num("--write-gib", Sizes.WriteGiB / scale);
Sizes.StreamGiB = (int)Num("--stream-gib", Sizes.StreamGiB / scale);

switch (command)
{
    case "diag":
        Diag.Run(Dir());
        break;
    case "quick":
        return Quick.Run(Dir(), (int)Num("--reps", 5), Num("--seconds", 2), Arg("--filter"), Arg("--out"));
    case "cases":
        Quick.ListCases();
        break;
    case "idle":
        return Quick.Idle(Dir(), Num("--seconds", 60));
    case "soak":
        return await Soak.RunAsync(Dir(), Num("--seconds", 180), Arg("--seed") is { } seed ? int.Parse(seed, CultureInfo.InvariantCulture) : null);
    case "matrix":
        return Matrix.Run((Arg("--campaign") ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries),
            (Arg("--quick") ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries), Arg("--out") ?? "comparison.md");
    case "compare":
        Quick.Compare(args[1], args[2]);
        break;
    case "ab":
        return Quick.Ab(args[1], args[2], Arg("--out"));
    case "bench":
        new Suite(
            Dir(),
            readSeconds: Num("--seconds", 3),
            writeSeconds: Num("--write-seconds", 2),
            reps: (int)Num("--reps", 3),
            filter: Arg("--filter"),
            dataGiB: (int)Num("--data-gib", 32),
            seqReadGiB: (int)Num("--seq-gib", 16),
            seqWriteGiB: (int)Num("--seq-write-gib", 8)).Run();
        break;
    default:
        Console.Error.WriteLine($"unknown command '{command}' (quick | cases | bench | matrix | compare | ab | diag)");
        return 1;
}

return 0;

string Dir()
{
    string? dir = Arg("--dir") ?? Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_DIR");
    if (string.IsNullOrEmpty(dir))
    {
        Console.Error.WriteLine($"{command}: --dir <folder> is required (or EVARIOPS_IO_RINGS_BENCH_DIR): the test files go there (quick: 56 GiB, 7 GiB with --small; bench: about 100 GiB).");
        Environment.Exit(1);
    }

    return dir;
}

string? Arg(string name)
{
    int i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
}

double Num(string name, double fallback) =>
    Arg(name) is { } s ? double.Parse(s, CultureInfo.InvariantCulture) : fallback;
