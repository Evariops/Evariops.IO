using System.Globalization;
using DiskRing.Bench;

// dotnet run -c Release --project bench/DiskRing.Bench -- <command> [options]
//   quick    [--reps 5] [--seconds 2] [--filter id-prefix] [--out file.json]   inner loop: cost per operation
//   cases                                                                       list the quick case ids
//   matrix   --campaign a.json,b.json --quick x.json,y.json --out file.md        the complete comparison, runtimes side by side
//   compare  a.json b.json                                                      significant differences only
//   ab       dirA dirB [--out ab.md]                                            A/B of two builds, every JSON of each side pooled (tools/ab.ps1)
//   bench    [--reps 3] [--seconds 3] [--write-seconds 2] [--filter text]       full campaign vs every .NET API
//   probe | diag                                                                platform assumptions, NTFS trap
// common: --dir <bench dir> (Linux: /mnt/diskring/bench)
// quick file sizes: --data-gib 32 --write-gib 16 --stream-gib 8 (smaller on a RAM disk)

string command = args.Length > 0 && !args[0].StartsWith('-') ? args[0] : "bench";
string dir = Arg("--dir") ?? (OperatingSystem.IsWindows() ? @"<bench dir>" : "/mnt/diskring/bench");
Sizes.DataGiB = (int)Num("--data-gib", Sizes.DataGiB);
Sizes.WriteGiB = (int)Num("--write-gib", Sizes.WriteGiB);
Sizes.StreamGiB = (int)Num("--stream-gib", Sizes.StreamGiB);

switch (command)
{
    case "probe":
        Probe.Run(dir);
        break;
    case "diag":
        Diag.Run(dir);
        break;
    case "quick":
        return Quick.Run(dir, (int)Num("--reps", 5), Num("--seconds", 2), Arg("--filter"), Arg("--out"));
    case "cases":
        Quick.ListCases();
        break;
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
            dir,
            readSeconds: Num("--seconds", 3),
            writeSeconds: Num("--write-seconds", 2),
            reps: (int)Num("--reps", 3),
            filter: Arg("--filter"),
            dataGiB: (int)Num("--data-gib", 32),
            seqReadGiB: (int)Num("--seq-gib", 16),
            seqWriteGiB: (int)Num("--seq-write-gib", 8)).Run();
        break;
    default:
        Console.Error.WriteLine($"unknown command '{command}' (quick | cases | compare | matrix | bench | probe | diag)");
        return 1;
}

return 0;

string? Arg(string name)
{
    int i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : null;
}

double Num(string name, double fallback) =>
    Arg(name) is { } s ? double.Parse(s, CultureInfo.InvariantCulture) : fallback;
