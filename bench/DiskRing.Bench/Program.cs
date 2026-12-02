using System.Globalization;
using DiskRing.Bench;

// dotnet run -c Release --project bench/DiskRing.Bench -- [bench|probe] [--dir <bench dir>] [--reps 3]
//   [--seconds 3] [--write-seconds 2] [--data-gib 32] [--seq-gib 16] [--seq-write-gib 8] [--filter text]

string command = args.Length > 0 && !args[0].StartsWith('-') ? args[0] : "bench";
string dir = Arg("--dir") ?? @"<bench dir>";

switch (command)
{
    case "probe":
        Probe.Run(dir);
        break;
    case "diag":
        Diag.Run(dir);
        break;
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
        Console.Error.WriteLine($"unknown command '{command}' (bench | probe)");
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
