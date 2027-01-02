using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace Evariops.IO.Rings.Bench;

/// <summary>
/// EVARIOPS_IO_RINGS_BENCH_TRACE=directory: each regulation of the adaptive rings, written as one JSON line to
/// &lt;directory&gt;/&lt;case&gt;.regulation.jsonl (appended: one block per run of the case, after a "pool" line). A
/// line holds the period's sample (each active ring's busy share and flow switches, the load, the completions and those
/// handed over, the time the ring threads waited for a processor and the slices they got, their busy time), the
/// moving averages after it, and the decisions: the active rings for the next period, contention, the ring each
/// active ring hands a flow to. With the raw inputs, a trace replays offline against other thresholds.
/// "measure" and "end" lines mark the measured window.
/// </summary>
internal sealed class RegulationTraceWriter : IRegulationTrace, IDisposable
{
    private static readonly string? s_directory = Environment.GetEnvironmentVariable("EVARIOPS_IO_RINGS_BENCH_TRACE") is { Length: > 0 } dir ? dir : null;

    private readonly StreamWriter _out;
    private readonly long _start = Stopwatch.GetTimestamp();
    private readonly StringBuilder _line = new(512);
    private readonly Lock _lock = new();
    private readonly List<RingPool> _pools = [];
    private bool _closed;

    private RegulationTraceWriter(StreamWriter output) => _out = output;

    /// <summary>A writer for the runs of case <paramref name="caseId"/>, or null when no trace is asked for.</summary>
    public static RegulationTraceWriter? Open(string caseId, string label)
    {
        if (s_directory is null)
            return null;
        Directory.CreateDirectory(s_directory);
        string name = string.Concat(caseId.Select(c => char.IsLetterOrDigit(c) || c is '.' or '-' or '_' ? c : '_'));
        var output = new StreamWriter(Path.Combine(s_directory, name + ".regulation.jsonl"), append: true, new UTF8Encoding(false), 1 << 16);
        var writer = new RegulationTraceWriter(output);
        writer.Write($$"""{"mark":"run","case":{{JsonSerializer.Serialize(caseId)}},"label":{{JsonSerializer.Serialize(label)}},"frequency":{{Stopwatch.Frequency}}}""");
        return writer;
    }

    /// <summary>Attaches a pool of the case: its regulations are written from now on.</summary>
    public void Attach(RingPool pool)
    {
        Write($$"""{"t":{{Elapsed(Stopwatch.GetTimestamp())}},"mark":"pool","rings":{{pool.RingCount}},"settings":{{JsonSerializer.Serialize(RegulationSettings.From(pool.Options))}}}""");
        lock (_lock)
            _pools.Add(pool);
        pool.RegulationTrace = this;
    }

    /// <summary>A mark at this time ("measure", "end").</summary>
    public void Mark(string what) => Write($$"""{"t":{{Elapsed(Stopwatch.GetTimestamp())}},"mark":"{{what}}"}""");

    public void Regulated(in RegulationSample sample, in RegulationMemory memory, int next, bool contended, ReadOnlySpan<int> spread)
    {
        lock (_lock)
        {
            if (_closed)
                return; // a pool of the case that outlived it
            StringBuilder b = _line.Clear();
            b.Append(CultureInfo.InvariantCulture, $"{{\"t\":{Elapsed(sample.Now)},\"active\":{sample.Active},\"next\":{next},\"contended\":{(contended ? "true" : "false")}");
            b.Append(CultureInfo.InvariantCulture, $",\"load\":{sample.Load},\"completions\":{sample.Completions},\"shed\":{sample.Shed}");
            b.Append(CultureInfo.InvariantCulture, $",\"waited\":{sample.Waited},\"slices\":{sample.Slices},\"busyNs\":{sample.BusyNanoseconds:F0},\"held\":{sample.Held}");
            b.Append(CultureInfo.InvariantCulture, $",\"loadAvg\":{memory.Load:G6},\"waitShareAvg\":{memory.WaitShare:G6},\"sliceWaitAvg\":{memory.SliceWait:G6}");
            b.Append(",\"shares\":[");
            for (int i = 0; i < sample.Shares.Length; i++)
                b.Append(CultureInfo.InvariantCulture, $"{(i > 0 ? "," : "")}{sample.Shares[i]:F4}");
            b.Append("],\"loads\":[");
            for (int i = 0; i < sample.Loads.Length; i++)
                b.Append(CultureInfo.InvariantCulture, $"{(i > 0 ? "," : "")}{sample.Loads[i]}");
            b.Append("],\"switches\":[");
            for (int i = 0; i < sample.Switches.Length; i++)
                b.Append(CultureInfo.InvariantCulture, $"{(i > 0 ? "," : "")}{sample.Switches[i]}");
            b.Append(']');
            bool moves = false;
            foreach (int operations in spread)
                moves |= operations > 0;
            if (moves)
            {
                b.Append(",\"spread\":[");
                for (int i = 0; i < spread.Length; i++)
                    b.Append(CultureInfo.InvariantCulture, $"{(i > 0 ? "," : "")}{spread[i]}");
                b.Append(']');
            }

            b.Append('}');
            _out.WriteLine(b);
        }
    }

    /// <summary>Detaches the case's pools and closes the file.</summary>
    public void Dispose()
    {
        lock (_lock)
        {
            if (_closed)
                return;
            _closed = true;
            foreach (RingPool pool in _pools)
                pool.RegulationTrace = null;
            _out.Dispose();
        }
    }

    private string Elapsed(long timestamp) => ((timestamp - _start) * 1000.0 / Stopwatch.Frequency).ToString("F3", CultureInfo.InvariantCulture);

    private void Write(string line)
    {
        lock (_lock)
        {
            if (!_closed)
                _out.WriteLine(line);
        }
    }
}
