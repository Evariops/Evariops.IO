using System.Diagnostics;

namespace Evariops.IO.Rings;

// The regulation of the service rings: how many are active, which one hands a flow over (the decisions: Engine/Regulation.cs)
public sealed partial class RingPool
{
    private readonly RegulationSettings _regulationSettings;
    private readonly long _regulationPeriod;
    private long _nextRegulation;
    internal long ActiveRingChanges;
    internal long Regulations;          // regulations published
    internal long ContendedRegulations; // ... that found the processors contended
    internal long FlowMoves;            // flows of saturated rings sent to another ring (Regulation.Spread)
    internal long CpuBusyRegulations;   // regulations in which a ring's CPU time raised its busy share (Regulate)

    /// <summary>Benchmark: told of each regulation published (the trace of the regulation), or null.</summary>
    internal IRegulationTrace? RegulationTrace;

    // The state of the regulation, without a lock and without allocating. The published state is never written. A
    // ring that regulates computes the next state into a snapshot of its own, publishes it by CAS, and takes the one
    // it replaced as its own snapshot for next time. Before writing into its snapshot a ring marks it (Seq = -1): a
    // ring still computing from that state (it read it before the swap, then was preempted) sees the mark and drops
    // its work. No ring ever waits for another one.
    private RegulationState _regulation;
    private readonly RegulationState[] _regulationSnapshots; // one per ring, owned by that ring

    private sealed class RegulationState(int rings)
    {
        public long Seq;
        public long Time;
        public readonly long[] Idle = new long[rings];
        public readonly long[] Shed = new long[rings];
        public readonly long[] Completions = new long[rings];
        public readonly long[] Cpu = new long[rings];  // Linux: nanoseconds of CPU time of each ring thread
        public readonly long[] Switches = new long[rings];
        public readonly long[] Waited = Unknown(rings); // Linux: nanoseconds each ring thread has waited for a processor (-1: unknown)
        public readonly long[] Slices = Unknown(rings); // Linux: the times each ring thread got a processor (-1: unknown)
        public RegulationMemory Memory;                 // the moving averages, and how long contention lasts (Regulation.Decide)

        private static long[] Unknown(int rings)
        {
            long[] values = new long[rings];
            Array.Fill(values, -1);
            return values;
        }
    }

    /// <summary>Ring thread <paramref name="ring"/>, often: adjusts the number of active rings once per period.</summary>
    internal bool MaybeRegulate(long now, int ring)
    {
        if (!_adaptiveRings || now < Volatile.Read(ref _nextRegulation))
            return false;
        RegulationState previous = Volatile.Read(ref _regulation);
        long seq = Volatile.Read(ref previous.Seq);
        if (seq < 0 || now - previous.Time < _regulationPeriod)
            return false;
        Regulate(previous, seq, now, ring);
        return true;
    }

    /// <summary>
    /// The active rings follow the load, and a saturated ring hands a flow to an idle one (<see cref="Regulation"/>,
    /// where the decisions are). This reads what the rings did since the last regulation (each ring's busy share, on
    /// Linux from its thread's CPU time too, which counts what the kernel does for it; the operations in flight
    /// and waiting; the continuations handed over; the time the ring threads waited for a processor), and publishes the
    /// result.
    /// </summary>
    private void Regulate(RegulationState previous, long seq, long now, int ring)
    {
        long window = now - previous.Time;
        if (window <= 0)
            return;
        RegulationState state = _regulationSnapshots[ring];
        Interlocked.Exchange(ref state.Seq, -1); // a ring still computing from it (it was published) drops its work
        state.Time = now;
        int active = Volatile.Read(ref _active);
        double busy = 0;
        bool cpuRaised = false;
        long load = 0, shed = 0, completions = 0, waited = 0, slices = 0;
        bool fromCpu = OperatingSystem.IsLinux(); // io_uring submits and completes in the call that sleeps: by the waits alone, two rings at their ceiling seemed half idle
        double nanosecondsPerTick = 1e9 / Stopwatch.Frequency;
        Span<double> shares = stackalloc double[RingPoolOptions.MaxRings];
        Span<long> switches = stackalloc long[RingPoolOptions.MaxRings];
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            long idle = r.IdleTicksAt(now);
            long waitedNow = r.SampledWait(out long slicesNow);
            // Read from here: one system call per ring and period. The time spent looking for work is no work
            long cpu = fromCpu && !r.OnThreads ? (long)r.CycleTime - (long)(Volatile.Read(ref r.LookedTicks) * nanosecondsPerTick) : 0;
            long inlineSwitches = Volatile.Read(ref r.InlineSwitches);
            if (i < active)
            {
                double share = Regulation.BusyShare(idle - previous.Idle[i],
                    cpu != 0 && previous.Cpu[i] != 0 ? cpu - previous.Cpu[i] : -1, window, nanosecondsPerTick);
                cpuRaised |= share > Regulation.BusyShare(idle - previous.Idle[i], -1, window, nanosecondsPerTick);
                busy += share;
                if (waitedNow >= 0 && previous.Waited[i] >= 0 && slicesNow >= 0 && previous.Slices[i] >= 0)
                {
                    waited += Math.Max(0, waitedNow - previous.Waited[i]);
                    slices += Math.Max(0, slicesNow - previous.Slices[i]);
                }

                shares[i] = share;
                switches[i] = inlineSwitches - previous.Switches[i];
            }

            state.Switches[i] = inlineSwitches;
            state.Idle[i] = idle;
            state.Waited[i] = waitedNow;
            state.Slices[i] = slicesNow;
            state.Cpu[i] = cpu;
            load += r.InFlight + r.Waiting;
            long s = Volatile.Read(ref r.Shed), c = Volatile.Read(ref r.Completions);
            shed += s - previous.Shed[i];
            completions += c - previous.Completions[i];
            state.Shed[i] = s;
            state.Completions[i] = c;
        }

        var sample = new RegulationSample
        {
            Now = now,
            Active = active,
            Shares = shares[..active],
            BusyNanoseconds = busy * window * nanosecondsPerTick,
            Load = load,
            Completions = completions,
            Shed = shed,
            Waited = waited,
            Slices = slices,
            Switches = switches[..active],
            Held = Volatile.Read(ref _heldServiceRings),
        };
        RegulationSettings settings = _regulationSettings;
        int next = Regulation.Decide(settings, sample, previous.Memory, out state.Memory, out bool contended);
        RegulationMemory memory = state.Memory;

        // Dropped if the previous state was rewritten while we read it (its new owner marked it), or if another ring
        // published first. Otherwise published, and the previous state is this ring's snapshot from now on.
        Interlocked.MemoryBarrier();
        if (Volatile.Read(ref previous.Seq) != seq)
            return;
        Volatile.Write(ref state.Seq, seq + 1);
        if (Interlocked.CompareExchange(ref _regulation, state, previous) != previous)
            return;
        _regulationSnapshots[ring] = previous;
        Volatile.Write(ref _contended, contended ? 1 : 0);
        Volatile.Write(ref _nextRegulation, now + _regulationPeriod);
        if (next > active)
            next = WithThreads(active, next);
        if (next != active)
        {
            Volatile.Write(ref _active, next);
            Interlocked.Increment(ref ActiveRingChanges);
        }

        Interlocked.Increment(ref Regulations);
        if (contended)
            Interlocked.Increment(ref ContendedRegulations);
        if (cpuRaised)
            Interlocked.Increment(ref CpuBusyRegulations);
        Span<int> spreadTo = stackalloc int[RingPoolOptions.MaxRings];
        MoveFlows(settings, sample, contended, spreadTo);
        RegulationTrace?.Regulated(sample, memory, next, contended, spreadTo[..active]);
    }

    /// <summary>Tells each saturated ring which one it hands a flow to until the next regulation (<see cref="Regulation.Spread"/>).</summary>
    private void MoveFlows(RegulationSettings settings, in RegulationSample sample, bool contended, Span<int> spreadTo)
    {
        int moves = Regulation.Spread(settings, sample, contended, spreadTo);
        if (moves > 0)
            Interlocked.Add(ref FlowMoves, moves);
        for (int i = 0; i < _rings.Length; i++)
        {
            RingThread r = _rings[i];
            int to = i < sample.Active ? spreadTo[i] : -1;
            if (to >= 0)
            {
                r.SpreadTo = to;
                r.SpreadEpoch++;
            }
            else if (r.SpreadTo >= 0)
            {
                r.SpreadTo = -1;
            }
        }
    }
}
