using System.Diagnostics;

namespace Evariops.IO.Rings;

// The memory of the scans, kept from one to the next
public sealed partial class RingPool
{
    // Windows are kept for the next scans: their pages are already faulted in, and allocating and faulting in a window
    // costs a short scan more than its reads. Each slot is taken and filled by an atomic exchange; a scan rents and returns
    // its window on its ring, and each ring looks at its own slot first. All those that have just served are kept, never
    // more than were in use at once: sixteen fast scans at a time paid 8 % more CPU when the windows beyond the first two
    // (20 MiB each) went back to the system after each scan. What stays for good is bounded in bytes: a window that has
    // not served for a second is freed as long as the cache holds more (TrimScanWindows).
    private const long ScanCacheBytes = 40L << 20;
    private static readonly long s_keptTicks = Stopwatch.Frequency;
    private readonly ScanWindow?[] _scanWindows;
    private long _scanCacheBytes;

    /// <summary>Where a ring looks first: code rings come after the service rings, and there may be more rings than slots.</summary>
    private int ScanSlotHint => RingThread.Current is { } ring && ring.Pool == this ? ring.Index % _scanWindows.Length : 0;

    internal ScanWindow RentScanWindow(int chunks)
    {
        ScanWindow?[] slots = _scanWindows;
        int start = ScanSlotHint;
        for (int k = 0; k < slots.Length; k++)
        {
            int i = (start + k) % slots.Length;
            if (Volatile.Read(ref slots[i]) is not { } cached || cached.Count < chunks) // too small: it stays for the others
                continue;
            if (Interlocked.CompareExchange(ref slots[i], null, cached) != cached)
                continue;
            Interlocked.Add(ref _scanCacheBytes, -cached.Bytes);
            return cached;
        }

        return new ScanWindow(chunks, this);
    }

    internal void ReturnScanWindow(ScanWindow window)
    {
        if (Volatile.Read(ref _disposed) == 0)
        {
            window.KeptSince = Stopwatch.GetTimestamp();
            Keep(window);
            return;
        }

        window.Free();
    }

    private void Keep(ScanWindow window)
    {
        long bytes = window.Bytes;
        Interlocked.Add(ref _scanCacheBytes, bytes);
        ScanWindow?[] slots = _scanWindows;
        int start = ScanSlotHint;
        for (int k = 0; k < slots.Length; k++)
        {
            int i = (start + k) % slots.Length;
            if (Volatile.Read(ref slots[i]) is not null || Interlocked.CompareExchange(ref slots[i], window, null) is not null)
                continue;
            FreeIfDisposed(i);
            return;
        }

        // Every slot taken: the one that has just served stays, or those of another size would keep it out for good
        if (Interlocked.Exchange(ref slots[start], window) is { } old)
        {
            Interlocked.Add(ref _scanCacheBytes, -old.Bytes);
            old.Free();
        }

        FreeIfDisposed(start);

        // Against DisposeAsync emptying the slots meanwhile: the slot is set (a full fence) before _disposed is read
        // again; DisposeAsync sets _disposed before it empties them.
        void FreeIfDisposed(int slot)
        {
            if (Volatile.Read(ref _disposed) != 0 && Interlocked.CompareExchange(ref slots[slot], null, window) == window)
                window.Free();
        }
    }

    /// <summary>
    /// One ring at a time, at its watch (at least once a second, a pool at rest included): beyond <see cref="ScanCacheBytes"/>,
    /// the windows that have not served for a second go back to the system.
    /// </summary>
    private void TrimScanWindows(long now)
    {
        if (Volatile.Read(ref _scanCacheBytes) <= ScanCacheBytes)
            return;
        ScanWindow?[] slots = _scanWindows;
        for (int i = 0; i < slots.Length && Volatile.Read(ref _scanCacheBytes) > ScanCacheBytes; i++)
        {
            if (Volatile.Read(ref slots[i]) is not { } seen || now - Volatile.Read(ref seen.KeptSince) < s_keptTicks)
                continue;
            if (Interlocked.Exchange(ref slots[i], null) is not { } window)
                continue; // a scan took it
            Interlocked.Add(ref _scanCacheBytes, -window.Bytes);
            if (now - window.KeptSince < s_keptTicks)
                Keep(window); // another one, that has just served
            else
                window.Free();
        }
    }
}
